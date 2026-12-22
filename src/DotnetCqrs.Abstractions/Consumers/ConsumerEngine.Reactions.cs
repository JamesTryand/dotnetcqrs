using System.Globalization;
using DotnetCqrs.EventStore;

namespace DotnetCqrs.Consumers;

// The consumers that set aside (reactors), driven through the log together.
public sealed partial class ConsumerEngine
{
    private sealed class ReactorRun(Registration registration, long position)
    {
        public IConsumer Consumer => registration.Consumer;
        public string Name => registration.Consumer.Name;
        public ICheckpointStore Checkpoints => registration.Checkpoints;
        public long Position { get; set; } = position;
    }

    /// <summary>Drives every consumer that sets aside through the log together: each event goes to each of them, in the
    /// order they were registered, before the next event goes to any. So the reactions bound for one stream run in the
    /// order of their events, whichever reactor makes them (the venture hub's QUESTIONS GO1 (b), 2026-12-22). Each keeps
    /// its own position and name: one behind the others (new, or upgraded from a release that ran them apart) catches
    /// up first, and none is handed an event it is already past.
    ///
    /// <para>None stops on a failing event. It is written as a retry with the streams it holds, and the walk goes on;
    /// only later reactions to those streams wait (GP1 (b)). A retry that cannot be written stops them all, since going
    /// on would lose the reaction or its order: that failure, already logged, is returned.</para></summary>
    private async Task<Exception?> RunReactionsAsync(List<Registration> reactors, long? head, CancellationToken ct)
    {
        try
        {
            var runs = new List<ReactorRun>(reactors.Count);
            foreach (var registration in reactors)
                runs.Add(new ReactorRun(registration, await registration.Checkpoints.CheckpointAsync(registration.Consumer.Name, ct)));
            await RetryReactionsAsync(runs, ct);
            while (!_stopRequested)
            {
                var batch = await _source.PollAsync(runs.Min(r => r.Position), 100, ct);
                if (batch.Count == 0) break;
                foreach (var ev in batch)
                {
                    foreach (var run in runs)
                    {
                        if (run.Position >= ev.Position) continue;
                        _progress[run.Name] = new Progress(run.Position, head, CreatedAt(ev), false);
                        if (await DeliverAsync(run.Consumer, ev, ct) is { } failure)
                            await ReactionFailedAsync(run.Name, ev, null, failure, ct);
                        // Saved per event: a reaction acts, so a replay must be as small as it can be.
                        await run.Checkpoints.SaveCheckpointAsync(run.Name, ev.Position, ct);
                        PublishChanged(run.Consumer, run.Position, ev.Position);
                        run.Position = ev.Position;
                    }
                    if (_stopRequested) return null;
                }
            }
            if (!_stopRequested)
                foreach (var run in runs)
                    _progress[run.Name] = new Progress(run.Position, head, null, false);
            return null;
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
        {
            _log($"reactors stopped, will retry: {ex}");
            foreach (var registration in reactors)
            {
                var known = _progress.TryGetValue(registration.Consumer.Name, out var p) ? p : new Progress(0, head, null, true);
                _progress[registration.Consumer.Name] = known with { Head = head, Blocked = true, PendingSince = known.PendingSince ?? _time.GetUtcNow() };
            }
            return new InvalidOperationException($"the reactors stopped: {ex.Message}", ex);
        }
    }

    // Hands ev to consumer; what it failed with, or null. Our own shutdown propagates.
    private async Task<Exception?> DeliverAsync(IConsumer consumer, Event ev, CancellationToken ct)
    {
        try
        {
            await ReactionHolds.DeliverAsync(this, consumer.Name, () => consumer.ApplyAsync(ev, ct));
            return null;
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
        {
            return ex;
        }
    }

    /// <summary>Tries again each retry that is due, in event order. One waiting behind another is looked at after it, so
    /// it goes in the same pass that settles the one ahead: it has no timer of its own (GO3).</summary>
    private async Task RetryReactionsAsync(List<ReactorRun> runs, CancellationToken ct)
    {
        var store = (IReactionRetries)DeadLetters!;
        foreach (var retry in await store.ListReactionRetriesAsync(ct))
        {
            if (_stopRequested) return;
            if (retry.Waiting)
            {
                WaitingException? behind = null;
                foreach (var stream in retry.Holds)
                    if ((behind = await HeldAsync(stream, retry.EventPosition, ct)) is not null)
                        break;
                // Free, or behind a dead letter: the delivery says which.
                if (behind is { Permanent: false }) continue;
            }
            else if (_time.GetUtcNow() < retry.Next)
            {
                continue;
            }
            var ev = (await _source.PollAsync(retry.EventPosition - 1, 1, ct)).FirstOrDefault();
            if (ev?.Position != retry.EventPosition)
                throw new InvalidOperationException(
                    $"the event at position {retry.EventPosition}, being retried for {retry.Consumer}, is not in the log");
            // Its reactor no longer runs here: one more failed try, so it is kept in the end and never holds its
            // streams for ever.
            var failure = runs.FirstOrDefault(r => r.Name == retry.Consumer) is { } run
                ? await DeliverAsync(run.Consumer, ev, ct)
                : ReactionHolds.Hold(new InvalidOperationException(retry.Error), retry.Holds);
            if (failure is null)
                await store.SettleReactionRetryAsync(retry.Id, ct);
            else
                await ReactionFailedAsync(retry.Consumer, ev, retry, failure, ct);
        }
    }

    /// <summary>Writes what becomes of a failed delivery of <paramref name="ev"/>, whose retry so far is
    /// <paramref name="known"/> (null for a first failure): it waits behind an earlier one, or is tried again after a
    /// gap, or is kept as a dead letter. Throws when that could not be written.</summary>
    private async Task ReactionFailedAsync(string name, Event ev, ReactionRetry? known, Exception cause, CancellationToken ct)
    {
        var store = (IReactionRetries)DeadLetters!;
        var holds = ReactionHolds.HoldsOf(cause);
        var waiting = ReactionHolds.WaitingIn(cause);
        var now = _time.GetUtcNow();
        var first = known?.First ?? now;
        var attempts = (known?.Attempts ?? 0) + 1;
        var permanent = PermanentFailure.Is(cause);
        try
        {
            if (waiting is { Permanent: false })
            {
                // No attempt counted, no retry time started.
                await store.SaveReactionRetryAsync(new ReactionRetry(0, name, ev.Position, cause.Message, 0, null, null, true, holds), ct);
                return;
            }
            if (!permanent && now - first < EffectiveRetryFor)
            {
                var next = now + RetryGap(attempts);
                await store.SaveReactionRetryAsync(new ReactionRetry(0, name, ev.Position, cause.Message, attempts, first, next, false, holds), ct);
                _log($"reaction failed, tried again later, only its streams wait: consumer={name} position={ev.Position} type={ev.Type} " +
                     $"attempts={attempts} next={next.ToString("O", CultureInfo.InvariantCulture)} holds={string.Join(",", holds)} error={cause}");
                return;
            }
            var id = await store.KeepReactionRetryAsync(name, ev, attempts, cause.Message, holds, ct);
            var why = waiting is not null ? $"it waits behind dead letter #{waiting.Letter}"
                : permanent ? "its failure is permanent"
                : $"it kept failing for {EffectiveRetryFor}";
            _log($"event kept as a dead letter, the consumer goes on: replay it once the cause is mended (--retry-dead-letter): " +
                 $"consumer={name} position={ev.Position} type={ev.Type} why={why} attempts={attempts} " +
                 $"letter={id.ToString(CultureInfo.InvariantCulture)} holds={string.Join(",", holds)} error={cause.Message}");
        }
        catch (Exception writeError) when (!(writeError is OperationCanceledException && ct.IsCancellationRequested))
        {
            throw new InvalidOperationException(
                $"position {ev.Position} of {name} could not be written as a retry or a dead letter ({writeError.Message}); it failed with: {cause.Message}",
                new AggregateException(cause, writeError));
        }
    }
}
