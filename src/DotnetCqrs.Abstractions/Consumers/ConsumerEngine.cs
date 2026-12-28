using System.Collections.Concurrent;
using System.Globalization;
using System.Threading.Channels;
using DotnetCqrs.EventStore;
using DotnetCqrs.Projections;

namespace DotnetCqrs.Consumers;

/// <summary>
/// Polls an event source and feeds every registered consumer independently,
/// each with its own durable checkpoint. This is the plumbing projections and
/// reactors both build on, per the concepts doc: "a durable consumer that
/// tracks its own read position and catches up reliably after a restart."
/// </summary>
public sealed partial class ConsumerEngine : IReadModelChangeFeed
{
    private readonly IPollSource _source;
    private readonly ICheckpointStore _checkpoints;
    private readonly TimeSpan _tick;
    private readonly Action<string> _log;
    private readonly TimeProvider _time;

    // Each consumer's progress as of its latest pass, for Status(); written only by the pass.
    private readonly ConcurrentDictionary<string, Progress> _progress = new(StringComparer.Ordinal);

    private readonly Lock _consumersLock = new();
    private readonly List<Registration> _consumers = [];

    // Live views (IReadModelChangeFeed): who to tell when a projection changes a table.
    private readonly ConcurrentDictionary<long, ChangeSubscriber> _changeSubscribers = new();
    private long _nextChangeSubscriber;

    // Set by StopAsync (health/telemetry machine 1, Draining): the loop ends, and a pass stops after
    // the event in hand, rather than running on until it is caught up. _hardStop is what a passed
    // deadline cancels; it is linked to the token StartAsync was given.
    private volatile bool _stopRequested;

    // One catch-up pass at a time. The background loop (StartAsync) and a caller's own RunOnceAsync
    // would otherwise both read the same checkpoints and each apply every pending event: twice
    // delivered, and concurrently, to a consumer that was only ever promised one event at a time.
    private readonly SemaphoreSlim _passGate = new(1, 1);
    private CancellationTokenSource? _hardStop;
    private Task? _loop;

    // Bounded to 1 and drops on a full channel: the same "non-blocking nudge,
    // coalesce bursts" shape as pocketcqrs's buffered-channel-with-default-case.
    private readonly Channel<byte> _nudge = Channel.CreateBounded<byte>(
        new BoundedChannelOptions(1) { FullMode = BoundedChannelFullMode.DropWrite });

    /// <summary>Creates an engine that polls <paramref name="source"/> and checkpoints
    /// against <paramref name="checkpoints"/> — pass the same <see cref="SqliteEventStore"/>
    /// for both in the ordinary single-node case. <paramref name="tick"/> is the fallback
    /// poll interval (default 1s); <paramref name="logger"/> receives run-error messages
    /// (default: discarded); <paramref name="timeProvider"/> is the clock lag is measured
    /// against (default: the system clock).</summary>
    public ConsumerEngine(
        IPollSource source, ICheckpointStore checkpoints, TimeSpan? tick = null, Action<string>? logger = null,
        TimeProvider? timeProvider = null)
    {
        _source = source;
        _checkpoints = checkpoints;
        _tick = tick ?? TimeSpan.FromSeconds(1);
        _log = logger ?? (_ => { });
        _time = timeProvider ?? TimeProvider.System;
    }

    /// <summary>The default <see cref="LagThreshold"/>.</summary>
    public static readonly TimeSpan DefaultLagThreshold = TimeSpan.FromSeconds(5);

    /// <summary>How old the oldest unapplied event may be before a consumer counts as
    /// <see cref="ConsumerState.Behind"/> rather than <see cref="ConsumerState.Current"/>.</summary>
    public TimeSpan LagThreshold { get; init; } = DefaultLagThreshold;

    /// <summary>The default <see cref="RetryFor"/>: long enough to ride out a restart or a short outage of something
    /// a reaction needs.</summary>
    public static readonly TimeSpan DefaultRetryFor = TimeSpan.FromHours(1);

    // The gaps between tries of a failing event grow from the first, doubling, to the last.
    private static readonly TimeSpan FirstRetryGap = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MaxRetryGap = TimeSpan.FromMinutes(5);

    /// <summary>Where an event a consumer that sets aside (<see cref="ISetsAside"/>, a reactor) could not apply is
    /// written, with the streams it holds back: retried from there, then kept as a dead letter (see
    /// <see cref="ReactionHolds"/>). It must keep retries (<see cref="IReactionRetries"/>), as the SQLite and Postgres
    /// event stores do. Null: such an event is retried every pass, for ever, its consumer stopped on it, and no order
    /// holds between consumers. Set it on the writer, where reactors run.</summary>
    public IDeadLetterStore? DeadLetters
    {
        get;
        init => field = value is null or IReactionRetries
            ? value
            : throw new ArgumentException($"{value.GetType().Name} does not keep the reactions being retried (IReactionRetries)", nameof(value));
    }

    /// <summary>How long a consumer that sets aside has an event retried, with growing gaps (1s doubling to 5
    /// minutes), before it is kept as a dead letter; zero or less is <see cref="DefaultRetryFor"/>. The time starts at
    /// the first failed try, never at the event's age, and a restart does not start it again.</summary>
    public TimeSpan RetryFor { get; init; } = DefaultRetryFor;

    /// <summary>Adds a consumer, checkpointed in the engine's store.
    ///
    /// <para><b>Registration order is when, not a guarantee</b>. A pass catches each
    /// consumer up in turn, in the order they were registered, so in a quiet log an earlier consumer is done before a
    /// later one starts. But each consumer reads to the head <i>as it is when that consumer runs</i>: an event committed
    /// while a later consumer runs is applied by it in this pass and by the earlier ones only in the next. So a later
    /// consumer can be ahead of an earlier one, and a blocked or rebuilding consumer is behind everyone. Never read what
    /// another consumer wrote to decide something (a projection's table, inside an automation): fold what you need
    /// from the events you are given, in order, as a process manager does.</para></summary>
    public void Register(IConsumer consumer) => Register(consumer, _checkpoints);

    /// <summary>Adds a consumer whose position lives in <paramref name="checkpoints"/>
    /// instead of the engine's store. For a consumer whose state belongs to this process
    /// rather than the database (an in-memory cache, say): give it an
    /// <see cref="InMemoryCheckpointStore"/>, so no other instance can move its position
    /// and a restart starts it afresh.</summary>
    public void Register(IConsumer consumer, ICheckpointStore checkpoints)
    {
        lock (_consumersLock)
            _consumers.Add(new Registration(consumer, checkpoints));
    }

    /// <summary>Where the log ends, or null when the source cannot say.</summary>
    internal Task<long?> HeadPositionAsync(CancellationToken ct) => _source.HeadPositionAsync(ct);

    /// <summary>The position saved for <paramref name="name"/> in the engine's own store; 0 when it has never run.</summary>
    internal Task<long> CheckpointAsync(string name, CancellationToken ct) => _checkpoints.CheckpointAsync(name, ct);

    /// <summary>Drops the consumer with <paramref name="name"/> (no-op if absent). The
    /// durable checkpoint is kept, so re-registering later resumes where it left off.</summary>
    public void Unregister(string name)
    {
        lock (_consumersLock)
            _consumers.RemoveAll(r => r.Consumer.Name == name);
        _progress.TryRemove(name, out _);
    }

    /// <summary>Every registered consumer's state and lag (health/telemetry contract sections 4.4
    /// and 4.5), sorted by name. Read from what the passes last recorded, so it never touches
    /// the store: the lag in seconds is measured now, against the oldest event each consumer
    /// has not yet applied. A consumer that has not run a pass yet is
    /// <see cref="ConsumerState.Behind"/> with unknown lag.</summary>
    public IReadOnlyList<ConsumerStatus> Status()
    {
        List<Registration> snapshot;
        lock (_consumersLock)
            snapshot = [.. _consumers];

        var now = _time.GetUtcNow();
        var result = new List<ConsumerStatus>(snapshot.Count);
        foreach (var (consumer, _) in snapshot)
        {
            if (!_progress.TryGetValue(consumer.Name, out var p))
            {
                result.Add(new ConsumerStatus(consumer.Name, consumer.IsReadModel, ConsumerState.Behind, null, null, null));
                continue;
            }
            var lagSeconds = p.PendingSince is { } since ? Math.Max(0, (now - since).TotalSeconds) : 0;
            var state = p.Blocked ? ConsumerState.Blocked
                : lagSeconds <= LagThreshold.TotalSeconds ? ConsumerState.Current
                : ConsumerState.Behind;
            long? lagPositions = p.Head is { } head ? Math.Max(0, head - p.Checkpoint) : null;
            result.Add(new ConsumerStatus(consumer.Name, consumer.IsReadModel, state, p.Checkpoint, lagPositions, lagSeconds));
        }
        return result.OrderBy(s => s.Name, StringComparer.Ordinal).ToList();
    }

    /// <summary>The registered consumer names, sorted (a snapshot).</summary>
    public IReadOnlyList<string> Names
    {
        get
        {
            lock (_consumersLock)
                return _consumers.Select(r => r.Consumer.Name).Order().ToList();
        }
    }

    /// <summary>Runs the catch-up loop until <paramref name="ct"/> is cancelled: immediately
    /// on every commit the source reports (<see cref="IPollSource.SubscribeToCommits"/>: this
    /// process's, and on Postgres every process's) and on a slow tick fallback (covers
    /// restarts and missed wake-ups). Returns the background task; do not await it to
    /// completion except as part of shutdown; <see cref="StopAsync"/> is the orderly way to end it,
    /// and cancelling <paramref name="ct"/> the abrupt one.</summary>
    public Task StartAsync(CancellationToken ct)
    {
        _source.SubscribeToCommits(() => _nudge.Writer.TryWrite(0));
        _hardStop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        ct = _hardStop.Token;

        return _loop = Task.Run(async () =>
        {
            while (!ct.IsCancellationRequested && !_stopRequested)
            {
                try
                {
                    await RunOnceAsync(ct);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (AggregateException)
                {
                    // RunOnceAsync has already logged each failing consumer, with its
                    // position; logging the aggregate again would double every line.
                }
                catch (Exception ex)
                {
                    _log($"consumer run error: {ex}");
                }

                try
                {
                    var nudged = _nudge.Reader.WaitToReadAsync(ct).AsTask();
                    var ticked = Task.Delay(_tick, ct);
                    await Task.WhenAny(nudged, ticked);
                    if (nudged.IsCompletedSuccessfully)
                        _nudge.Reader.TryRead(out _);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }, ct);
    }

    /// <summary>Stops the engine in order (health/telemetry machine 1, draining): no new pass begins,
    /// and each consumer finishes the event it is applying, saves that checkpoint, and stops, so a
    /// restart resumes from the next event. It does not catch up first: that is what the restart
    /// is for. Returns true once every consumer has stopped. If <paramref name="deadline"/> passes
    /// first it cancels them mid-event (each event is applied at least once, so the interrupted
    /// one is redone on restart) and returns false. Returns true at once if the engine never
    /// started. After this the engine does not run again.</summary>
    public async Task<bool> StopAsync(TimeSpan deadline)
    {
        _stopRequested = true;
        _nudge.Writer.TryWrite(0);
        if (_loop is not { } loop)
            return true;

        var graceful = true;
        try
        {
            await loop.WaitAsync(deadline > TimeSpan.Zero ? deadline : TimeSpan.Zero);
        }
        catch (TimeoutException)
        {
            graceful = false;
            _log($"drain deadline of {deadline.TotalSeconds:0.###}s reached: cancelling consumers mid-event");
            _hardStop?.Cancel();
            try
            {
                // A consumer that ignores cancellation cannot be stopped from here; do not hang on it.
                await loop.WaitAsync(TimeSpan.FromSeconds(1));
            }
            catch (Exception ex) when (ex is TimeoutException or OperationCanceledException)
            {
            }
        }
        catch (OperationCanceledException)
        {
            // The token given to StartAsync was cancelled first: already stopped, abruptly.
        }
        _hardStop?.Dispose();
        _hardStop = null;
        return graceful;
    }

    /// <summary>Applies every pending event to every consumer until caught up. A failing
    /// consumer stops at the failing event and retries next pass; the others are unaffected. Those that set aside
    /// (<see cref="ISetsAside"/>, with <see cref="DeadLetters"/> set) run together instead, in the log's order, and none
    /// stops on a failing event: only later reactions to the streams it holds wait. The consumer set is snapshotted first, so a Register/Unregister swap
    /// applies cleanly to the next pass. Throws an <see cref="AggregateException"/>
    /// covering every consumer that failed this pass, or returns normally if all
    /// succeeded.
    ///
    /// <para>Passes take turns: a call made while another pass is running (the background loop's,
    /// or another caller's) waits for it, then runs its own, so it returns only once everything
    /// committed before the call has been applied. The wait honours <paramref name="ct"/>. A consumer
    /// must not call this from inside <c>ApplyAsync</c>: that pass would wait for itself.</para></summary>
    public async Task RunOnceAsync(CancellationToken ct = default)
    {
        await _passGate.WaitAsync(ct);
        try
        {
            await RunPassAsync(ct);
        }
        finally
        {
            _passGate.Release();
        }
    }

    /// <summary>Runs <paramref name="body"/> with the engine to itself: no background pass (and no other
    /// <see cref="RunOnceAsync"/>) runs until it returns, though events keep being accepted and are applied
    /// afterwards. <paramref name="body"/> is handed <c>catchUp</c>, which applies everything pending, the way
    /// <see cref="RunOnceAsync"/> would, from inside the hold; calling <see cref="RunOnceAsync"/> itself in there
    /// would wait for the hold it is in.
    ///
    /// <para>For a batch step inside a live host that must read the read models between its own catch-ups (the
    /// legacy migration does, once per row): with the loop kept out, a read can never overlap a projection's write
    /// on a store whose one connection is not safe for it (SQLite). While it is held, the read models do not
    /// advance, so keep it for work that is finite.</para></summary>
    public async Task RunExclusivelyAsync(Func<Func<CancellationToken, Task>, Task> body, CancellationToken ct = default)
    {
        await _passGate.WaitAsync(ct);
        try
        {
            await body(RunPassAsync);
        }
        finally
        {
            _passGate.Release();
        }
    }

    private async Task RunPassAsync(CancellationToken ct)
    {
        List<Registration> snapshot;
        lock (_consumersLock)
            snapshot = [.. _consumers];

        // Read once per pass, for each consumer's lag in positions. A failure here is the store
        // being unreachable, which every consumer is about to report as blocked anyway.
        long? head = null;
        try
        {
            head = await _source.HeadPositionAsync(ct);
        }
        catch (Exception) when (!ct.IsCancellationRequested)
        {
        }

        List<Exception>? errors = null;
        var reactors = DeadLetters is null ? [] : snapshot.Where(r => SetsAside(r.Consumer)).ToList();
        var reacted = false;
        foreach (var (consumer, checkpoints) in snapshot)
        {
            if (_stopRequested)
                break;
            if (DeadLetters is not null && SetsAside(consumer))
            {
                // All of them, once, where the first is registered.
                if (!reacted && await RunReactionsAsync(reactors, head, ct) is { } stopped)
                    (errors ??= []).Add(stopped);
                reacted = true;
                continue;
            }
            if (await RunOnceForAsync(consumer, checkpoints, head, ct) is { } blocked)
                (errors ??= []).Add(blocked);
        }
        if (errors is { Count: > 0 })
            throw new AggregateException(errors);
    }

    /// <summary>Catches one consumer up, recording its progress for <see cref="Status"/> as it
    /// goes. Returns null when it caught up, or the (already logged) failure that blocked it;
    /// cancellation propagates.
    ///
    /// <para>Every checkpoint save is a commit. A projection saves once per batch: it is
    /// idempotent and rebuildable, so re-applying the rest of a batch after a crash changes
    /// nothing. Any other consumer (a reactor, say) may have acted on an event, so it saves
    /// after each one. Either way the checkpoint is saved before a pass leaves the consumer,
    /// blocked or stopping, so only a crash ever re-applies an event.</para></summary>
    private async Task<Exception?> RunOnceForAsync(IConsumer consumer, ICheckpointStore checkpoints, long? head, CancellationToken ct)
    {
        var perBatch = consumer is IProjection;
        long pos = 0;
        // The position the checkpoint store holds: behind pos while a projection's batch is unsaved.
        long saved = 0;
        // Where the current batch started: events after it are applied and checkpointed but not yet published.
        long batchStart = 0;
        Event? current = null;
        _progress.TryGetValue(consumer.Name, out var before);
        // A blocked consumer stays blocked while it retries, until an event applies.
        var blocked = before?.Blocked ?? false;
        var pendingSince = before?.PendingSince;
        try
        {
            pos = await checkpoints.CheckpointAsync(consumer.Name, ct);
            saved = pos;
            batchStart = pos;
            while (true)
            {
                var batch = await _source.PollAsync(pos, 100, ct);
                if (batch.Count == 0) break;
                batchStart = pos;
                foreach (var ev in batch)
                {
                    current = ev;
                    // The event about to be applied is the oldest one not yet applied.
                    pendingSince = CreatedAt(ev);
                    _progress[consumer.Name] = new Progress(pos, head, pendingSince, blocked);
                    await consumer.ApplyAsync(ev, ct);
                    pos = ev.Position;
                    current = null;
                    blocked = false;
                    if (!perBatch)
                    {
                        await checkpoints.SaveCheckpointAsync(consumer.Name, pos, ct);
                        saved = pos;
                    }
                    if (_stopRequested)
                    {
                        // Draining: the event in hand is applied and checkpointed; leave the rest.
                        if (saved < pos) await checkpoints.SaveCheckpointAsync(consumer.Name, pos, ct);
                        _progress[consumer.Name] = new Progress(pos, head, pendingSince, false);
                        PublishChanged(consumer, batchStart, pos);
                        return null;
                    }
                }
                if (saved < pos)
                {
                    await checkpoints.SaveCheckpointAsync(consumer.Name, pos, ct);
                    saved = pos;
                }
                // One change per batch, not per event: a burst becomes one notification.
                PublishChanged(consumer, batchStart, pos);
            }
            _progress[consumer.Name] = new Progress(pos, head, null, false);
            return null;
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
        {
            // Only our own shutdown propagates as cancellation. An OperationCanceledException
            // the consumer raised itself (an HttpClient timeout, say) is a failure like any
            // other: letting it escape would end StartAsync's loop and silently stop every
            // consumer.
            //
            // The consumer is now blocked: its checkpoint stays put and the next pass
            // retries from the same event. Say which consumer and where,
            // since that is exactly what an operator needs to unstick it.
            var at = current is null
                ? $"position={pos} (reading checkpoint or polling after it)"
                : $"position={current.Position} event={current.Id} type={current.Type} stream={current.Aggregate}/{current.AggregateId}";
            _log($"consumer blocked, will retry: consumer={consumer.Name} {at} error={ex}");
            // The events before the failing one are applied: checkpoint them, so the retry starts at the failing one.
            // If that fails too (the store is unreachable), the retry re-applies them, which a projection allows.
            if (saved < pos)
            {
                try
                {
                    await checkpoints.SaveCheckpointAsync(consumer.Name, pos, CancellationToken.None);
                }
                catch (Exception saveError)
                {
                    _log($"consumer checkpoint not saved: consumer={consumer.Name} position={pos} error={saveError.Message}");
                }
            }
            // Their change is real.
            PublishChanged(consumer, batchStart, pos);
            _progress[consumer.Name] = new Progress(pos, head, pendingSince ?? _time.GetUtcNow(), true);
            var where = current is null ? $"after position {pos}" : $"at position {current.Position}";
            return new InvalidOperationException($"consumer {consumer.Name} blocked {where}: {ex.Message}", ex);
        }
    }

    private static bool SetsAside(IConsumer consumer) => consumer is ISetsAside { SetsAside: true } && consumer is not IProjection;

    private static TimeSpan RetryGap(long attempts) =>
        attempts > 20 ? MaxRetryGap : TimeSpan.FromTicks(Math.Min(MaxRetryGap.Ticks, FirstRetryGap.Ticks << (int)(attempts - 1)));

    private TimeSpan EffectiveRetryFor => RetryFor > TimeSpan.Zero ? RetryFor : DefaultRetryFor;

    /// <summary>What a reaction to <paramref name="stream"/> from the event at <paramref name="position"/> waits behind:
    /// the store's earliest pending letter holding it for an earlier event, else the earliest reaction to it still being
    /// retried, read from the store too (<see cref="ReactionHolds.HeldAsync"/>).</summary>
    internal async Task<WaitingException?> HeldAsync(StreamRef stream, long position, CancellationToken ct)
    {
        if (DeadLetters is not IReactionRetries store)
            return null;
        if (await store.HoldingBeforeAsync(stream, position, ct) is { } letter)
            return new WaitingException(stream, letter.Id, letter.EventPosition, null);
        return await store.RetryHoldingBeforeAsync(stream, position, ct) is { } retried
            ? new WaitingException(stream, 0, retried.EventPosition, retried.Consumer)
            : null;
    }

    /// <summary>Whether a dead letter of <paramref name="name"/> can be replayed here: a consumer of that name runs in
    /// this engine and sets events aside. A letter of any other (gone, run elsewhere, or keeping no letters to replay)
    /// is left as it was by a replay.</summary>
    public bool CanRedeliver(string name)
    {
        lock (_consumersLock)
            return _consumers.Any(r => r.Consumer.Name == name && SetsAside(r.Consumer));
    }

    /// <summary>Hands <paramref name="ev"/>, kept as a dead letter, to the consumer named <paramref name="name"/>
    /// again, between passes: how a person replays it once its cause is mended. Only a consumer that sets aside is
    /// replayed. Returns normally when the event was applied this time (for a reactor: dispatched, already applied, or
    /// refused by its target); throws when it still fails, or when a reaction of it waits behind an earlier dead letter
    /// to the same stream still pending (replay that one first; the answer names it). The consumer's checkpoint does
    /// not move.</summary>
    public async Task RedeliverAsync(string name, Event ev, CancellationToken ct = default)
    {
        await _passGate.WaitAsync(ct);
        try
        {
            List<Registration> snapshot;
            lock (_consumersLock)
                snapshot = [.. _consumers];
            await ReactionHolds.DeliverAsync(this, name, () => ReplayAsync(snapshot, name, ev, ct));
        }
        finally
        {
            _passGate.Release();
        }
    }

    private static async Task ReplayAsync(List<Registration> snapshot, string name, Event ev, CancellationToken ct)
    {
        var consumer = snapshot.FirstOrDefault(r => r.Consumer.Name == name)?.Consumer
            ?? throw new KeyNotFoundException($"no consumer named {name} runs here");
        if (!SetsAside(consumer))
            throw new InvalidOperationException($"{name} does not set events aside, so it has no dead letters to replay");
        await consumer.ApplyAsync(ev, ct);
    }

    /// <inheritdoc />
    public IDisposable Subscribe(IReadOnlyCollection<string> tables, Action<ReadModelChanged> onChanged)
    {
        ArgumentNullException.ThrowIfNull(tables);
        ArgumentNullException.ThrowIfNull(onChanged);
        var id = Interlocked.Increment(ref _nextChangeSubscriber);
        _changeSubscribers[id] = new ChangeSubscriber(new HashSet<string>(tables, StringComparer.Ordinal), onChanged);
        return new ChangeSubscription(this, id);
    }

    /// <summary>Tells the live subscribers of <paramref name="consumer"/>'s tables that it applied events up to
    /// <paramref name="position"/>. A projection changes its own tables; an <see cref="IChangesViews"/> consumer
    /// says which tables it changed; anything else changes no view. Only when its position moved past
    /// <paramref name="from"/>. A subscriber that throws is logged and skipped.</summary>
    private void PublishChanged(IConsumer consumer, long from, long position)
    {
        if (position <= from) return;
        IReadOnlyCollection<string> tables = consumer switch
        {
            IProjection projection => projection.Tables,
            IChangesViews changer => changer.TakeChangedTables(),
            _ => [],
        };
        if (tables.Count == 0 || _changeSubscribers.IsEmpty) return;
        foreach (var table in tables)
        {
            var change = new ReadModelChanged(table, position);
            foreach (var subscriber in _changeSubscribers.Values)
            {
                if (!subscriber.Tables.Contains(table)) continue;
                try
                {
                    subscriber.OnChanged(change);
                }
                catch (Exception ex)
                {
                    _log($"read-model change subscriber failed: table={table} position={position} error={ex.Message}");
                }
            }
        }
    }

    private sealed record ChangeSubscriber(HashSet<string> Tables, Action<ReadModelChanged> OnChanged);

    private sealed class ChangeSubscription(ConsumerEngine engine, long id) : IDisposable
    {
        public void Dispose() => engine._changeSubscribers.TryRemove(id, out _);
    }

    /// <summary>When <paramref name="ev"/> was committed. A timestamp that does not parse (a
    /// third-party store's own format) counts from now, so its lag still grows while it waits.</summary>
    private DateTimeOffset CreatedAt(Event ev) =>
        DateTimeOffset.TryParse(ev.Created, CultureInfo.InvariantCulture,
            DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var at)
            ? at
            : _time.GetUtcNow();

    private sealed record Registration(IConsumer Consumer, ICheckpointStore Checkpoints);

    /// <summary>A consumer's progress as of its latest pass: its checkpoint, the log head that
    /// pass saw, when the oldest event it has not applied was committed (null: caught up), and
    /// whether it is blocked.</summary>
    private sealed record Progress(long Checkpoint, long? Head, DateTimeOffset? PendingSince, bool Blocked);
}
