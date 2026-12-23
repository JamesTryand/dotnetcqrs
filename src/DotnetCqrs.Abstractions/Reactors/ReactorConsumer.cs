using DotnetCqrs.Consumers;
using DotnetCqrs.Deciders;
using DotnetCqrs.EventStore;

namespace DotnetCqrs.Reactors;

/// <summary>
/// Adapts an <see cref="IReactor"/> to <see cref="IConsumer"/>: dispatches its
/// reactions through a <see cref="DeciderRegistry"/> in-process, so reactions become
/// events like everything else rather than an out-of-band state change. Checkpointed
/// as "reactor:&lt;name&gt;", sharing the same <see cref="ConsumerEngine"/> projections use.
/// </summary>
public sealed class ReactorConsumer(IReactor reactor, DeciderRegistry registry, Action<string>? logger = null) : IConsumer, ISetsAside
{
    private readonly Action<string> _log = logger ?? (_ => { });

    public string Name => $"reactor:{reactor.Name}";

    /// <summary>A reaction that keeps failing for any reason but its target's refusal is retried by the engine with
    /// growing gaps, then kept as a dead letter a person can replay; the reactor goes on meanwhile. An erased data subject
    /// is kept at once (the venture hub's QUESTIONS GM1 and GP1).</summary>
    public bool SetsAside => true;

    /// <summary>The stable id of one reaction to one event: the same inputs as pocketcqrs's
    /// <c>reactionCommandID</c> (the reactor's name, the causing event's id, the reaction's index),
    /// hashed so a name containing the separator cannot collide with another.</summary>
    public static string ReactionCommandId(string reactorName, string causeId, int index)
    {
        var input = string.Join('\0', "reaction", reactorName, causeId, index.ToString(System.Globalization.CultureInfo.InvariantCulture));
        var hash = System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(input));
        return "reaction-" + Convert.ToHexStringLower(hash)[..32];
    }

    public async Task ApplyAsync(Event ev, CancellationToken ct)
    {
        var reactions = (reactor is IRowReactor rows
            ? rows.Triggers(ev) ? rows.ReactOver(ev, await registry.EventsBeforeAsync(rows.RowEvents, ev.Position, ct)) : []
            : reactor.React(ev)).ToList();
        // The streams of the reactions from i on (those with a target id), which a failure at i holds back once its
        // event is kept as a dead letter (the venture hub's QUESTIONS GM4 (b)).
        IEnumerable<StreamRef> Rest(int i) => reactions.Skip(i).Where(r => !string.IsNullOrEmpty(r.Id)).Select(r => new StreamRef(r.Aggregate, r.Id));
        var index = 0;
        for (var i = 0; i < reactions.Count; i++)
        {
            var reaction = reactions[i];
            // No target id: the event lacks the field its model names as the target (targetIdField).
            // Permanent, like an unregistered aggregate, so said, and the log moves on.
            if (string.IsNullOrEmpty(reaction.Id))
            {
                _log($"reaction dropped: the event has no target id (its targetIdField is missing or empty): " +
                     $"reactor={reactor.Name} cause={ev.Id} target={reaction.Aggregate} command={reaction.Command.Name}");
                index++;
                continue;
            }
            var meta = new Dictionary<string, object>
            {
                ["actor"] = Name,
                ["causationId"] = ev.Id,
                ["correlationId"] = EventMeta.CorrelationId(ev),
                // Derived, not minted: a redelivery of the same event derives the same id, and the
                // registry skips a command whose id is already in the target stream. Without it a
                // reaction onto a stream with no create-once rule (auto-ship: OrderPlaced, then
                // ShipOrder on the same order) was applied twice when the host crashed between
                // the dispatch and the checkpoint (found by HostKillTests, 2026-11-17).
                ["commandId"] = ReactionCommandId(reactor.Name, ev.Id, index++),
            };
            // A later reaction to a stream an earlier failed one holds waits behind it: kept behind a pending dead
            // letter at once, naming it; behind a reaction still being retried, waiting with it.
            WaitingException? waiting;
            bool applied;
            try
            {
                waiting = await ReactionHolds.HeldAsync(new StreamRef(reaction.Aggregate, reaction.Id), ev.Position, ct);
                // Applied already (this event retried whole after a later reaction failed): it holds nothing back.
                applied = waiting is not null
                    && await registry.AlreadyAppliedAsync(reaction.Aggregate, reaction.Id, (string)meta["commandId"], ct);
            }
            catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
            {
                // Every way a reaction can fail names its stream, or a later one would overtake it.
                throw ReactionHolds.Hold(ex, Rest(i));
            }
            if (applied)
            {
                _log($"reaction already applied, skipped: reactor={reactor.Name} cause={ev.Id} " +
                     $"target={reaction.Aggregate}/{reaction.Id} command={reaction.Command.Name}");
                continue;
            }
            if (waiting is not null)
            {
                _log($"reaction waits behind an earlier one to the same stream: reactor={reactor.Name} cause={ev.Id} " +
                     $"target={reaction.Aggregate}/{reaction.Id} {waiting.Message}");
                throw ReactionHolds.Hold(waiting, Rest(i));
            }
            try
            {
                await registry.HandleWithMetaAsync(reaction.Aggregate, reaction.Id, reaction.Command, meta, ct);
                _log($"reaction dispatched: reactor={reactor.Name} cause={ev.Id} " +
                     $"target={reaction.Aggregate}/{reaction.Id} command={reaction.Command.Name}");
            }
            catch (ConcurrencyException ex)
            {
                // the target stream moved between load and append; stop and retry
                // the whole event next pass, same as pocketcqrs's Dispatch.
                throw ReactionHolds.Hold(ex, Rest(i));
            }
            catch (UnknownAggregateException ex)
            {
                // Permanent wiring fault, not a domain refusal: no redelivery can
                // ever succeed. Log-and-continue rather than throw — blocking the
                // log on a fault that will never clear would stop every other
                // reaction too.
                _log($"reaction dropped: target aggregate not registered: reactor={reactor.Name} " +
                     $"cause={ev.Id} target={reaction.Aggregate}/{reaction.Id} error={ex.Message}");
            }
            catch (Exception ex) when (DeciderRegistry.IsRejection(ex))
            {
                // Domain rejection, including the idempotency path (e.g. "already
                // exists" on redelivery): log and continue, never block the log.
                //
                // Anything else propagates: a dependency failure (event store, key
                // service, a timeout, shutdown) or a bug around the decision means the
                // command was never decided on its merits. Dropping it would advance the
                // checkpoint and lose the reaction for good; instead the engine retries the
                // whole event for a time, then keeps it as a dead letter, while the reactor goes
                // on (ISetsAside). Reactions already applied for this event are skipped on the
                // retry by their command id; one refused here is sent again.
                _log($"reaction rejected: reactor={reactor.Name} cause={ev.Id} " +
                     $"target={reaction.Aggregate}/{reaction.Id} error={ex.Message}");
            }
            catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
            {
                // Any other failure, with the streams this reaction and those after it were bound for.
                throw ReactionHolds.Hold(ex, Rest(i));
            }
        }
    }
}
