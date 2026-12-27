using DotnetCqrs.Consumers;

namespace DotnetCqrs.EventStore;

/// <summary>
/// An append-only event log: appending IS the commit, a per-aggregate sequence gives
/// optimistic concurrency, a global position gives a total order. Also an
/// <see cref="IPollSource"/> and an <see cref="ICheckpointStore"/> — checkpoints
/// normally live in the same store being polled — so a <c>ConsumerEngine</c> can be
/// pointed straight at one.
///
/// <para>The provider-neutral contract <c>DeciderRegistry</c> depends on;
/// <c>SqliteEventStore</c> is the SQLite implementation, a Postgres one
/// is a second. Dead-letter capture is a separate concern — see
/// <see cref="IDeadLetterStore"/>.</para>
/// </summary>
public interface IEventStore : IPollSource, ICheckpointStore, IAsyncDisposable
{
    /// <summary>Atomically validates <paramref name="expectedSequence"/> against the
    /// stream's last sequence and appends <paramref name="events"/>. Sequences are
    /// 1-based and contiguous (sequence 0 is <see cref="Continuation"/>'s, and never counted). Throws <see cref="ConcurrencyException"/> on a mismatch.</summary>
    Task<IReadOnlyList<Event>> AppendAsync(
        string aggregate, string aggregateId, long expectedSequence, IReadOnlyList<NewEvent> events, CancellationToken ct = default);

    /// <summary><see cref="AppendAsync"/> for a decision that read other streams or brings a state forward
    /// (<see cref="Continuation"/>): checks every head and writes all of it in one transaction. Throws
    /// <see cref="ConcurrencyException"/> when any stream has moved. A store that does not implement it refuses such a
    /// decision.</summary>
    Task<IReadOnlyList<Event>> AppendDecidedAsync(DecidedAppend append, CancellationToken ct = default) =>
        append.Unchanged.Count == 0 && append.Carry is null
            ? AppendAsync(append.Aggregate, append.AggregateId, append.ExpectedSequence, append.Events, ct)
            : throw new NotSupportedException($"{GetType().Name} cannot append a stream that continues another");

    /// <summary>The stream that continues <paramref name="aggregateId"/> (<see cref="Continuation"/>), null when none
    /// does.</summary>
    Task<string?> ContinuedByAsync(string aggregate, string aggregateId, CancellationToken ct = default) =>
        throw new NotSupportedException($"{GetType().Name} cannot say which stream continues another");

    /// <summary>Returns all events of one stream in sequence order, a state brought forward to it first
    /// (<see cref="Continuation.IsCarriedState"/>).</summary>
    Task<IReadOnlyList<Event>> LoadStreamAsync(string aggregate, string aggregateId, CancellationToken ct = default);

    /// <summary>Returns every event of <paramref name="types"/> with a position below <paramref name="before"/>, of
    /// every stream, in log order: the history an <see cref="Reactors.IRowReactor"/> makes its rows of. The default
    /// reads the log through <see cref="IPollSource.PollAsync"/>; a store that can ask for the types alone
    /// should.</summary>
    async Task<IReadOnlyList<Event>> EventsBeforeAsync(IReadOnlyCollection<string> types, long before, CancellationToken ct = default)
    {
        var found = new List<Event>();
        for (long after = 0; ;)
        {
            var page = await PollAsync(after, 500, ct);
            foreach (var ev in page)
            {
                if (ev.Position >= before) return found;
                if (types.Contains(ev.Type)) found.Add(ev);
                after = ev.Position;
            }
            if (page.Count == 0) return found;
        }
    }
}
