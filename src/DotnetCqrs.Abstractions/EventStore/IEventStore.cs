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
    /// stream's current length and appends <paramref name="events"/>. Sequences are
    /// 1-based and contiguous, so the expected sequence equals the number of events
    /// already in the stream. Throws <see cref="ConcurrencyException"/> on a mismatch.</summary>
    Task<IReadOnlyList<Event>> AppendAsync(
        string aggregate, string aggregateId, long expectedSequence, IReadOnlyList<NewEvent> events, CancellationToken ct = default);

    /// <summary>Returns all events of one stream in sequence order.</summary>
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
