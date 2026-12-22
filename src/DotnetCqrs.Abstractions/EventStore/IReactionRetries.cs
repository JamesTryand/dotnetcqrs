namespace DotnetCqrs.EventStore;

/// <summary>
/// An event whose reactions a reactor could not all apply, being tried again by the engine. It is written at the first
/// failed try, so its reactor goes on, only later reactions to the streams it holds wait, and a restart forgets
/// nothing. It is not a dead letter: nobody has to act on it. Kept too long, it becomes one.
/// </summary>
/// <param name="Id">Its id; 0 for one not yet written.</param>
/// <param name="Consumer">The reactor's consumer.</param>
/// <param name="EventPosition">The event's position.</param>
/// <param name="Error">The last failure, or what it waits behind.</param>
/// <param name="Attempts">The failed tries; a wait behind another counts none.</param>
/// <param name="First">When it first failed on its own; null while waiting.</param>
/// <param name="Next">When it is tried next; null while waiting.</param>
/// <param name="Waiting">It waits behind an earlier reaction to one of its streams, and goes in the pass that settles
/// that one.</param>
/// <param name="Holds">The streams of its reactions not yet applied.</param>
public sealed record ReactionRetry(long Id, string Consumer, long EventPosition, string Error, long Attempts,
    DateTimeOffset? First, DateTimeOffset? Next, bool Waiting, IReadOnlyList<StreamRef> Holds);

/// <summary>What a reaction waits behind while that one is retried: its consumer and its event's position.</summary>
public sealed record RetriedBy(string Consumer, long EventPosition);

/// <summary>
/// The reactions being retried (0.58.0; the venture hub's QUESTIONS GO1 and GP1, 2026-12-22), kept beside the dead
/// letters. The SQLite and Postgres event stores implement it; <see cref="Consumers.ConsumerEngine.DeadLetters"/>
/// needs it.
/// </summary>
public interface IReactionRetries : IDeadLetterHolds
{
    /// <summary>Writes <paramref name="retry"/>: a new one, or the unsettled one of the same consumer and event, whose
    /// holds become its own.</summary>
    Task SaveReactionRetryAsync(ReactionRetry retry, CancellationToken ct = default);

    /// <summary>The unsettled ones, in event order.</summary>
    Task<IReadOnlyList<ReactionRetry>> ListReactionRetriesAsync(CancellationToken ct = default);

    /// <summary>The earliest unsettled one holding <paramref name="stream"/> for an event before
    /// <paramref name="position"/>, or null.</summary>
    Task<RetriedBy?> RetryHoldingBeforeAsync(StreamRef stream, long position, CancellationToken ct = default);

    /// <summary>Marks one settled: its reactions applied, or were refused by their target.</summary>
    Task SettleReactionRetryAsync(long id, CancellationToken ct = default);

    /// <summary>Turns an event's reactions into a dead letter holding <paramref name="holds"/>, and settles the retry of
    /// the same consumer and event if there is one, in one transaction: the streams are never free in between. Returns
    /// the letter's id.</summary>
    Task<long> KeepReactionRetryAsync(string consumer, Event ev, long attempts, string error,
        IReadOnlyCollection<StreamRef> holds, CancellationToken ct = default);
}
