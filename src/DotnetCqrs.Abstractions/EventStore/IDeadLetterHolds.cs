namespace DotnetCqrs.EventStore;

/// <summary>One stream: an aggregate and an id, as a reaction names its target.</summary>
public readonly record struct StreamRef(string Aggregate, string Id)
{
    /// <inheritdoc/>
    public override string ToString() => $"{Aggregate}/{Id}";
}

/// <summary>The pending dead letter a reaction waits behind: its id and the position of the event it was kept for.</summary>
public sealed record HeldBy(long Id, long EventPosition);

/// <summary>
/// What a reactor's dead letter holds back (the venture hub's QUESTIONS GM4 (b), 2026-12-22): the streams its reactions
/// not yet applied were bound for. While it is pending, a later reaction to one of them waits behind it, so replaying
/// in order recovers both. Kept beside the dead letters; the SQLite and Postgres event stores implement it.
/// </summary>
public interface IDeadLetterHolds
{
    /// <summary>Records a failed delivery of <paramref name="ev"/> to <paramref name="consumer"/>, holding
    /// <paramref name="holds"/> (repeats are kept once), and returns the letter's id.</summary>
    Task<long> AddDeadLetterHoldingAsync(string consumer, Event ev, string error, IReadOnlyCollection<StreamRef> holds,
        CancellationToken ct = default);

    /// <summary>The earliest pending dead letter holding <paramref name="stream"/> for an event before
    /// <paramref name="position"/>, or null: a reaction from the same event never waits behind its own.</summary>
    Task<HeldBy?> HoldingBeforeAsync(StreamRef stream, long position, CancellationToken ct = default);

    /// <summary>A replay of <paramref name="id"/> failed again: one more attempt and the new error. The letter stays
    /// pending.</summary>
    Task RecordDeadLetterAttemptAsync(long id, string error, CancellationToken ct = default);
}
