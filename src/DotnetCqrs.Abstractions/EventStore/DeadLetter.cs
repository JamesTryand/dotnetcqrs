namespace DotnetCqrs.EventStore;

/// <summary>A permanently failed delivery of one event to one consumer, captured for
/// inspection and manual resolution rather than blocking the log. <see cref="Holds"/>: the streams a reactor's letter
/// holds back (<see cref="IDeadLetterHolds"/>; empty for any other letter, and for one written before v0.57.0).</summary>
public sealed record DeadLetter(
    long Id,
    string Consumer,
    long EventPosition,
    Event Event,
    string Error,
    long Attempts,
    string FirstFailed,
    string LastFailed,
    bool Resolved,
    IReadOnlyList<StreamRef>? Holds = null);
