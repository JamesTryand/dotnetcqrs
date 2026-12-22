namespace DotnetCqrs.Consumers;

/// <summary>
/// A consumer whose event, when it keeps failing, may be kept as a dead letter so the events after it go on: a
/// reactor, whose work is a command a person can send again once its cause is mended (the venture hub's QUESTIONS
/// GM1, 2026-12-22). The engine retries the event with growing gaps for <see cref="ConsumerEngine.RetryFor"/>, then
/// keeps it in <see cref="ConsumerEngine.DeadLetters"/>, says so, and moves the consumer's checkpoint past it; a
/// failure that says it is permanent (<see cref="PermanentFailure.Is"/>, such as an erased data subject) is kept at
/// once. A projection never sets aside: a read model that skipped an event would be wrong for good.
/// </summary>
public interface ISetsAside
{
    /// <summary>True when this consumer's failing event may be kept as a dead letter.</summary>
    bool SetsAside { get; }
}

/// <summary>An exception that says no retry can ever succeed (an erased data subject stays erased).</summary>
public interface IPermanentFailure
{
    /// <summary>True when no retry can succeed.</summary>
    bool Permanent { get; }
}

/// <summary>Whether a failure is permanent.</summary>
public static class PermanentFailure
{
    /// <summary>True when <paramref name="ex"/>, or any exception inside it, is an <see cref="IPermanentFailure"/>
    /// answering true: such an event is kept as a dead letter at once rather than retried.</summary>
    public static bool Is(Exception? ex)
    {
        for (var e = ex; e is not null; e = e.InnerException)
        {
            if (e is IPermanentFailure { Permanent: true })
                return true;
            if (e is AggregateException aggregate && aggregate.InnerExceptions.Any(Is))
                return true;
        }
        return false;
    }
}
