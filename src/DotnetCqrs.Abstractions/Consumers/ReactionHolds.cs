using DotnetCqrs.EventStore;

namespace DotnetCqrs.Consumers;

/// <summary>
/// A later reaction to a stream waits behind an earlier one that failed (the venture hub's QUESTIONS GM4 (b),
/// 2026-12-22): behind a pending dead letter that holds the stream, kept behind it at once; behind a reaction still
/// being retried, going in the pass that settles it (<see cref="ReactionRetry"/>). A reactor consumer asks <see cref="HeldAsync"/> before each reaction and wraps a
/// failure in <see cref="Hold"/> with the streams it has not yet reached, as <c>ReactorConsumer</c> does; the engine
/// records what each letter holds. Reactions from the same event never wait on each other.
/// </summary>
public static class ReactionHolds
{
    private static readonly AsyncLocal<Delivery?> Current = new();

    private sealed record Delivery(ConsumerEngine Engine, string Consumer);

    /// <summary>Runs <paramref name="body"/> as <paramref name="engine"/> delivering to <paramref name="consumer"/>, so
    /// the reactions inside it can ask <see cref="HeldAsync"/>.</summary>
    internal static async Task DeliverAsync(ConsumerEngine engine, string consumer, Func<Task> body)
    {
        Current.Value = new Delivery(engine, consumer);
        await body();
    }

    /// <summary>What a reaction to <paramref name="stream"/>, from the event at <paramref name="position"/>, waits behind,
    /// or null when it may go: the earliest pending dead letter holding that stream for an earlier event, else the
    /// earliest reaction to it still being retried. Null outside an engine's delivery (a test, a direct call).</summary>
    public static Task<WaitingException?> HeldAsync(StreamRef stream, long position, CancellationToken ct = default) =>
        Current.Value is { } delivery ? delivery.Engine.HeldAsync(stream, position, ct) : Task.FromResult<WaitingException?>(null);

    /// <summary>Wraps <paramref name="cause"/> with the streams its event holds back once kept: the failed reaction's
    /// own and those of the reactions after it. Never wrap the engine's own cancellation: it is no failure.</summary>
    public static Exception Hold(Exception cause, IEnumerable<StreamRef> holds) => new HoldingException(cause, [.. holds.Distinct()]);

    /// <summary>The streams the outermost holding exception in <paramref name="ex"/> names; empty when none does.</summary>
    public static IReadOnlyList<StreamRef> HoldsOf(Exception? ex)
    {
        for (var e = ex; e is not null; e = e.InnerException)
            if (e is IHoldsStreams holding)
                return holding.Holds;
        return [];
    }

    /// <summary>The <see cref="WaitingException"/> inside <paramref name="ex"/>, or null.</summary>
    public static WaitingException? WaitingIn(Exception? ex)
    {
        for (var e = ex; e is not null; e = e.InnerException)
            if (e is WaitingException waiting)
                return waiting;
        return null;
    }
}

/// <summary>A failure that names the streams its event holds back once it is kept as a dead letter.</summary>
public interface IHoldsStreams
{
    /// <summary>The streams held.</summary>
    IReadOnlyList<StreamRef> Holds { get; }
}

/// <summary>A reaction's failure with the streams it holds back (<see cref="ReactionHolds.Hold"/>); the message and the
/// cause are the failure's own.</summary>
public sealed class HoldingException(Exception cause, IReadOnlyList<StreamRef> holds) : Exception(cause.Message, cause), IHoldsStreams
{
    /// <inheritdoc/>
    public IReadOnlyList<StreamRef> Holds { get; } = holds;
}

/// <summary>
/// A reaction that waits behind an earlier one to the same stream. Behind a pending dead letter
/// (<see cref="Letter"/> set) it is permanent: kept as a dead letter at once, naming the one ahead. Behind a reaction
/// still being retried it is not: it is kept as a retry that waits, counting no attempts and starting no retry time.
/// </summary>
public sealed class WaitingException(StreamRef stream, long letter, long position, string? consumer)
    : Exception(letter != 0
        ? $"waits behind dead letter #{letter} (position {position}) for {stream}: replay or dismiss that one first"
        : $"waits behind {consumer}'s reaction at position {position} for {stream}, still being retried"), IPermanentFailure, IHoldsStreams
{
    /// <summary>The stream waited on.</summary>
    public StreamRef Stream { get; } = stream;

    /// <summary>The dead letter waited behind; 0 when it is a reaction still being retried.</summary>
    public long Letter { get; } = letter;

    /// <summary>The event position of what is waited behind.</summary>
    public long Position { get; } = position;

    /// <summary>The consumer whose reaction is still being retried, when <see cref="Letter"/> is 0.</summary>
    public string? Consumer { get; } = consumer;

    /// <inheritdoc/>
    public bool Permanent => Letter != 0;

    /// <inheritdoc/>
    public IReadOnlyList<StreamRef> Holds => [Stream];
}
