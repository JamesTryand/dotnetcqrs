namespace DotnetCqrs.EventStore;

/// <summary>
/// Requests to replay dead letters, recorded by an operator (the host's <c>--retry-dead-letter</c>) and taken by the
/// running engine between its passes, which hands each letter back to the consumer named on it, oldest first
/// (<see cref="DotnetCqrs.Consumers.ConsumerEngine"/>). Kept beside the dead letters, so a request survives a restart
/// and is taken once. The SQLite and Postgres event stores implement it.
/// </summary>
public interface IDeadLetterRetries
{
    /// <summary>Asks for the pending dead letter <paramref name="id"/> to be replayed. Throws
    /// <see cref="KeyNotFoundException"/> when there is no pending letter of that id. Asking twice is harmless.</summary>
    Task RequestDeadLetterRetryAsync(long id, CancellationToken ct = default);

    /// <summary>The pending dead letters with a replay asked for, oldest first.</summary>
    Task<IReadOnlyList<DeadLetter>> RequestedDeadLetterRetriesAsync(CancellationToken ct = default);

    /// <summary>A replay of <paramref name="id"/> failed again: one more attempt, the new error, and the request
    /// taken off. The letter stays pending.</summary>
    Task RecordDeadLetterRetryFailedAsync(long id, string error, CancellationToken ct = default);
}
