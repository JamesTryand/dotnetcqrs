using DotnetCqrs.EventStore;

namespace DotnetCqrs.Host;

/// <summary>
/// The host's own commands for dead letters: reactions the engine kept after its retries (v0.57.0), and anything else
/// a consumer kept. <c>--dead-letters [--all]</c> lists them (pending, or every one); <c>--retry-dead-letter
/// &lt;id|all&gt;</c> asks the running writer to replay them through their reactor, oldest first, between its passes
/// (an applied replay resolves the letter, a failing one records an attempt and keeps it); <c>--dismiss-dead-letter
/// &lt;id&gt;</c> marks one handled without replaying it (it is kept, resolved). They touch only the event store, so they
/// run beside a live writer.
/// </summary>
public static class DeadLetterCommand
{
    /// <summary>The first arguments this handles.</summary>
    public static readonly IReadOnlyList<string> Commands = ["--dead-letters", "--retry-dead-letter", "--dismiss-dead-letter"];

    /// <summary>Whether <paramref name="args"/> is one of these commands.</summary>
    public static bool Handles(string[] args) => args.Length > 0 && Commands.Contains(args[0]);

    /// <summary>Runs the command against the writer's event log as a generated host finds it: Postgres when
    /// <c>DOTNETCQRS_POSTGRES</c> is set, else the SQLite file at <c>DOTNETCQRS_EVENTS_PATH</c> (default
    /// <c>data/events.db</c> under <paramref name="baseDirectory"/>), which must exist. The host passes how each is
    /// opened, so this package needs neither store.</summary>
    public static async Task<int> RunAsync(string[] args, string baseDirectory,
        Func<string, Task<IDeadLetterStore>> openSqlite, Func<string, Task<IDeadLetterStore>> openPostgres,
        TextWriter output, TextWriter error, CancellationToken ct = default)
    {
        if (Environment.GetEnvironmentVariable("DOTNETCQRS_POSTGRES") is { Length: > 0 } postgres)
            return await RunAsync(args, await openPostgres(postgres), output, error, ct);
        var path = Environment.GetEnvironmentVariable("DOTNETCQRS_EVENTS_PATH") is { Length: > 0 } configured
            ? configured : Path.Combine(baseDirectory, "data", "events.db");
        if (!File.Exists(path))
        {
            error.WriteLine($"There is no event log at {path} (DOTNETCQRS_EVENTS_PATH).");
            return 1;
        }
        return await RunAsync(args, await openSqlite(path), output, error, ct);
    }

    /// <summary>Runs the command in <paramref name="args"/> against <paramref name="store"/>; returns the exit code
    /// (0 done, 1 refused, 2 usage).</summary>
    public static async Task<int> RunAsync(string[] args, IDeadLetterStore store, TextWriter output, TextWriter error,
        CancellationToken ct = default)
    {
        try
        {
            switch (args)
            {
                case ["--dead-letters"]:
                case ["--dead-letters", "--all"]:
                {
                    var letters = await store.ListDeadLettersAsync(args.Length == 2, ct);
                    if (letters.Count == 0)
                        error.WriteLine("No dead letters.");
                    foreach (var dl in letters)
                        output.WriteLine($"#{dl.Id} [{(dl.Resolved ? "resolved" : "pending")}] {dl.Consumer} on {dl.Event.Type} " +
                            $"{dl.Event.Aggregate}/{dl.Event.AggregateId} (event position {dl.EventPosition}, attempts {dl.Attempts}, " +
                            $"last {dl.LastFailed})\n  error: {dl.Error}");
                    return 0;
                }
                case ["--retry-dead-letter", var which]:
                {
                    if (store is not IDeadLetterRetries retries)
                    {
                        error.WriteLine("This event store cannot record a replay request.");
                        return 1;
                    }
                    var ids = which == "all"
                        ? (await store.ListDeadLettersAsync(false, ct)).Select(dl => dl.Id).ToList()
                        : long.TryParse(which, out var one) ? [one] : null;
                    if (ids is null)
                    {
                        error.WriteLine("usage: --retry-dead-letter <id|all>");
                        return 2;
                    }
                    foreach (var id in ids)
                        await retries.RequestDeadLetterRetryAsync(id, ct);
                    error.WriteLine($"Asked the running writer to replay {ids.Count} dead letter(s), oldest first, between its " +
                        "passes. --dead-letters shows what is still pending; its log says each replay's outcome.");
                    return 0;
                }
                case ["--dismiss-dead-letter", var which] when long.TryParse(which, out var id):
                    await store.ResolveDeadLetterAsync(id, ct);
                    error.WriteLine($"Dead letter {id} marked handled without a replay. It is kept, resolved (--dead-letters --all).");
                    return 0;
                default:
                    error.WriteLine("usage: --dead-letters [--all] | --retry-dead-letter <id|all> | --dismiss-dead-letter <id>");
                    return 2;
            }
        }
        catch (KeyNotFoundException ex)
        {
            error.WriteLine(ex.Message);
            return 1;
        }
    }
}
