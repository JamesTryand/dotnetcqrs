using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text.RegularExpressions;
using DotnetCqrs.EventStore;

namespace DotnetCqrs.Host;

/// <summary>
/// The host's own commands for dead letters: reactions the engine kept after its retries (v0.57.0), and anything else
/// a consumer kept. <c>--dead-letters [--all]</c> lists them (pending, or every one) with the streams each holds back;
/// <c>--dismiss-dead-letter &amp;lt;id&amp;gt;</c> marks one handled without replaying it (it is kept, resolved). Those two
/// touch only the event store, so they run beside a live writer. <c>--retry-dead-letter &amp;lt;id|all&amp;gt;</c> asks the
/// running writer over HTTP (<see cref="DeadLetterReplay"/>) with the operator's service token from
/// <c>DOTNETCQRS_OPERATOR_TOKEN</c>, at <c>DOTNETCQRS_WRITER_URL</c>, else the first address of <c>ASPNETCORE_URLS</c>
/// (a wildcard host read as localhost), else <c>http://localhost:5000</c>; the replay starts at once and its outcome is
/// printed.
/// </summary>
public static class DeadLetterCommand
{
    /// <summary>The first arguments this handles.</summary>
    public static readonly IReadOnlyList<string> Commands = ["--dead-letters", "--retry-dead-letter", "--dismiss-dead-letter"];

    /// <summary>The environment variable the operator's service token is read from: never an argument or a file.</summary>
    public const string TokenVariable = "DOTNETCQRS_OPERATOR_TOKEN";

    private const string Usage = "usage: --dead-letters [--all] | --retry-dead-letter <id|all> | --dismiss-dead-letter <id>";

    /// <summary>Whether <paramref name="args"/> is one of these commands.</summary>
    public static bool Handles(string[] args) => args.Length > 0 && Commands.Contains(args[0]);

    /// <summary>Runs the command against the writer as a generated host finds it. <c>--retry-dead-letter</c> asks the
    /// running writer over HTTP; the others open its event log: Postgres when <c>DOTNETCQRS_POSTGRES</c> is set, else
    /// the SQLite file at <c>DOTNETCQRS_EVENTS_PATH</c> (default <c>data/events.db</c> under
    /// <paramref name="baseDirectory"/>), which must exist. The host passes how each is opened, so this package needs
    /// neither store.</summary>
    public static async Task<int> RunAsync(string[] args, string baseDirectory,
        Func<string, Task<IDeadLetterStore>> openSqlite, Func<string, Task<IDeadLetterStore>> openPostgres,
        TextWriter output, TextWriter error, CancellationToken ct = default)
    {
        if (args is ["--retry-dead-letter", ..])
            return await RetryFromEnvironmentAsync(args, Environment.GetEnvironmentVariable, null, output, error, ct);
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

    /// <summary>Runs a store command in <paramref name="args"/> against <paramref name="store"/>; returns the exit code
    /// (0 done, 1 refused, 2 usage). <c>--retry-dead-letter</c> asks the running writer, as
    /// <see cref="RetryFromEnvironmentAsync"/> does.</summary>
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
                    {
                        output.WriteLine($"#{dl.Id} [{(dl.Resolved ? "resolved" : "pending")}] {dl.Consumer} on {dl.Event.Type} " +
                            $"{dl.Event.Aggregate}/{dl.Event.AggregateId} (event position {dl.EventPosition}, attempts {dl.Attempts}, " +
                            $"last {dl.LastFailed})\n  error: {dl.Error}");
                        if (dl.Holds is { Count: > 0 } holds)
                            output.WriteLine($"  holds: {string.Join(", ", holds)} (a later reaction to one of these waits behind it)");
                    }
                    return 0;
                }
                case ["--retry-dead-letter", ..]:
                    return await RetryFromEnvironmentAsync(args, Environment.GetEnvironmentVariable, null, output, error, ct);
                case ["--dismiss-dead-letter", var which] when long.TryParse(which, out var id):
                    await store.ResolveDeadLetterAsync(id, ct);
                    error.WriteLine($"Dead letter {id} marked handled without a replay. It is kept, resolved (--dead-letters --all).");
                    return 0;
                default:
                    error.WriteLine(Usage);
                    return 2;
            }
        }
        catch (KeyNotFoundException ex)
        {
            error.WriteLine(ex.Message);
            return 1;
        }
    }

    /// <summary>The writer's traffic address a replay is asked at: <c>DOTNETCQRS_WRITER_URL</c>, else the first address
    /// of <c>ASPNETCORE_URLS</c> (http before https, a wildcard host read as localhost), else the first port of
    /// <c>ASPNETCORE_HTTP_PORTS</c> on localhost (what .NET's container images set), else <c>http://localhost:5000</c>. Null when the one given is not an http or https URL.</summary>
    public static Uri? WriterAddress(Func<string, string?> environment)
    {
        if (environment("DOTNETCQRS_WRITER_URL") is { Length: > 0 } writer)
            return Absolute(writer);
        var urls = (environment("ASPNETCORE_URLS") is { Length: > 0 } configured ? configured
                : environment("ASPNETCORE_HTTP_PORTS") is { Length: > 0 } ports
                    ? string.Join(';', ports.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).Select(p => $"http://localhost:{p}"))
                    : "http://localhost:5000")
            .Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        var chosen = urls.FirstOrDefault(u => u.StartsWith("http://", StringComparison.OrdinalIgnoreCase)) ?? urls.FirstOrDefault();
        return chosen is null ? null
            : Absolute(Regex.Replace(chosen, @"^(https?://)(\+|\*|0\.0\.0\.0|\[::\])(?=[:/]|$)", "$1localhost", RegexOptions.IgnoreCase));
    }

    private static Uri? Absolute(string url) =>
        Uri.TryCreate(url.TrimEnd('/') + "/", UriKind.Absolute, out var uri) && uri.Scheme is "http" or "https" ? uri : null;

    /// <summary><c>--retry-dead-letter &lt;id|all&gt;</c>: finds the writer and the token in
    /// <paramref name="environment"/> and asks (<see cref="RetryAsync"/>).</summary>
    public static async Task<int> RetryFromEnvironmentAsync(string[] args, Func<string, string?> environment, HttpMessageHandler? handler,
        TextWriter output, TextWriter error, CancellationToken ct = default)
    {
        if (args is not ["--retry-dead-letter", var which] || (which != "all" && !long.TryParse(which, out _)))
        {
            error.WriteLine("usage: --retry-dead-letter <id|all>");
            return 2;
        }
        if (environment(TokenVariable) is not { Length: > 0 } token)
        {
            error.WriteLine($"Set {TokenVariable} to a service token whose account has the role {DeadLetterReplay.OperatorRole} " +
                $"(--issue-token <name> --role {DeadLetterReplay.OperatorRole}). It is read from the environment only.");
            return 1;
        }
        if (WriterAddress(environment) is not { } writer)
        {
            error.WriteLine("DOTNETCQRS_WRITER_URL (or ASPNETCORE_URLS) is not an http or https URL of the writer's traffic port.");
            return 1;
        }
        return await RetryAsync(which, writer, token, handler, output, error, ct);
    }

    /// <summary>Asks the writer at <paramref name="writer"/> to replay dead letter <paramref name="which"/> (an id, or
    /// <c>all</c>) and prints each outcome. 0 when every one was resolved, 1 when one still fails or the writer
    /// refused (no such letter, a token refused or without the role, no writer answering).</summary>
    public static async Task<int> RetryAsync(string which, Uri writer, string token, HttpMessageHandler? handler,
        TextWriter output, TextWriter error, CancellationToken ct = default)
    {
        using var client = handler is null ? new HttpClient() : new HttpClient(handler, disposeHandler: false);
        client.BaseAddress = writer;
        client.Timeout = Timeout.InfiniteTimeSpan;
        var path = which == "all" ? "api/cqrs/deadletters/retry" : $"api/cqrs/deadletters/{which}/retry";
        using var request = new HttpRequestMessage(HttpMethod.Post, path);
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        HttpResponseMessage response;
        try
        {
            response = await client.SendAsync(request, ct);
        }
        catch (HttpRequestException ex)
        {
            error.WriteLine($"No writer answered at {writer} (DOTNETCQRS_WRITER_URL, else ASPNETCORE_URLS): {ex.Message}");
            return 1;
        }
        using (response)
        {
            switch (response.StatusCode)
            {
                case HttpStatusCode.OK:
                    break;
                case HttpStatusCode.Unauthorized:
                    error.WriteLine($"The writer refused the token in {TokenVariable}: unknown or revoked.");
                    return 1;
                case HttpStatusCode.Forbidden:
                    error.WriteLine($"The token's account does not have the role {DeadLetterReplay.OperatorRole}.");
                    return 1;
                default:
                    error.WriteLine(await DetailAsync(response, ct));
                    return 1;
            }
            var json = new JsonSerializerOptions(JsonSerializerDefaults.Web);
            var results = which == "all"
                ? (await response.Content.ReadFromJsonAsync<AllResults>(json, ct))?.Results ?? []
                : [(await response.Content.ReadFromJsonAsync<DeadLetterReplay.Result>(json, ct))!];
            if (results.Count == 0)
                error.WriteLine("No dead letters.");
            foreach (var r in results)
                output.WriteLine(r.Resolved ? $"#{r.Id} [resolved] {r.Consumer}"
                    : r.NotReplayed ? $"#{r.Id} [not replayed] {r.Consumer}: {r.Error}"
                    : $"#{r.Id} [still failing] {r.Consumer} (attempts {r.Attempts})\n  error: {r.Error}");
            // A letter nothing on the writer can replay is shown, not counted, in a replay of all; asked for by its id, it is.
            return results.Where(r => which != "all" || !r.NotReplayed).All(r => r.Resolved) ? 0 : 1;
        }
    }

    private sealed record AllResults(List<DeadLetterReplay.Result> Results);

    private static async Task<string> DetailAsync(HttpResponseMessage response, CancellationToken ct)
    {
        var body = await response.Content.ReadAsStringAsync(ct);
        try
        {
            using var doc = JsonDocument.Parse(body);
            if (doc.RootElement.TryGetProperty("detail", out var detail) && detail.GetString() is { Length: > 0 } text)
                return text;
        }
        catch (JsonException)
        {
        }
        return $"The writer answered {(int)response.StatusCode}: {body}";
    }
}
