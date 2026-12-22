using DotnetCqrs.Consumers;
using DotnetCqrs.EventStore;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;

namespace DotnetCqrs.Host;

/// <summary>
/// The writer's dead-letter replay, over HTTP on the traffic port, as pocketcqrs's admin API has it (the venture hub's
/// QUESTIONS GM5 (b), 2026-12-22): <c>POST /api/cqrs/deadletters/{id}/retry</c> replays one pending letter,
/// <c>POST /api/cqrs/deadletters/retry</c> every pending one, by event position. Each letter goes back to the consumer
/// named on it (<see cref="ConsumerEngine.RedeliverAsync"/>, between passes): applied resolves it; still failing, or
/// waiting behind an earlier letter to the same stream, records an attempt and keeps it. The outcome is the answer.
/// Open only to a service token whose account has the role <see cref="OperatorRole"/>; <c>--retry-dead-letter</c>
/// calls it. Map it on the writer only, where reactors run.
/// </summary>
public static class DeadLetterReplay
{
    /// <summary>The role a service account needs to replay dead letters. Not <c>operator</c>: a model may name a role
    /// of its own so, and a token issued for that role must not replay dead letters.</summary>
    public const string OperatorRole = "cqrs-operator";

    /// <summary>The routes' prefix.</summary>
    public const string Prefix = "/api/cqrs/deadletters";

    /// <summary>One replay's outcome: the shape pocketcqrs's <c>DeadLetterResult</c> answers. <paramref name="NotReplayed"/>:
    /// nothing on this writer can replay the letter (<see cref="ConsumerEngine.CanRedeliver"/>); it is left as it was,
    /// its own cause and attempts kept.</summary>
    public sealed record Result(long Id, string Consumer, bool Resolved, long Attempts, string? Error, bool NotReplayed = false);

    /// <summary>Maps the replay routes, open only to <paramref name="scheme"/>'s callers with <see cref="OperatorRole"/>
    /// (401 with no or an unknown token, 403 without the role).</summary>
    public static RouteGroupBuilder MapDeadLetterReplay(this IEndpointRouteBuilder endpoints, ConsumerEngine engine, IDeadLetterStore store,
        string scheme = ServiceTokenDefaults.Scheme)
    {
        var policy = new AuthorizationPolicyBuilder(scheme).RequireAuthenticatedUser().RequireRole(OperatorRole).Build();
        var group = endpoints.MapGroup(Prefix).RequireAuthorization(policy);
        group.MapPost("/{id:long}/retry", async (long id, CancellationToken ct) =>
        {
            var letter = (await store.ListDeadLettersAsync(false, ct)).FirstOrDefault(dl => dl.Id == id);
            return letter is null
                ? Results.Problem($"no pending dead letter {id}", statusCode: StatusCodes.Status404NotFound, title: "not found")
                : Results.Ok(await ReplayAsync(engine, store, letter, ct));
        });
        group.MapPost("/retry", async (CancellationToken ct) =>
        {
            var results = new List<Result>();
            foreach (var letter in (await store.ListDeadLettersAsync(false, ct)).OrderBy(dl => dl.EventPosition).ThenBy(dl => dl.Id))
                results.Add(await ReplayAsync(engine, store, letter, ct));
            return Results.Ok(new { results });
        });
        return group;
    }

    /// <summary>Replays <paramref name="letter"/> through its consumer and records the outcome. A cancelled request
    /// records nothing: it is no failed replay.</summary>
    public static async Task<Result> ReplayAsync(ConsumerEngine engine, IDeadLetterStore store, DeadLetter letter, CancellationToken ct)
    {
        if (!engine.CanRedeliver(letter.Consumer))
            return new Result(letter.Id, letter.Consumer, false, letter.Attempts,
                $"not replayed: no consumer named {letter.Consumer} that sets events aside runs on this writer; the letter is left as it was",
                NotReplayed: true);
        try
        {
            await engine.RedeliverAsync(letter.Consumer, letter.Event, ct);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
        {
            if (store is IDeadLetterHolds attempts)
                await attempts.RecordDeadLetterAttemptAsync(letter.Id, ex.Message, ct);
            return new Result(letter.Id, letter.Consumer, false, letter.Attempts + 1, ex.Message);
        }
        await store.ResolveDeadLetterAsync(letter.Id, ct);
        return new Result(letter.Id, letter.Consumer, true, letter.Attempts, null);
    }
}
