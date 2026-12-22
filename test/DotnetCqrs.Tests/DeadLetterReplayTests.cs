using System.IdentityModel.Tokens.Jwt;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Claims;
using System.Text;
using System.Text.Json;
using DotnetCqrs.Consumers;
using DotnetCqrs.Deciders;
using DotnetCqrs.EventStore;
using DotnetCqrs.Host;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.IdentityModel.Tokens;

namespace DotnetCqrs.Tests;

/// <summary>
/// The writer's dead-letter replay over HTTP (the venture hub's QUESTIONS GM5 (b), 2026-12-22): open only to a service
/// token with the operator role, the replay starts at once and its outcome is the answer; --retry-dead-letter calls it.
/// The gateway is mapped beside it, as in a generated host, so the routes are shown to win over its
/// <c>{aggregate}/{id}/{command}</c>. A person's bearer token with the operator role is refused: the route is pinned to
/// the service-token scheme.
/// </summary>
public sealed class DeadLetterReplayTests : IAsyncDisposable
{
    private const string Issuer = "https://test-issuer.example";
    private const string Audience = "test-audience";
    private static readonly SymmetricSecurityKey SigningKey = new(Encoding.UTF8.GetBytes("dotnetcqrs-test-signing-key-32-bytes-min"));

    private sealed class Erased() : Exception("data subject 's1' has been erased"), IPermanentFailure
    {
        public bool Permanent => true;
    }

    // Reacts to every event at a position in targets, failing while Error is set for that stream.
    private sealed class Holder(Dictionary<long, StreamRef> targets) : IConsumer, ISetsAside
    {
        public string Name => "reactor:grant";
        public bool SetsAside => true;
        public Exception? Error { get; set; } = new Erased();
        public List<long> Applied { get; } = [];

        public async Task ApplyAsync(Event ev, CancellationToken ct)
        {
            if (!targets.TryGetValue(ev.Position, out var stream)) return;
            if (await ReactionHolds.HeldAsync(stream, ev.Position, ct) is { } waiting)
                throw ReactionHolds.Hold(waiting, [stream]);
            if (Error is not null && ev.Position == 1)
                throw ReactionHolds.Hold(Error, [stream]);
            Applied.Add(ev.Position);
        }
    }

    /// <summary>A consumer that runs here and keeps no letters to replay, as the outbound caller's consumer.</summary>
    private sealed class Plain(string name) : IConsumer
    {
        public string Name => name;
        public Task ApplyAsync(Event ev, CancellationToken ct) => Task.CompletedTask;
    }

    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"dotnetcqrs-replay-{Guid.NewGuid():N}");
    private SqliteEventStore _store = null!;
    private WebApplication _app = null!;
    private ConsumerEngine _engine = null!;
    private Holder _holder = null!;
    private ServiceTokenStore _tokens = null!;

    private async Task<HttpClient> StartAsync()
    {
        Directory.CreateDirectory(_dir);
        _store = await SqliteEventStore.OpenAsync(":memory:");
        await _store.AppendAsync("purchase", "p", 0, [new NewEvent("PurchaseRecorded", "{}"), new NewEvent("PurchaseRecorded", "{}")]);
        var stream = new StreamRef("offering", "s");
        _holder = new Holder(new() { [1] = stream, [2] = stream });
        _engine = new ConsumerEngine(_store, _store) { DeadLetters = _store };
        _engine.Register(_holder);
        await _engine.RunOnceAsync();
        _tokens = new ServiceTokenStore(Path.Combine(_dir, "service-tokens.json"));

        var registry = new DeciderRegistry(_store);
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddSingleton(registry);
        builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme)
            .AddJwtBearer(o =>
            {
                o.MapInboundClaims = false;
                o.TokenValidationParameters = new TokenValidationParameters
                {
                    ValidIssuer = Issuer, ValidAudience = Audience, IssuerSigningKey = SigningKey, RoleClaimType = "role",
                };
            })
            .AddServiceTokens(_tokens);
        builder.Services.AddAuthorization();
        _app = builder.Build();
        _app.UseAuthentication();
        _app.UseAuthorization();
        _app.MapCqrsGateway().RequireAuthorization();
        _app.MapDeadLetterReplay(_engine, _store);
        await _app.StartAsync();
        return _app.GetTestServer().CreateClient();
    }

    public async ValueTask DisposeAsync()
    {
        if (_app is not null) await _app.DisposeAsync();
        if (_store is not null) await _store.DisposeAsync();
        if (Directory.Exists(_dir)) Directory.Delete(_dir, recursive: true);
    }

    private static HttpRequestMessage Post(string path, string? token)
    {
        var request = new HttpRequestMessage(HttpMethod.Post, path);
        if (token is not null) request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        return request;
    }

    private static string PersonToken(string role) => new JwtSecurityTokenHandler().WriteToken(new JwtSecurityToken(
        Issuer, Audience, [new Claim("sub", "someone"), new Claim("role", role)], expires: DateTime.UtcNow.AddMinutes(5),
        signingCredentials: new SigningCredentials(SigningKey, SecurityAlgorithms.HmacSha256)));

    [Fact]
    public async Task Only_a_service_token_with_the_operator_role_may_replay()
    {
        var client = await StartAsync();
        var member = _tokens.Issue("member-app", "member").Token;
        var letter = (await _store.ListDeadLettersAsync()).First();

        using (var none = await client.SendAsync(Post($"/api/cqrs/deadletters/{letter.Id}/retry", null)))
            Assert.Equal(HttpStatusCode.Unauthorized, none.StatusCode);
        using (var forbidden = await client.SendAsync(Post($"/api/cqrs/deadletters/{letter.Id}/retry", member)))
            Assert.Equal(HttpStatusCode.Forbidden, forbidden.StatusCode);
        using (var person = await client.SendAsync(Post("/api/cqrs/deadletters/retry", PersonToken(DeadLetterReplay.OperatorRole))))
            Assert.Equal(HttpStatusCode.Unauthorized, person.StatusCode);
        using (var otherOperator = await client.SendAsync(Post("/api/cqrs/deadletters/retry", _tokens.Issue("ops-model", "operator").Token)))
            Assert.Equal(HttpStatusCode.Forbidden, otherOperator.StatusCode);
        Assert.Equal(1, (await _store.ListDeadLettersAsync()).First().Attempts);
    }

    [Fact]
    public async Task A_replay_answers_its_outcome_and_all_goes_by_event_position()
    {
        var client = await StartAsync();
        var token = _tokens.Issue("operator", DeadLetterReplay.OperatorRole).Token;
        var letters = await _store.ListDeadLettersAsync();
        Assert.Equal(2, letters.Count); // the first, and the later reaction to its stream kept behind it
        var (first, behind) = (letters[0], letters[1]);

        using (var missing = await client.SendAsync(Post("/api/cqrs/deadletters/999/retry", token)))
        {
            Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);
            Assert.Contains("no pending dead letter 999", await missing.Content.ReadAsStringAsync());
        }

        // Out of order: refused, naming the letter ahead, an attempt recorded.
        using (var early = await client.SendAsync(Post($"/api/cqrs/deadletters/{behind.Id}/retry", token)))
        {
            var result = await early.Content.ReadFromJsonAsync<JsonElement>();
            Assert.False(result.GetProperty("resolved").GetBoolean());
            Assert.Equal(2, result.GetProperty("attempts").GetInt64());
            Assert.Contains($"#{first.Id}", result.GetProperty("error").GetString());
        }

        // Mended: all of them, the earlier first, both resolved.
        _holder.Error = null;
        using var all = await client.SendAsync(Post("/api/cqrs/deadletters/retry", token));
        var results = (await all.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("results");
        Assert.Equal([first.Id, behind.Id], results.EnumerateArray().Select(r => r.GetProperty("id").GetInt64()));
        Assert.All(results.EnumerateArray(), r => Assert.True(r.GetProperty("resolved").GetBoolean()));
        Assert.Equal([1L, 2L], _holder.Applied);
        Assert.Empty(await _store.ListDeadLettersAsync());
    }

    [Fact]
    public async Task All_goes_by_event_position_not_by_the_order_letters_were_kept()
    {
        var client = await StartAsync();
        var token = _tokens.Issue("operator", DeadLetterReplay.OperatorRole).Token;
        foreach (var dl in await _store.ListDeadLettersAsync())
            await _store.ResolveDeadLetterAsync(dl.Id);
        // Kept the other way round: the later event's letter first.
        var events = await _store.PollAsync(0, 2);
        var stream = new StreamRef("offering", "s");
        var later = await _store.AddDeadLetterHoldingAsync("reactor:grant", events[1], "boom", [stream]);
        var earlier = await _store.AddDeadLetterHoldingAsync("reactor:grant", events[0], "boom", [stream]);
        _holder.Error = null;

        using var all = await client.SendAsync(Post("/api/cqrs/deadletters/retry", token));
        var results = (await all.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("results");
        Assert.Equal([earlier, later], results.EnumerateArray().Select(r => r.GetProperty("id").GetInt64()));
        Assert.All(results.EnumerateArray(), r => Assert.True(r.GetProperty("resolved").GetBoolean()));
    }

    [Fact]
    public async Task A_letter_nothing_here_can_replay_is_left_as_it_was()
    {
        var client = await StartAsync();
        var token = _tokens.Issue("operator", DeadLetterReplay.OperatorRole).Token;
        var ev = (await _store.PollAsync(0, 1)).Single();
        // One whose consumer runs here and keeps no letters to replay (the outbound caller's), one whose consumer is gone.
        _engine.Register(new Plain("extcall:notify"));
        await _store.AddDeadLetterAsync("extcall:notify", ev, "connection refused");
        await _store.AddDeadLetterAsync("reactor:gone", ev, "boom");
        _holder.Error = null;

        using var all = await client.SendAsync(Post("/api/cqrs/deadletters/retry", token));
        var results = (await all.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("results").EnumerateArray().ToList();
        foreach (var name in new[] { "extcall:notify", "reactor:gone" })
        {
            var other = results.Single(r => r.GetProperty("consumer").GetString() == name);
            Assert.True(other.GetProperty("notReplayed").GetBoolean(), name);
            Assert.Equal(1, other.GetProperty("attempts").GetInt64());
        }
        var left = await _store.ListDeadLettersAsync();
        Assert.Equal([("extcall:notify", "connection refused", 1L), ("reactor:gone", "boom", 1L)],
            left.OrderBy(l => l.Consumer).Select(l => (l.Consumer, l.Error, l.Attempts)).ToList());
        var kept = left.Single(l => l.Consumer == "extcall:notify");

        // The command shows it, and counts it only when asked for by its id.
        var server = _app.GetTestServer();
        var output = new StringWriter();
        Assert.Equal(0, await DeadLetterCommand.RetryAsync("all", server.BaseAddress, token, server.CreateHandler(), output, TextWriter.Null));
        Assert.Contains($"#{kept.Id} [not replayed] extcall:notify", output.ToString());
        Assert.Equal(1, await DeadLetterCommand.RetryAsync(kept.Id.ToString(), server.BaseAddress, token, server.CreateHandler(), TextWriter.Null, TextWriter.Null));
    }

    [Fact]
    public async Task The_hosts_command_asks_the_writer_and_prints_the_outcome()
    {
        await StartAsync();
        var server = _app.GetTestServer();
        var token = _tokens.Issue("operator", DeadLetterReplay.OperatorRole).Token;
        var output = new StringWriter();
        var error = new StringWriter();

        Assert.Equal(1, await DeadLetterCommand.RetryAsync("all", server.BaseAddress, token, server.CreateHandler(), output, error));
        Assert.Contains("[still failing] reactor:grant", output.ToString());

        _holder.Error = null;
        output = new StringWriter();
        Assert.Equal(0, await DeadLetterCommand.RetryAsync("all", server.BaseAddress, token, server.CreateHandler(), output, error));
        Assert.Contains("[resolved] reactor:grant", output.ToString());

        Assert.Equal(1, await DeadLetterCommand.RetryAsync("7", server.BaseAddress, token, server.CreateHandler(), output, error));
        Assert.Contains("no pending dead letter 7", error.ToString());
        Assert.Equal(1, await DeadLetterCommand.RetryAsync("all", server.BaseAddress, _tokens.Issue("m", "member").Token, server.CreateHandler(), output, error));
        Assert.Contains($"does not have the role {DeadLetterReplay.OperatorRole}", error.ToString());
        Assert.Equal(1, await DeadLetterCommand.RetryAsync("all", server.BaseAddress, "dcq_unknown", server.CreateHandler(), output, error));
        Assert.Contains("refused the token", error.ToString());
    }

    [Fact]
    public async Task The_command_reads_the_token_and_the_writer_from_the_environment_only()
    {
        var error = new StringWriter();
        Assert.Equal(1, await DeadLetterCommand.RetryFromEnvironmentAsync(["--retry-dead-letter", "all"], _ => null, null, TextWriter.Null, error));
        Assert.Contains(DeadLetterCommand.TokenVariable, error.ToString());
        Assert.Equal(2, await DeadLetterCommand.RetryFromEnvironmentAsync(["--retry-dead-letter", "x"], _ => "t", null, TextWriter.Null, TextWriter.Null));

        Uri? Address(params (string Key, string Value)[] vars) =>
            DeadLetterCommand.WriterAddress(name => vars.FirstOrDefault(v => v.Key == name).Value);
        Assert.Equal(new Uri("http://localhost:5000/"), Address());
        Assert.Equal(new Uri("http://writer.internal:8080/"), Address(("DOTNETCQRS_WRITER_URL", "http://writer.internal:8080"), ("ASPNETCORE_URLS", "http://other:1")));
        Assert.Equal(new Uri("http://localhost:8080/"), Address(("ASPNETCORE_URLS", "https://+:5001;http://*:8080")));
        Assert.Equal(new Uri("http://localhost:5000/"), Address(("ASPNETCORE_URLS", "http://0.0.0.0:5000")));
        Assert.Equal(new Uri("http://localhost:5000/"), Address(("ASPNETCORE_URLS", "http://[::]:5000")));
        Assert.Equal(new Uri("http://127.0.0.1:7000/"), Address(("ASPNETCORE_URLS", "http://127.0.0.1:7000")));
        Assert.Equal(new Uri("http://localhost:8080/"), Address(("ASPNETCORE_HTTP_PORTS", "8080;8081")));
        Assert.Equal(new Uri("http://127.0.0.1:7000/"), Address(("ASPNETCORE_URLS", "http://127.0.0.1:7000"), ("ASPNETCORE_HTTP_PORTS", "8080")));
        Assert.Null(Address(("DOTNETCQRS_WRITER_URL", "not a url")));
    }
}
