using System.Text.Json;
using DotnetCqrs.Deciders;
using DotnetCqrs.EventStore;
using DotnetCqrs.Postgres;
using DotnetCqrs.Tests.Postgres;
using Xunit;

namespace DotnetCqrs.Tests;

/// <summary>A stream that continues another and has its state brought forward (<see cref="Continuation"/>), on SQLite and
/// on Postgres: the same tests, so the two stores cannot differ.</summary>
[Collection("postgres")]
public class ContinuationTests(PostgresFixture fx)
{
    private sealed record Account(bool Exists, decimal? Balance, string? Owner);
    private sealed record Paid(decimal Amount);
    private sealed record OpenedBy(string Owner);

    private static readonly JsonSerializerOptions Json = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    private static Decider<Account> Accounts(string version = "1", List<string>? folded = null) => new()
    {
        TypedRejections = true,
        StateVersion = version,
        Continues = new Dictionary<string, string> { ["OpenYear"] = "previousId" },
        CarriesTo = new Dictionary<string, string> { ["YearClosed"] = "nextId" },
        InitialState = () => new Account(false, null, null),
        Decide = (state, cmd) =>
        {
            if (cmd.Name == "Open") return [new NewEvent("Opened", cmd.Payload)];
            if (!state.Exists) throw new DoesNotExistException("account does not exist");
            if (state.Owner != cmd.Actor) throw new CommandForbiddenException("not yours");
            if (cmd.Name == "Spend" && JsonSerializer.Deserialize<Paid>(cmd.Payload, Json)!.Amount > (state.Balance ?? 0))
                throw new CommandRejectedException("not enough");
            return cmd.Name switch
            {
                "Pay" => [new NewEvent("Paid", cmd.Payload)],
                "Spend" => [new NewEvent("Spent", cmd.Payload)],
                "OpenYear" => [new NewEvent("YearOpened", cmd.Payload)],
                "CloseYear" => [new NewEvent("YearClosed", cmd.Payload)],
                _ => throw new CommandRejectedException($"unknown command: {cmd.Name}"),
            };
        },
        Evolve = (state, ev) =>
        {
            folded?.Add($"{ev.AggregateId}#{ev.Sequence}");
            return ev.Type switch
            {
                "Opened" => state with { Exists = true, Owner = JsonSerializer.Deserialize<OpenedBy>(ev.Data, Json)!.Owner },
                "Paid" => state with { Balance = (state.Balance ?? 0) + JsonSerializer.Deserialize<Paid>(ev.Data, Json)!.Amount },
                "Spent" => state with { Balance = (state.Balance ?? 0) - JsonSerializer.Deserialize<Paid>(ev.Data, Json)!.Amount },
                _ => state,
            };
        },
    };

    private async Task<IEventStore> OpenAsync(string kind)
    {
        if (kind == "sqlite") return await SqliteEventStore.OpenAsync(":memory:");
        Skip.IfNot(fx.Available, fx.SkipReason);
        return await PostgresEventStore.OpenAsync(await fx.NewSchemaAsync());
    }

    private static DeciderRegistry Registry(IEventStore store, string version = "1", List<string>? folded = null)
    {
        var registry = new DeciderRegistry(store);
        registry.Register("account", Accounts(version, folded));
        return registry;
    }

    private static Task<IReadOnlyList<Event>> Send(DeciderRegistry r, string id, string name, string payload, string actor = "jo") =>
        r.HandleAsync("account", id, new Command(name, payload, Actor: actor));

    private static async Task<string> RefusedAsync(Task sent)
    {
        var ex = await Assert.ThrowsAnyAsync<CommandRejectedException>(() => sent);
        Assert.True(DeciderRegistry.IsRejection(ex));
        return ex.Message;
    }

    private static async Task TwoYearsAsync(DeciderRegistry r)
    {
        await Send(r, "a", "Open", """{"owner":"jo"}""");
        await Send(r, "a", "Pay", """{"amount":10.50}""");
        await Send(r, "b", "OpenYear", """{"previousId":"a"}""");
        await Send(r, "b", "Pay", """{"amount":1}""");
    }

    [SkippableTheory]
    [InlineData("sqlite")]
    [InlineData("postgres")]
    public async Task Until_the_year_before_is_closed_a_decision_replays_both_then_only_its_own(string kind)
    {
        await using var store = await OpenAsync(kind);
        var folded = new List<string>();
        var r = Registry(store, folded: folded);
        await TwoYearsAsync(r);
        await Send(r, "a", "Pay", """{"amount":2}"""); // late, and it counts at once

        Assert.Equal("not enough", await RefusedAsync(Send(r, "b", "Spend", """{"amount":13.51}""")));
        folded.Clear();
        await Send(r, "b", "Spend", """{"amount":3.50}""");
        Assert.Equal(["a#1", "a#2", "a#3", "b#1", "b#2"], folded);

        await Send(r, "a", "CloseYear", """{"nextId":"b"}""");
        folded.Clear();
        Assert.Equal("not enough", await RefusedAsync(Send(r, "b", "Spend", """{"amount":10.01}""")));
        Assert.Equal(["b#1", "b#2", "b#3"], folded);

        // another version of the fold passes the kept state over, and answers the same from both years
        folded.Clear();
        var changed = Registry(store, "2", folded);
        Assert.Equal("not enough", await RefusedAsync(Send(changed, "b", "Spend", """{"amount":10.01}""")));
        Assert.Equal(["a#1", "a#2", "a#3", "a#4", "b#1", "b#2", "b#3"], folded);
        var last = Assert.Single(await Send(changed, "b", "Spend", """{"amount":10}"""));
        Assert.Equal(4, last.Sequence);
    }

    [SkippableTheory]
    [InlineData("sqlite")]
    [InlineData("postgres")]
    public async Task The_kept_state_is_at_sequence_0_and_no_consumer_is_given_it(string kind)
    {
        await using var store = await OpenAsync(kind);
        var r = Registry(store);
        await TwoYearsAsync(r);
        var closed = Assert.Single(await Send(r, "a", "CloseYear", """{"nextId":"b"}"""));

        var next = await store.LoadStreamAsync("account", "b");
        Assert.True(Continuation.IsCarriedState(next[0]));
        var state = CarriedState.FromJson(next[0].Data);
        Assert.Equal(("1", "a", 3L), (state.StateVersion, state.From, state.FromSequence));
        Assert.Equal("""{"exists":true,"balance":10.50,"owner":"jo"}""", state.State.GetRawText());
        Assert.Equal("a", Continuation.StringField(next[1].Metadata, Continuation.ContinuesField));
        Assert.Equal("b", Continuation.StringField(closed.Metadata, Continuation.CarriedToField));

        var polled = await store.PollAsync(0, 100);
        Assert.DoesNotContain(polled, Continuation.IsCarriedState);
        Assert.Equal(await store.HeadPositionAsync(), polled[^1].Position);
        Assert.Empty(await store.EventsBeforeAsync([Continuation.CarriedStateType], long.MaxValue));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            store.AppendAsync("account", "c", 0, [new NewEvent(Continuation.CarriedStateType, "{}")]));
    }

    [SkippableTheory]
    [InlineData("sqlite")]
    [InlineData("postgres")]
    public async Task What_cannot_continue_or_close_is_refused(string kind)
    {
        await using var store = await OpenAsync(kind);
        var r = Registry(store);
        await TwoYearsAsync(r);

        Assert.Equal("account does not exist", await RefusedAsync(Send(r, "x", "OpenYear", """{"previousId":"none"}""")));
        Assert.Equal("not yours", await RefusedAsync(Send(r, "x", "OpenYear", """{"previousId":"b"}""", "al")));
        Assert.Equal("a new account must name the one it continues", await RefusedAsync(Send(r, "x", "OpenYear", "{}")));
        Assert.Equal("account already exists", await RefusedAsync(Send(r, "b", "OpenYear", """{"previousId":"a"}""")));
        Assert.Equal("account \"a\" is already continued by \"b\"", await RefusedAsync(Send(r, "x", "OpenYear", """{"previousId":"a"}""")));
        Assert.Equal("account \"c\" does not continue \"a\"", await RefusedAsync(Send(r, "a", "CloseYear", """{"nextId":"c"}""")));
        await Send(r, "c", "OpenYear", """{"previousId":"b"}""");
        Assert.Equal("account \"b\" cannot be closed before the one it continues, \"a\"",
            await RefusedAsync(Send(r, "b", "CloseYear", """{"nextId":"c"}""")));
        await Send(r, "a", "CloseYear", """{"nextId":"b"}""");
        Assert.Equal("account \"a\" is closed: \"b\" continues it", await RefusedAsync(Send(r, "a", "Pay", """{"amount":1}""")));
        await Send(r, "b", "CloseYear", """{"nextId":"c"}""");
        await Send(r, "c", "Spend", """{"amount":11.50}""");
    }

    [SkippableTheory]
    [InlineData("sqlite")]
    [InlineData("postgres")]
    public async Task A_decision_starts_again_when_a_stream_it_read_has_moved(string kind)
    {
        await using var store = await OpenAsync(kind);
        await TwoYearsAsync(Registry(store));
        NewEvent[] one = [new NewEvent("Spent", """{"amount":1}""")];

        await Assert.ThrowsAsync<ConcurrencyException>(() =>
            store.AppendDecidedAsync(new DecidedAppend("account", "b", 2, one, [new StreamHead("account", "a", 1)])));
        // a second continuation, and a second state brought forward, that got past the registry's own check
        await Assert.ThrowsAsync<ConcurrencyException>(() => store.AppendDecidedAsync(new DecidedAppend("account", "x", 0,
            [new NewEvent("YearOpened", "{}", """{"continues":"a"}""")], [new StreamHead("account", "a", 2)])));
        await Send(Registry(store), "a", "CloseYear", """{"nextId":"b"}""");
        var carry = new Carry("b", CarriedState.FromJson((await store.LoadStreamAsync("account", "b"))[0].Data));
        await Assert.ThrowsAsync<ConcurrencyException>(() =>
            store.AppendDecidedAsync(new DecidedAppend("account", "a", 3, one, [], carry)));

        Assert.Equal(3, (await store.LoadStreamAsync("account", "a")).Count);
        Assert.Equal(3, (await store.LoadStreamAsync("account", "b")).Count);
        Assert.Empty(await store.LoadStreamAsync("account", "x"));
    }

    /// <summary>Asked inside the append, so it must use its index and never read the log.</summary>
    [Fact]
    public async Task Which_stream_continues_another_is_found_by_its_index()
    {
        var path = Path.Combine(Path.GetTempPath(), $"continues-{Guid.NewGuid():N}.db");
        await using var store = await SqliteEventStore.OpenAsync(path);
        await using var connection = new Microsoft.Data.Sqlite.SqliteConnection($"Data Source={path}");
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = "EXPLAIN QUERY PLAN " + SqliteEventStore.ContinuedBySql;
        command.Parameters.AddWithValue("$aggregate", "a");
        command.Parameters.AddWithValue("$aggregateId", "b");
        await using var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        Assert.Contains("idx_events_continues", reader.GetString(3));
    }

    private sealed record Forgetful(bool Exists)
    {
        public int Count { get; } = 3;
    }

    [Fact]
    public async Task A_state_its_json_would_not_bring_back_is_not_kept()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var r = new DeciderRegistry(store);
        r.Register("thing", new Decider<Forgetful>
        {
            StateVersion = "1",
            Continues = new Dictionary<string, string> { ["Next"] = "previousId" },
            CarriesTo = new Dictionary<string, string> { ["Close"] = "nextId" },
            InitialState = () => new Forgetful(false),
            Decide = (_, cmd) => [new NewEvent(cmd.Name, cmd.Payload)],
            Evolve = (_, _) => new Forgetful(true),
        });
        await r.HandleAsync("thing", "a", new Command("Begin", "{}"));
        await r.HandleAsync("thing", "b", new Command("Next", """{"previousId":"a"}"""));

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            r.HandleAsync("thing", "a", new Command("Close", """{"nextId":"b"}""")));

        Assert.Equal("Forgetful.Count is not kept by its JSON", ex.Message);
        Assert.False(DeciderRegistry.IsRejection(ex));
        Assert.Single(await store.LoadStreamAsync("thing", "a"));
    }
}
