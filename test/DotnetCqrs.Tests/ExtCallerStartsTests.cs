using System.Net;
using DotnetCqrs.Consumers;
using DotnetCqrs.EventStore;
using DotnetCqrs.ExtCalling;

namespace DotnetCqrs.Tests;

/// <summary>
/// Where an external caller's rules start. A caller that has never run starts at the end of the log, so adding one to a
/// system with history never repeats old calls; one that has run makes every call it owes. Each test drives the real
/// engine and worker, and reads which calls reached the outside service.
/// </summary>
public class ExtCallerStartsTests
{
    private sealed class Outside : HttpMessageHandler
    {
        public List<string> Called { get; } = [];

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Called.Add(request.RequestUri!.AbsolutePath.TrimStart('/'));
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK));
        }
    }

    /// <summary>A source that cannot say where its log ends (the interface's default).</summary>
    private sealed class NoHead(IPollSource inner) : IPollSource
    {
        public Task<IReadOnlyList<Event>> PollAsync(long after, int limit, CancellationToken ct = default) => inner.PollAsync(after, limit, ct);
        public void Subscribe(Action<Event> handler) => inner.Subscribe(handler);
    }

    private sealed class NoDispatch : IFollowUpDispatcher
    {
        public Task DispatchAsync(FollowUpDispatch followUp, CancellationToken ct) => Task.CompletedTask;
    }

    private static Rule Calls(string eventType, bool backfill = false) => new()
    {
        EventType = eventType,
        Backfill = backfill,
        BuildRequest = ev => new HttpRequestMessage(HttpMethod.Post, $"https://example.invalid/{ev.AggregateId}"),
        HandleResponse = (_, _) => Task.FromResult<IReadOnlyList<FollowUp>>([]),
    };

    /// <summary>One start of the host: a new engine and caller over <paramref name="store"/>.</summary>
    private static async Task<(ConsumerEngine Engine, ExtCallerConsumer Caller, Outside Outside)> StartAsync(
        SqliteEventStore store, IPollSource? source = null, params Rule[] rules)
    {
        var outside = new Outside();
        var engine = new ConsumerEngine(source ?? store, store);
        var caller = await ExtCallerConsumer.RegisterAsync(engine, new ExtCallerConfig
        {
            Name = "charge", Rules = rules, Http = new HttpClient(outside), Dispatcher = new NoDispatch(), DeadLetters = store, Outbox = store,
        });
        return (engine, caller, outside);
    }

    private static Task HappenedAsync(SqliteEventStore store, string id, string eventType = "OrderPlaced") =>
        store.AppendAsync("order", id, 0, [new NewEvent(eventType, "{}")]);

    private static async Task PassAsync(ConsumerEngine engine, ExtCallerConsumer caller)
    {
        await engine.RunOnceAsync();
        await caller.Worker.ProcessDueAsync();
    }

    [Fact]
    public async Task A_new_caller_makes_no_call_for_what_happened_before_it()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        await HappenedAsync(store, "old");

        var (engine, caller, outside) = await StartAsync(store, null, Calls("OrderPlaced"));
        await HappenedAsync(store, "before-the-first-pass"); // committed once the caller is registered: not history
        await PassAsync(engine, caller);
        await HappenedAsync(store, "after");
        await PassAsync(engine, caller);

        Assert.Equal(["before-the-first-pass", "after"], outside.Called);
    }

    [Fact]
    public async Task A_restart_before_the_first_pass_does_not_move_the_start()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        await HappenedAsync(store, "old");
        await StartAsync(store, null, Calls("OrderPlaced")); // stopped before its first pass
        await HappenedAsync(store, "while-stopped");

        var (engine, caller, outside) = await StartAsync(store, null, Calls("OrderPlaced"));
        await PassAsync(engine, caller);

        Assert.Equal(["while-stopped"], outside.Called);
    }

    [Fact]
    public async Task A_caller_that_ran_before_starts_were_recorded_makes_every_call_it_owes()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        await HappenedAsync(store, "called");
        await store.SaveCheckpointAsync("extcall:charge", (await store.HeadPositionAsync())!.Value); // an earlier release's caller
        await HappenedAsync(store, "owed");

        var (engine, caller, outside) = await StartAsync(store, null, Calls("OrderPlaced"));
        await PassAsync(engine, caller);

        Assert.Equal(["owed"], outside.Called);
    }

    [Fact]
    public async Task A_rule_added_to_a_running_caller_starts_where_the_caller_is()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var (engine, caller, _) = await StartAsync(store, null, Calls("OrderPlaced"));
        await HappenedAsync(store, "old", "OrderCancelled");
        await PassAsync(engine, caller);
        await HappenedAsync(store, "while-stopped", "OrderCancelled");

        var (again, both, outside) = await StartAsync(store, null, Calls("OrderPlaced"), Calls("OrderCancelled"));
        await PassAsync(again, both);

        Assert.Equal(["while-stopped"], outside.Called);
    }

    [Fact]
    public async Task Backfill_calls_for_the_past_too_once()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        await HappenedAsync(store, "old");

        var (engine, caller, outside) = await StartAsync(store, null, Calls("OrderPlaced", backfill: true));
        await PassAsync(engine, caller);
        Assert.Equal(["old"], outside.Called);

        // Left in the configuration, it is neither refused nor repeated at the next start.
        var (again, same, outsideAgain) = await StartAsync(store, null, Calls("OrderPlaced", backfill: true));
        await PassAsync(again, same);
        Assert.Empty(outsideAgain.Called);
    }

    [Fact]
    public async Task Backfill_is_refused_on_a_caller_that_has_already_run()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        await HappenedAsync(store, "old");
        var (engine, caller, _) = await StartAsync(store, null, Calls("OrderPlaced"));
        await PassAsync(engine, caller);

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            StartAsync(store, null, Calls("OrderPlaced"), Calls("OrderCancelled", backfill: true)));

        Assert.Contains("a caller (Name) of its own", refused.Message);
        Assert.Equal(["OrderPlaced"], (await store.StartsAsync("extcall:charge")).Keys); // nothing recorded for it
    }

    [Fact]
    public async Task Backfill_added_to_a_rule_that_already_has_a_start_is_refused_not_ignored()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        await HappenedAsync(store, "old");
        await StartAsync(store, null, Calls("OrderPlaced")); // starts after "old", and never ran

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            StartAsync(store, null, Calls("OrderPlaced", backfill: true)));

        Assert.Contains("already starts after position 1", refused.Message);
    }

    [Fact]
    public async Task A_log_that_cannot_say_where_it_ends_is_refused_rather_than_read_from_the_start()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        await HappenedAsync(store, "old");

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            StartAsync(store, new NoHead(store), Calls("OrderPlaced")));

        Assert.Contains("cannot say where the log ends", refused.Message);
        Assert.Empty(await store.StartsAsync("extcall:charge"));
    }

    [Fact]
    public async Task A_recorded_start_stands_when_recorded_again()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        await store.RecordStartsAsync("extcall:charge", new Dictionary<string, long> { ["OrderPlaced"] = 3 });

        await store.RecordStartsAsync("extcall:charge", new Dictionary<string, long> { ["OrderPlaced"] = 9, ["OrderCancelled"] = 9 });

        Assert.Equal(new Dictionary<string, long> { ["OrderPlaced"] = 3, ["OrderCancelled"] = 9 }, await store.StartsAsync("extcall:charge"));
        Assert.Empty(await store.StartsAsync("extcall:other"));
    }
}
