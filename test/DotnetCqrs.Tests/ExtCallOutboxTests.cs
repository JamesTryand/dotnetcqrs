using System.Net;
using DotnetCqrs.Consumers;
using DotnetCqrs.Deciders;
using DotnetCqrs.EventStore;
using DotnetCqrs.ExtCalling;

namespace DotnetCqrs.Tests;

/// <summary>
/// The external caller's outbox. The consumer only records the event; the worker
/// makes the call outside the engine, retries it after its back-off, and dispatches the response's follow-ups. A
/// follow-up refused for a concurrency conflict is dispatched again at once (its decider decides afresh), up to three
/// times, then is an attempt like a failed call, retried later without calling the outside service again. Before, the
/// call (and a sleep between its retries) ran inside the engine, and a conflict dead-lettered the event.
/// </summary>
public class ExtCallOutboxTests
{
    private sealed class FakeHandler(Func<HttpRequestMessage, HttpResponseMessage> respond) : HttpMessageHandler
    {
        public int CallCount { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            CallCount++;
            return Task.FromResult(respond(request));
        }
    }

    /// <summary>Dispatches by asking <paramref name="answer"/> what to do with each attempt (null: applied).</summary>
    private sealed class FakeDispatcher(Func<FollowUpDispatch, int, Exception?> answer) : IFollowUpDispatcher
    {
        public List<string> Applied { get; } = [];
        public Dictionary<string, int> Attempts { get; } = [];
        public TaskCompletionSource AllApplied { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int Expected { get; init; } = 1;

        public Task DispatchAsync(FollowUpDispatch followUp, CancellationToken ct)
        {
            var attempt = Attempts[followUp.Id] = Attempts.GetValueOrDefault(followUp.Id) + 1;
            if (answer(followUp, attempt) is { } refusal) throw refusal;
            Applied.Add(followUp.Id);
            if (Applied.Count == Expected) AllApplied.TrySetResult();
            return Task.CompletedTask;
        }
    }

    /// <summary>The store's outbox, with the database gone for one look at what is due next, or one at what is due.</summary>
    private sealed class FailsOnce(IExtCallOutbox inner, bool atNextDue) : IExtCallOutbox
    {
        private int _left = 1;
        private void Fail(bool here) { if (here && Interlocked.Decrement(ref _left) >= 0) throw new IOException("database unreachable"); }
        public Task EnqueueAsync(string consumer, Event ev, DateTimeOffset now, CancellationToken ct = default) => inner.EnqueueAsync(consumer, ev, now, ct);
        public Task<IReadOnlyList<ExtCallOutboxEntry>> DueAsync(string consumer, DateTimeOffset now, int limit, CancellationToken ct = default)
        { Fail(!atNextDue); return inner.DueAsync(consumer, now, limit, ct); }
        public Task<DateTimeOffset?> NextDueAsync(string consumer, CancellationToken ct = default) { Fail(atNextDue); return inner.NextDueAsync(consumer, ct); }
        public Task UpdateAsync(long id, int attempts, DateTimeOffset nextAttemptAt, string? followUps, int dispatched, CancellationToken ct = default) =>
            inner.UpdateAsync(id, attempts, nextAttemptAt, followUps, dispatched, ct);
        public Task RemoveAsync(long id, CancellationToken ct = default) => inner.RemoveAsync(id, ct);
        public Task<IReadOnlyDictionary<string, long>> StartsAsync(string consumer, CancellationToken ct = default) => inner.StartsAsync(consumer, ct);
        public Task RecordStartsAsync(string consumer, IReadOnlyDictionary<string, long> starts, CancellationToken ct = default) => inner.RecordStartsAsync(consumer, starts, ct);
    }

    // It stopped for good, and nobody was told: the call waiting was never made, nor any after it.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_worker_goes_on_after_the_database_fails_once(bool atNextDue)
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var dispatcher = new FakeDispatcher((_, _) => null) { Expected = 2 };
        var calls = 0;
        var (consumer, _) = await BuildAsync(store, dispatcher, retry: new RetryPolicy(MaxAttempts: 3, Backoff: TimeSpan.FromMilliseconds(50)),
            respond: _ => new HttpResponseMessage(Interlocked.Increment(ref calls) == 1 ? HttpStatusCode.BadGateway : HttpStatusCode.OK),
            outbox: new FailsOnce(store, atNextDue));
        await consumer.ApplyAsync(await PlacedAsync(store), CancellationToken.None);

        using var stop = new CancellationTokenSource();
        var run = consumer.Worker.RunAsync(stop.Token);
        await dispatcher.AllApplied.Task.WaitAsync(TimeSpan.FromSeconds(10)); // nothing new is recorded to wake it
        stop.Cancel();
        await run;
    }

    private sealed class NeverReads(IExtCallOutbox inner) : IExtCallOutbox
    {
        public int Looks;
        public Task EnqueueAsync(string consumer, Event ev, DateTimeOffset now, CancellationToken ct = default) => inner.EnqueueAsync(consumer, ev, now, ct);
        public Task<IReadOnlyList<ExtCallOutboxEntry>> DueAsync(string consumer, DateTimeOffset now, int limit, CancellationToken ct = default)
        { Interlocked.Increment(ref Looks); throw new IOException("database unreachable"); }
        public Task<DateTimeOffset?> NextDueAsync(string consumer, CancellationToken ct = default) => inner.NextDueAsync(consumer, ct);
        public Task UpdateAsync(long id, int attempts, DateTimeOffset nextAttemptAt, string? followUps, int dispatched, CancellationToken ct = default) =>
            inner.UpdateAsync(id, attempts, nextAttemptAt, followUps, dispatched, ct);
        public Task RemoveAsync(long id, CancellationToken ct = default) => inner.RemoveAsync(id, ct);
        public Task<IReadOnlyDictionary<string, long>> StartsAsync(string consumer, CancellationToken ct = default) => inner.StartsAsync(consumer, ct);
        public Task RecordStartsAsync(string consumer, IReadOnlyDictionary<string, long> starts, CancellationToken ct = default) => inner.RecordStartsAsync(consumer, starts, ct);
    }

    // With a call waiting it looked again at once, for as long as the database was away.
    [Fact]
    public async Task A_database_that_stays_away_is_not_asked_without_a_pause()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var outbox = new NeverReads(store);
        var (consumer, _) = await BuildAsync(store, new FakeDispatcher((_, _) => null), outbox: outbox);
        await consumer.ApplyAsync(await PlacedAsync(store), CancellationToken.None);

        using var stop = new CancellationTokenSource();
        var run = Task.Run(() => consumer.Worker.RunAsync(stop.Token));
        await Task.Delay(500);
        stop.Cancel();
        await run;
        Assert.InRange(outbox.Looks, 1, 2);
    }

    private sealed class CannotWrite(IExtCallOutbox inner) : IExtCallOutbox
    {
        public bool Full = true;
        private void Write() { if (Full) throw new IOException("disk full"); }
        public Task EnqueueAsync(string consumer, Event ev, DateTimeOffset now, CancellationToken ct = default) => inner.EnqueueAsync(consumer, ev, now, ct);
        public Task<IReadOnlyList<ExtCallOutboxEntry>> DueAsync(string consumer, DateTimeOffset now, int limit, CancellationToken ct = default) => inner.DueAsync(consumer, now, limit, ct);
        public Task<DateTimeOffset?> NextDueAsync(string consumer, CancellationToken ct = default) => inner.NextDueAsync(consumer, ct);
        public Task UpdateAsync(long id, int attempts, DateTimeOffset nextAttemptAt, string? followUps, int dispatched, CancellationToken ct = default)
        { Write(); return inner.UpdateAsync(id, attempts, nextAttemptAt, followUps, dispatched, ct); }
        public Task RemoveAsync(long id, CancellationToken ct = default) { Write(); return inner.RemoveAsync(id, ct); }
        public Task<IReadOnlyDictionary<string, long>> StartsAsync(string consumer, CancellationToken ct = default) => inner.StartsAsync(consumer, ct);
        public Task RecordStartsAsync(string consumer, IReadOnlyDictionary<string, long> starts, CancellationToken ct = default) => inner.RecordStartsAsync(consumer, starts, ct);
    }

    // The call went out first and could then not be written down, so it went out again at every pass, attempts or no.
    [Fact]
    public async Task While_the_store_cannot_be_written_no_call_goes_out_and_afterwards_one_does()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var outbox = new CannotWrite(store);
        var dispatcher = new FakeDispatcher((_, _) => null) { Expected = 2 };
        var (consumer, handler) = await BuildAsync(store, dispatcher, outbox: outbox);
        await consumer.ApplyAsync(await PlacedAsync(store), CancellationToken.None);

        for (var pass = 0; pass < 3; pass++) await Assert.ThrowsAsync<IOException>(() => consumer.Worker.ProcessDueAsync());
        Assert.Equal(0, handler.CallCount);

        outbox.Full = false;
        await consumer.Worker.ProcessDueAsync();
        Assert.Equal(1, handler.CallCount);
        Assert.Equal(["a-o1", "b-o1"], dispatcher.Applied);
        Assert.Empty(await store.ListDeadLettersAsync());
    }

    // The outside service had answered; one short failure in passing its answer on gave it up, whatever attempts were allowed.
    [Theory]
    [InlineData("refused connection", true)]
    [InlineData("timeout", true)]
    [InlineData("503", true)]
    [InlineData("the store fails", true)]
    [InlineData("400", false)]
    [InlineData("403", false)]
    [InlineData("no such aggregate", false)]
    public async Task An_answer_that_meets_a_passing_failure_is_passed_on_later_without_calling_out_again(string failure, bool passing)
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var clock = new ExtCallerTests.ManualClock(new DateTimeOffset(2026, 10, 14, 9, 0, 0, TimeSpan.Zero));
        var dispatcher = new FakeDispatcher((f, attempt) => f.Id != "b-o1" || attempt > 1 ? null : failure switch
        {
            "refused connection" => new HttpRequestException("connection refused"),
            "timeout" => new TaskCanceledException("the request timed out"),
            "the store fails" => new IOException("database unreachable"),
            "no such aggregate" => new UnknownAggregateException("task"),
            _ => new GatewayDispatchException(int.Parse(failure), "no"),
        }) { Expected = 2 };
        var (consumer, handler) = await BuildAsync(store, dispatcher, clock, new RetryPolicy(MaxAttempts: 5, Backoff: TimeSpan.FromMinutes(5)));

        await consumer.ApplyAsync(await PlacedAsync(store), CancellationToken.None);
        await consumer.Worker.ProcessDueAsync();
        clock.Advance(TimeSpan.FromMinutes(5));
        await consumer.Worker.ProcessDueAsync();

        Assert.Equal(1, handler.CallCount);
        Assert.Equal(passing ? ["a-o1", "b-o1"] : ["a-o1"], dispatcher.Applied);
        Assert.Equal(passing ? 0 : 1, (await store.ListDeadLettersAsync()).Count);
    }

    [Fact]
    public async Task A_call_whose_rule_was_taken_away_is_kept_as_a_dead_letter()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var (consumer, handler) = await BuildAsync(store, new FakeDispatcher((_, _) => null));
        var refund = (await store.AppendAsync("order", "o1", 0, [new NewEvent("RefundDue", "{}")]))[0];
        await store.EnqueueAsync("extcall:verify", refund, DateTimeOffset.UtcNow); // as an earlier configuration did

        await consumer.Worker.ProcessDueAsync();

        var letter = Assert.Single(await store.ListDeadLettersAsync());
        Assert.Contains("no rule for RefundDue any more", letter.Error);
        Assert.Null(await store.NextDueAsync("extcall:verify"));
        Assert.Equal(0, handler.CallCount);
    }

    private static ConcurrencyException Conflict(string id) => new("task", id, 2, 1);

    private static Rule TwoTasksRule() => new()
    {
        EventType = "OrderPlaced",
        BuildRequest = _ => new HttpRequestMessage(HttpMethod.Post, "https://example.invalid/verify"),
        HandleResponse = (ev, _) => Task.FromResult<IReadOnlyList<FollowUp>>(
            [new FollowUp("task", $"a-{ev.AggregateId}", "CreateTask", "{}"), new FollowUp("task", $"b-{ev.AggregateId}", "CreateTask", "{}")]),
    };

    private static async Task<(ExtCallerConsumer Consumer, FakeHandler Handler)> BuildAsync(SqliteEventStore store, IFollowUpDispatcher dispatcher,
        TimeProvider? time = null, RetryPolicy? retry = null, Func<HttpRequestMessage, HttpResponseMessage>? respond = null,
        IExtCallOutbox? outbox = null)
    {
        var handler = new FakeHandler(respond ?? (_ => new HttpResponseMessage(HttpStatusCode.OK)));
        var consumer = await ExtCallerConsumer.RegisterAsync(new ConsumerEngine(store, store), new ExtCallerConfig
        {
            Name = "verify", Rules = [TwoTasksRule()], Http = new HttpClient(handler), Dispatcher = dispatcher,
            DeadLetters = store, Outbox = outbox ?? store, Time = time ?? TimeProvider.System, Retry = retry ?? new RetryPolicy(),
        });
        return (consumer, handler);
    }

    private static async Task<Event> PlacedAsync(SqliteEventStore store, string orderId = "o1") =>
        (await store.AppendAsync("order", orderId, 0, [new NewEvent("OrderPlaced", "{}")]))[0];

    [Fact]
    public async Task The_engine_only_records_the_event_once_however_often_it_is_delivered()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var dispatcher = new FakeDispatcher((_, _) => null) { Expected = 2 };
        var (consumer, handler) = await BuildAsync(store, dispatcher);
        var placed = await PlacedAsync(store);

        await consumer.ApplyAsync(placed, CancellationToken.None);
        await consumer.ApplyAsync(placed, CancellationToken.None);

        Assert.Equal(0, handler.CallCount);
        Assert.Single(await store.DueAsync("extcall:verify", DateTimeOffset.UtcNow, 10));
        Assert.Equal(1, await consumer.Worker.ProcessDueAsync());
        Assert.Equal(1, handler.CallCount);
        Assert.Equal(["a-o1", "b-o1"], dispatcher.Applied);
        Assert.Empty(await store.DueAsync("extcall:verify", DateTimeOffset.UtcNow, 10));
    }

    [Fact]
    public async Task A_follow_up_meeting_a_conflict_is_dispatched_again_at_once()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        // a-o1 conflicts twice, then applies (its third dispatch, the last of the three at once).
        var dispatcher = new FakeDispatcher((f, attempt) => f.Id == "a-o1" && attempt <= 2 ? Conflict(f.Id) : null) { Expected = 2 };
        var (consumer, handler) = await BuildAsync(store, dispatcher);

        await consumer.ApplyAsync(await PlacedAsync(store), CancellationToken.None);
        await consumer.Worker.ProcessDueAsync();

        Assert.Equal(["a-o1", "b-o1"], dispatcher.Applied);
        Assert.Equal(3, dispatcher.Attempts["a-o1"]);
        Assert.Equal(1, handler.CallCount);
        Assert.Empty(await store.ListDeadLettersAsync());
        Assert.Null(await store.NextDueAsync("extcall:verify"));
    }

    [Fact]
    public async Task A_remote_gateways_409_is_a_conflict_too()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var dispatcher = new FakeDispatcher((f, attempt) => f.Id == "a-o1" && attempt == 1 ? new GatewayDispatchException(409, "conflict") : null) { Expected = 2 };
        var (consumer, _) = await BuildAsync(store, dispatcher);

        await consumer.ApplyAsync(await PlacedAsync(store), CancellationToken.None);
        await consumer.Worker.ProcessDueAsync();

        Assert.Equal(["a-o1", "b-o1"], dispatcher.Applied);
        Assert.Empty(await store.ListDeadLettersAsync());
    }

    [Fact]
    public async Task A_lasting_conflict_is_retried_after_the_back_off_without_calling_out_again_from_where_it_stopped()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var clock = new ExtCallerTests.ManualClock(new DateTimeOffset(2026, 10, 14, 9, 0, 0, TimeSpan.Zero));
        // b-o1 conflicts on its first three dispatches (all at once), then applies.
        var dispatcher = new FakeDispatcher((f, attempt) => f.Id == "b-o1" && attempt <= 3 ? Conflict(f.Id) : null) { Expected = 2 };
        var (consumer, handler) = await BuildAsync(store, dispatcher, clock, new RetryPolicy(MaxAttempts: 3, Backoff: TimeSpan.FromMinutes(5)));

        await consumer.ApplyAsync(await PlacedAsync(store), CancellationToken.None);
        await consumer.Worker.ProcessDueAsync();
        Assert.Equal(["a-o1"], dispatcher.Applied);
        Assert.Equal(3, dispatcher.Attempts["b-o1"]);
        Assert.Equal(clock.GetUtcNow().AddMinutes(5), await store.NextDueAsync("extcall:verify"));

        await consumer.Worker.ProcessDueAsync(); // not due yet
        Assert.Equal(3, dispatcher.Attempts["b-o1"]);

        clock.Advance(TimeSpan.FromMinutes(5));
        await consumer.Worker.ProcessDueAsync();

        Assert.Equal(["a-o1", "b-o1"], dispatcher.Applied); // a-o1 not dispatched again
        Assert.Equal(1, dispatcher.Attempts["a-o1"]);
        Assert.Equal(1, handler.CallCount); // the response was kept: no second call
        Assert.Empty(await store.ListDeadLettersAsync());
    }

    [Theory]
    [InlineData("a-o1")]
    [InlineData("b-o1")]
    public async Task A_worker_stopped_mid_dispatch_resumes_without_calling_out_or_dispatching_again(string stoppedAt)
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        using var stop = new CancellationTokenSource();
        // The worker is stopped (the host shutting down) as it dispatches a follow-up the first time.
        var dispatcher = new FakeDispatcher((f, attempt) =>
        {
            if (f.Id != stoppedAt || attempt > 1) return null;
            stop.Cancel();
            return new OperationCanceledException(stop.Token);
        }) { Expected = 2 };
        var (consumer, handler) = await BuildAsync(store, dispatcher);

        await consumer.ApplyAsync(await PlacedAsync(store), CancellationToken.None);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => consumer.Worker.ProcessDueAsync(stop.Token));
        await consumer.Worker.ProcessDueAsync();

        Assert.Equal(["a-o1", "b-o1"], dispatcher.Applied);
        Assert.Equal(stoppedAt == "a-o1" ? 2 : 1, dispatcher.Attempts["a-o1"]); // a-o1 applied once either way
        Assert.Equal(1, handler.CallCount);
        Assert.Empty(await store.ListDeadLettersAsync());
    }

    [Fact]
    public async Task A_conflict_lasting_past_the_attempts_is_dead_lettered()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var dispatcher = new FakeDispatcher((f, _) => f.Id == "a-o1" ? Conflict(f.Id) : null);
        var (consumer, _) = await BuildAsync(store, dispatcher); // one attempt

        await consumer.ApplyAsync(await PlacedAsync(store), CancellationToken.None);
        await consumer.Worker.ProcessDueAsync();

        Assert.Equal(3, dispatcher.Attempts["a-o1"]);
        var dead = Assert.Single(await store.ListDeadLettersAsync());
        Assert.Contains("dispatching follow-up 1/2", dead.Error);
        Assert.Null(await store.NextDueAsync("extcall:verify"));
    }

    [Fact]
    public async Task A_recorded_call_survives_a_restart()
    {
        var path = Path.Combine(Path.GetTempPath(), $"extcall-outbox-{Guid.NewGuid():N}.db");
        try
        {
            await using (var store = await SqliteEventStore.OpenAsync(path))
            {
                var (consumer, handler) = await BuildAsync(store, new FakeDispatcher((_, _) => null));
                await consumer.ApplyAsync(await PlacedAsync(store), CancellationToken.None);
                Assert.Equal(0, handler.CallCount);
            }
            await using (var reopened = await SqliteEventStore.OpenAsync(path))
            {
                var dispatcher = new FakeDispatcher((_, _) => null) { Expected = 2 };
                var (consumer, handler) = await BuildAsync(reopened, dispatcher);
                await consumer.Worker.ProcessDueAsync();
                Assert.Equal(1, handler.CallCount);
                Assert.Equal(["a-o1", "b-o1"], dispatcher.Applied);
            }
        }
        finally
        {
            foreach (var file in new[] { path, path + "-wal", path + "-shm" })
                if (File.Exists(file)) File.Delete(file);
        }
    }

    [Fact(Timeout = 30000)]
    public async Task The_running_worker_is_woken_by_a_recorded_event_and_again_when_a_retry_falls_due()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var dispatcher = new FakeDispatcher((_, _) => null) { Expected = 2 };
        var calls = 0;
        // The first call fails; the retry, 200 ms later, succeeds.
        var (consumer, _) = await BuildAsync(store, dispatcher, retry: new RetryPolicy(MaxAttempts: 2, Backoff: TimeSpan.FromMilliseconds(200)),
            respond: _ => new HttpResponseMessage(++calls == 1 ? HttpStatusCode.ServiceUnavailable : HttpStatusCode.OK));
        using var stop = new CancellationTokenSource();
        var running = consumer.Worker.RunAsync(stop.Token);

        await consumer.ApplyAsync(await PlacedAsync(store), CancellationToken.None);
        await dispatcher.AllApplied.Task.WaitAsync(TimeSpan.FromSeconds(20));

        Assert.Equal(2, calls);
        stop.Cancel();
        await running;
    }
}
