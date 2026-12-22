using System.Text.Json;
using DotnetCqrs.Consumers;
using DotnetCqrs.Crypto;
using DotnetCqrs.Deciders;
using DotnetCqrs.EventStore;
using DotnetCqrs.Host;
using DotnetCqrs.Reactors;
using DotnetCqrs.Tests.Crypto;

namespace DotnetCqrs.Tests;

/// <summary>
/// A consumer that sets aside (a reactor) has an event that keeps failing retried with growing gaps, then kept as a
/// dead letter, and goes on; a permanent failure (an erased subject) is kept at once; any other consumer never is
/// (the venture hub's QUESTIONS GM1, 2026-12-22). A person replays a dead letter by asking the running engine
/// (--retry-dead-letter). The clock is the engine's own, moved by hand: nothing here waits.
/// </summary>
public class ReactionSetAsideTests
{
    private sealed class ManualClock(DateTimeOffset start) : TimeProvider
    {
        public DateTimeOffset Now { get; set; } = start;

        public override DateTimeOffset GetUtcNow() => Now;
    }

    private sealed class AsideConsumer(long failAt, Exception? error) : IConsumer, ISetsAside
    {
        public string Name => "reactor:grant";
        public bool SetsAside => true;
        public Exception? Error { get; set; } = error;
        public Dictionary<long, int> Tries { get; } = [];
        public List<long> Applied { get; } = [];

        public Task ApplyAsync(Event ev, CancellationToken ct)
        {
            Tries[ev.Position] = Tries.GetValueOrDefault(ev.Position) + 1;
            if (ev.Position == failAt && Error is not null)
                throw Error;
            Applied.Add(ev.Position);
            return Task.CompletedTask;
        }
    }

    private sealed class PlainConsumer(long failAt) : IConsumer
    {
        public string Name => "orders";
        public int Tries { get; private set; }

        public Task ApplyAsync(Event ev, CancellationToken ct)
        {
            if (ev.Position != failAt) return Task.CompletedTask;
            Tries++;
            throw new InvalidOperationException("wrapped", new ErasedForTest());
        }
    }

    private sealed class ErasedForTest() : Exception("data subject 's1' has been erased"), IPermanentFailure
    {
        public bool Permanent => true;
    }

    // Three events, and a clock two days after they were written, so an event's age can never pass for how long it
    // has been retried.
    private static async Task<(SqliteEventStore Store, ConsumerEngine Engine, ManualClock Clock)> SetUpAsync(bool deadLetters = true)
    {
        var store = await SqliteEventStore.OpenAsync(":memory:");
        await store.AppendAsync("counter", "c1", 0, [new NewEvent("Ticked", "{}"), new NewEvent("Ticked", "{}"), new NewEvent("Ticked", "{}")]);
        var clock = new ManualClock(DateTimeOffset.UtcNow.AddDays(2));
        var engine = new ConsumerEngine(store, store, timeProvider: clock)
        {
            DeadLetters = deadLetters ? store : null,
            RetryFor = TimeSpan.FromHours(1),
        };
        return (store, engine, clock);
    }

    private static async Task<bool> PassFailsAsync(ConsumerEngine engine)
    {
        try
        {
            await engine.RunOnceAsync();
            return false;
        }
        catch (AggregateException)
        {
            return true;
        }
    }

    [Fact]
    public async Task A_failing_reaction_is_retried_with_growing_gaps_then_kept_as_a_dead_letter()
    {
        var (store, engine, clock) = await SetUpAsync();
        var consumer = new AsideConsumer(2, new InvalidOperationException("the key service is down"));
        engine.Register(consumer);

        // The first try fails: blocked, nothing kept, although the event is two days old.
        Assert.True(await PassFailsAsync(engine));
        Assert.Empty(await store.ListDeadLettersAsync());
        Assert.Equal(ConsumerState.Blocked, engine.Status().Single().State);
        // Within the gap the pass skips it: no try, still blocked.
        Assert.False(await PassFailsAsync(engine));
        Assert.Equal(1, consumer.Tries[2]);
        // The gaps grow: 1s, then 2s.
        clock.Now += TimeSpan.FromSeconds(1);
        await PassFailsAsync(engine);
        clock.Now += TimeSpan.FromSeconds(1);
        await PassFailsAsync(engine);
        Assert.Equal(2, consumer.Tries[2]);
        clock.Now += TimeSpan.FromSeconds(1);
        await PassFailsAsync(engine);
        Assert.Equal(3, consumer.Tries[2]);
        Assert.Equal(1, await store.CheckpointAsync("reactor:grant"));

        // An hour after the first try it is kept, and the consumer goes on.
        clock.Now += TimeSpan.FromHours(1);
        Assert.False(await PassFailsAsync(engine));
        var letter = Assert.Single(await store.ListDeadLettersAsync());
        Assert.Equal("reactor:grant", letter.Consumer);
        Assert.Equal(2, letter.EventPosition);
        Assert.Contains("key service is down", letter.Error);
        Assert.Equal([1L, 3L], consumer.Applied);
        Assert.Equal(3, await store.CheckpointAsync("reactor:grant"));
        Assert.NotEqual(ConsumerState.Blocked, engine.Status().Single().State);
    }

    [Fact]
    public async Task A_permanent_failure_is_kept_at_once()
    {
        var (store, engine, _) = await SetUpAsync();
        var consumer = new AsideConsumer(2, new InvalidOperationException("decide failed", new ErasedForTest()));
        engine.Register(consumer);

        Assert.False(await PassFailsAsync(engine));
        Assert.Single(await store.ListDeadLettersAsync());
        Assert.Equal(1, consumer.Tries[2]);
        Assert.Equal([1L, 3L], consumer.Applied);
    }

    [Fact]
    public async Task A_consumer_that_does_not_set_aside_is_retried_every_pass_and_never_kept()
    {
        var (store, engine, clock) = await SetUpAsync();
        var consumer = new PlainConsumer(2);
        engine.Register(consumer);

        for (var i = 0; i < 3; i++)
        {
            Assert.True(await PassFailsAsync(engine));
            clock.Now += TimeSpan.FromHours(2);
        }
        Assert.Empty(await store.ListDeadLettersAsync());
        Assert.Equal(3, consumer.Tries);
    }

    [Fact]
    public async Task With_no_dead_letter_store_the_event_is_retried_every_pass()
    {
        var (store, engine, clock) = await SetUpAsync(deadLetters: false);
        var consumer = new AsideConsumer(2, new ErasedForTest());
        engine.Register(consumer);

        for (var i = 0; i < 3; i++)
        {
            await PassFailsAsync(engine);
            clock.Now += TimeSpan.FromHours(2);
        }
        Assert.Empty(await store.ListDeadLettersAsync());
        Assert.Equal(3, consumer.Tries[2]);
        Assert.Equal([1L], consumer.Applied);
    }

    [Fact]
    public async Task A_replay_asked_for_is_taken_by_the_running_engine_oldest_first()
    {
        var (store, engine, _) = await SetUpAsync();
        var consumer = new AsideConsumer(2, new ErasedForTest());
        engine.Register(consumer);
        await engine.RunOnceAsync();
        var letter = Assert.Single(await store.ListDeadLettersAsync());

        // Still failing: an attempt recorded, the letter kept, the request taken off.
        await store.RequestDeadLetterRetryAsync(letter.Id);
        await engine.RunOnceAsync();
        var kept = Assert.Single(await store.ListDeadLettersAsync());
        Assert.Equal(2, kept.Attempts);
        Assert.Empty(await store.RequestedDeadLetterRetriesAsync());

        // Mended: the replay applies it and resolves the letter; the checkpoint does not move.
        consumer.Error = null;
        await store.RequestDeadLetterRetryAsync(letter.Id);
        await engine.RunOnceAsync();
        Assert.Empty(await store.ListDeadLettersAsync());
        Assert.Equal(2, consumer.Applied[^1]);
        Assert.Equal(3, await store.CheckpointAsync("reactor:grant"));

        await Assert.ThrowsAsync<KeyNotFoundException>(() => store.RequestDeadLetterRetryAsync(letter.Id));
        await Assert.ThrowsAsync<KeyNotFoundException>(() => engine.RedeliverAsync("reactor:gone", letter.Event));
    }

    // ---- an erased subject, through the real registry ----

    private static readonly JsonSerializerOptions Json = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    private sealed record CustomerState(bool Exists);
    private sealed record RegisteredPayload(Pii<string> Email);

    private static Decider<CustomerState> Customer() => new()
    {
        InitialState = () => new CustomerState(false),
        Decide = (state, cmd) => cmd.Name switch
        {
            "Register" when state.Exists => throw new InvalidOperationException("already registered"),
            "Register" => [NewEvent.Of("Registered", JsonSerializer.Deserialize<RegisteredPayload>(cmd.Payload, Json)!)],
            _ => throw new InvalidOperationException($"unknown command {cmd.Name}"),
        },
        Evolve = (state, ev) => ev.Type == "Registered" ? new CustomerState(true) : state,
    };

    // The shape a generated protector has: fresh personal data for an erased subject fails closed.
    private sealed class CustomerProtector(IKmsClient kms, ISubjectStatus subjects) : IPiiProtector
    {
        public Task<object> RevealAsync(object state, CancellationToken ct) => Task.FromResult(state);

        public async Task<IReadOnlyList<NewEvent>> ProtectAsync(string aggregateId, IReadOnlyList<NewEvent> events, CancellationToken ct)
        {
            var result = new List<NewEvent>(events.Count);
            foreach (var e in events)
            {
                if (e.Payload is not RegisteredPayload r) { result.Add(e); continue; }
                if (await subjects.IsErasedAsync(aggregateId, ct))
                    throw new SubjectErasedException(aggregateId);
                result.Add(e with { Payload = r with { Email = await r.Email.EncryptAsync(kms, aggregateId, ct) } });
            }
            return result;
        }
    }

    // Registers each person who signed up as a customer, with fresh personal data.
    private sealed class SignUpReactor : IReactor
    {
        public string Name => "signUp";

        public IReadOnlyList<Reaction> React(Event ev) => ev.Type == "SignedUp"
            ? [new Reaction("customer", ev.AggregateId, new Command("Register", $$"""{"email":"{{ev.AggregateId}}@example.com"}"""))]
            : [];
    }

    [Fact]
    public async Task A_reaction_for_an_erased_subject_is_kept_as_a_dead_letter_at_once_and_the_next_is_applied()
    {
        var kms = new KmsClient(new HttpClient(new FakeKmsHandler()) { BaseAddress = new Uri("https://kms.test/") });
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var registry = new DeciderRegistry(store);
        registry.RegisterDataSubjects();
        registry.Register("customer", Customer(), new CustomerProtector(kms, new SubjectStatus(store)));
        await store.AppendAsync("signup", "cust-1", 0, [new NewEvent("SignedUp", "{}")]);
        await store.AppendAsync("signup", "cust-2", 0, [new NewEvent("SignedUp", "{}")]);
        await registry.HandleAsync(DataSubject.Aggregate, "cust-1", new Command(DataSubject.EraseSubjectCommand, "{}"));

        var engine = new ConsumerEngine(store, store) { DeadLetters = store };
        engine.Register(new ReactorConsumer(new SignUpReactor(), registry));
        await engine.RunOnceAsync();

        var letter = Assert.Single(await store.ListDeadLettersAsync());
        Assert.Equal("reactor:signUp", letter.Consumer);
        Assert.Equal("cust-1", letter.Event.AggregateId);
        Assert.Contains("erased", letter.Error);
        Assert.Empty(await store.LoadStreamAsync("customer", "cust-1"));
        Assert.Single(await store.LoadStreamAsync("customer", "cust-2"));
    }

    // ---- the host's commands ----

    [Fact]
    public async Task The_hosts_commands_list_ask_for_a_replay_and_dismiss()
    {
        var (store, engine, _) = await SetUpAsync();
        engine.Register(new AsideConsumer(2, new ErasedForTest()));
        await engine.RunOnceAsync();
        var letter = Assert.Single(await store.ListDeadLettersAsync());

        var output = new StringWriter();
        var error = new StringWriter();
        Assert.Equal(0, await DeadLetterCommand.RunAsync(["--dead-letters"], store, output, error));
        Assert.Contains($"#{letter.Id} [pending] reactor:grant", output.ToString());

        Assert.Equal(0, await DeadLetterCommand.RunAsync(["--retry-dead-letter", "all"], store, output, error));
        Assert.Equal(letter.Id, Assert.Single(await store.RequestedDeadLetterRetriesAsync()).Id);

        Assert.Equal(0, await DeadLetterCommand.RunAsync(["--dismiss-dead-letter", letter.Id.ToString()], store, output, error));
        Assert.Empty(await store.ListDeadLettersAsync());
        Assert.Single(await store.ListDeadLettersAsync(includeResolved: true));
        Assert.Empty(await store.RequestedDeadLetterRetriesAsync());

        Assert.Equal(1, await DeadLetterCommand.RunAsync(["--retry-dead-letter", "999"], store, output, error));
        Assert.Equal(2, await DeadLetterCommand.RunAsync(["--retry-dead-letter"], store, output, error));
        Assert.True(DeadLetterCommand.Handles(["--dead-letters"]));
        Assert.False(DeadLetterCommand.Handles(["--verify"]));
    }
}
