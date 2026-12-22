using DotnetCqrs.Consumers;
using DotnetCqrs.Deciders;
using DotnetCqrs.EventStore;
using DotnetCqrs.Reactors;

namespace DotnetCqrs.Tests;

/// <summary>
/// The venture hub's QUESTIONS GM4 (b), 2026-12-22: a refused reaction stays a refusal; a later reaction to a stream
/// with a dead letter, or with an earlier reaction still being retried, waits behind it, so replaying in order recovers
/// both. The fake consumers here do what <see cref="ReactorConsumer"/> does: ask before each reaction, and hold what
/// is not yet applied when one fails.
/// </summary>
public class ReactionHoldsTests
{
    private static readonly StreamRef S = new("offering", "s");
    private static readonly StreamRef T = new("offering", "t");

    private sealed class ManualClock(DateTimeOffset start) : TimeProvider
    {
        public DateTimeOffset Now { get; set; } = start;
        public override DateTimeOffset GetUtcNow() => Now;
    }

    private sealed class Erased() : Exception("data subject 's1' has been erased"), IPermanentFailure
    {
        public bool Permanent => true;
    }

    // Reacts to the events at the positions in targets, one reaction per stream, in order.
    private sealed class ReactorLike(string name, Dictionary<long, StreamRef[]> targets) : IConsumer, ISetsAside
    {
        public string Name => "reactor:" + name;
        public bool SetsAside => true;
        public Dictionary<StreamRef, Exception> Fail { get; } = [];
        public List<string> Applied { get; } = [];

        public async Task ApplyAsync(Event ev, CancellationToken ct)
        {
            var streams = targets.GetValueOrDefault(ev.Position) ?? [];
            for (var i = 0; i < streams.Length; i++)
            {
                if (await ReactionHolds.HeldAsync(streams[i], ev.Position, ct) is { } waiting)
                    throw ReactionHolds.Hold(waiting, streams[i..]);
                if (Fail.TryGetValue(streams[i], out var error))
                    throw ReactionHolds.Hold(error, streams[i..]);
                Applied.Add($"{ev.Position}:{streams[i]}");
            }
        }
    }

    // Three events, and a clock two days after them.
    private static async Task<(SqliteEventStore Store, ConsumerEngine Engine, ManualClock Clock)> SetUpAsync(string path = ":memory:")
    {
        var store = await SqliteEventStore.OpenAsync(path);
        await store.AppendAsync("purchase", "p", 0, [new NewEvent("PurchaseRecorded", "{}"), new NewEvent("PurchaseRecorded", "{}"), new NewEvent("PurchaseRecorded", "{}")]);
        var clock = new ManualClock(DateTimeOffset.UtcNow.AddDays(2));
        var engine = new ConsumerEngine(store, store, timeProvider: clock) { DeadLetters = store, RetryFor = TimeSpan.FromHours(1) };
        return (store, engine, clock);
    }

    private static async Task PassAsync(ConsumerEngine engine)
    {
        try
        {
            await engine.RunOnceAsync();
        }
        catch (AggregateException)
        {
        }
    }

    private static async Task<Event> EventAtAsync(SqliteEventStore store, long position) =>
        (await store.PollAsync(position - 1, 1)).Single();

    [Fact]
    public async Task A_later_reaction_to_a_stream_with_a_dead_letter_is_kept_behind_it()
    {
        var (store, engine, _) = await SetUpAsync();
        var a = new ReactorLike("a", new() { [1] = [S] });
        a.Fail[S] = new Erased();
        var b = new ReactorLike("b", new() { [2] = [S], [3] = [T] });
        var same = new ReactorLike("same", new() { [1] = [S] });
        engine.Register(a);
        engine.Register(b);
        engine.Register(same);

        await engine.RunOnceAsync();
        var letters = await store.ListDeadLettersAsync();
        Assert.Equal(2, letters.Count);
        var (first, behind) = (letters[0], letters[1]);
        Assert.Equal("reactor:a", first.Consumer);
        Assert.Equal([S], first.Holds);
        Assert.Equal("reactor:b", behind.Consumer);
        Assert.Equal(2, behind.EventPosition);
        Assert.Contains($"#{first.Id}", behind.Error);
        Assert.Equal(1, behind.Attempts);
        Assert.Equal([S], behind.Holds);
        Assert.Equal(["3:offering/t"], b.Applied);
        Assert.Equal(["1:offering/s"], same.Applied);

        // Replayed out of order, the later one names the one to replay first.
        var refused = await Assert.ThrowsAnyAsync<Exception>(() => engine.RedeliverAsync("reactor:b", behind.Event));
        Assert.Contains($"#{first.Id}", refused.Message);
        a.Fail.Clear();
        await engine.RedeliverAsync("reactor:a", first.Event);
        await store.ResolveDeadLetterAsync(first.Id);
        await engine.RedeliverAsync("reactor:b", behind.Event);
        Assert.Equal(["1:offering/s", "3:offering/t", "2:offering/s"], a.Applied.Concat(b.Applied));
    }

    [Fact]
    public async Task A_later_reaction_waits_behind_one_still_being_retried_then_goes()
    {
        var (store, engine, clock) = await SetUpAsync();
        var a = new ReactorLike("a", new() { [1] = [S] });
        a.Fail[S] = new InvalidOperationException("key service unreachable");
        var b = new ReactorLike("b", new() { [2] = [S] });
        engine.Register(a);
        engine.Register(b);

        await PassAsync(engine);
        Assert.Empty(await store.ListDeadLettersAsync());
        Assert.Empty(b.Applied);
        Assert.Equal(ConsumerState.Blocked, engine.Status().Single(s => s.Name == "reactor:b").State);
        clock.Now += TimeSpan.FromMinutes(30);
        a.Fail.Clear();
        await PassAsync(engine);
        await PassAsync(engine);
        Assert.Equal(["1:offering/s"], a.Applied);
        Assert.Equal(["2:offering/s"], b.Applied);
        Assert.Empty(await store.ListDeadLettersAsync());
    }

    [Fact]
    public async Task A_waiting_reaction_is_kept_behind_the_one_ahead_once_that_is_kept()
    {
        var (store, engine, clock) = await SetUpAsync();
        var a = new ReactorLike("a", new() { [1] = [S] });
        a.Fail[S] = new InvalidOperationException("key service unreachable");
        var b = new ReactorLike("b", new() { [2] = [S] });
        engine.Register(a);
        engine.Register(b);

        for (var i = 0; i < 7; i++)
        {
            await PassAsync(engine);
            clock.Now += TimeSpan.FromMinutes(8); // to 56 minutes, under a's hour
        }
        Assert.Empty(await store.ListDeadLettersAsync());
        Assert.Empty(b.Applied);
        clock.Now += TimeSpan.FromMinutes(10);
        await PassAsync(engine);
        clock.Now += TimeSpan.FromMinutes(10);
        await PassAsync(engine);
        var letters = await store.ListDeadLettersAsync();
        Assert.Equal(["reactor:a", "reactor:b"], letters.Select(l => l.Consumer));
        Assert.Equal(1, letters[1].Attempts);
        Assert.Contains($"#{letters[0].Id}", letters[1].Error);
    }

    [Fact]
    public async Task Waiting_starts_no_retry_time()
    {
        var (store, engine, clock) = await SetUpAsync();
        var a = new ReactorLike("a", new() { [1] = [S] });
        a.Fail[S] = new InvalidOperationException("key service unreachable");
        var b = new ReactorLike("b", new() { [2] = [S] });
        engine.Register(a);
        engine.Register(b);

        for (var i = 0; i < 5; i++) // b waits behind a for 40 minutes
        {
            await PassAsync(engine);
            clock.Now += TimeSpan.FromMinutes(8);
        }
        a.Fail.Clear(); // a mended: it applies
        b.Fail[S] = new InvalidOperationException("the stream would not load"); // and b now fails on its own
        for (var i = 0; i < 10; i++) // 50 more minutes: 90 since b began to wait, 50 since it began to fail
        {
            await PassAsync(engine);
            clock.Now += TimeSpan.FromMinutes(5);
        }
        Assert.Equal(["1:offering/s"], a.Applied);
        Assert.Empty(await store.ListDeadLettersAsync());
        for (var i = 0; i < 3; i++)
        {
            clock.Now += TimeSpan.FromMinutes(5);
            await PassAsync(engine);
        }
        Assert.Equal("reactor:b", Assert.Single(await store.ListDeadLettersAsync()).Consumer);
    }

    [Fact]
    public async Task The_hold_is_read_from_the_store_after_a_restart_and_a_dismissal_elsewhere_lifts_it()
    {
        var path = Path.Combine(Path.GetTempPath(), $"dotnetcqrs-holds-{Guid.NewGuid():N}.db");
        try
        {
            var (store, first, _) = await SetUpAsync(path);
            await using (store)
            {
                var a = new ReactorLike("a", new() { [1] = [S] });
                a.Fail[S] = new Erased();
                first.Register(a);
                await first.RunOnceAsync();
                Assert.Single(await store.ListDeadLettersAsync());

                // A restart: a new engine knows nothing in memory; the store holds it.
                var restarted = new ConsumerEngine(store, store) { DeadLetters = store };
                var b = new ReactorLike("b", new() { [2] = [S], [4] = [S] });
                restarted.Register(b);
                await restarted.RunOnceAsync();
                var letters = await store.ListDeadLettersAsync();
                Assert.Equal(2, letters.Count);
                Assert.Equal(2, letters[1].EventPosition);

                // Dismissed by another process: the hold lifts for what comes next.
                await using (var other = await SqliteEventStore.OpenAsync(path))
                    foreach (var letter in await other.ListDeadLettersAsync())
                        await other.ResolveDeadLetterAsync(letter.Id);
                await store.AppendAsync("purchase", "p2", 0, [new NewEvent("PurchaseRecorded", "{}")]);
                await restarted.RunOnceAsync();
                Assert.Equal(["4:offering/s"], b.Applied);
            }
        }
        finally
        {
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            File.Delete(path);
        }
    }

    // ---- through the real reactor and registry ----

    private sealed class Poisoned() : Exception("cannot fold Poisoned"), IPermanentFailure
    {
        public bool Permanent => true;
    }

    // Grants anything; a stream carrying Poisoned cannot be folded (not a refusal, and permanent).
    private static Decider<bool> Offering() => new()
    {
        InitialState = () => false,
        Decide = (exists, cmd) => cmd.Name switch
        {
            "Create" => [new NewEvent("Created", "{}")],
            "Grant" when !exists => throw new InvalidOperationException("offering does not exist"),
            "Grant" => [new NewEvent("Granted", "{}")],
            "GrantAnyway" => [new NewEvent("Granted", "{}")],
            _ => throw new InvalidOperationException($"unknown command {cmd.Name}"),
        },
        Evolve = (_, ev) => ev.Type == "Poisoned" ? throw new Poisoned() : ev.Type == "Created" || ev.Type == "Granted",
    };

    private sealed class Fixed(string name, Dictionary<long, Reaction[]> at) : IReactor
    {
        public string Name => name;
        public IReadOnlyList<Reaction> React(Event ev) => at.GetValueOrDefault(ev.Position) ?? [];
    }

    private static Reaction To(string id, string command = "GrantAnyway") => new("offering", id, new Command(command, "{}"));

    [Fact]
    public async Task A_failed_event_holds_only_the_streams_not_yet_applied()
    {
        var (store, engine, _) = await SetUpAsync();
        await store.AppendAsync("offering", "s", 0, [new NewEvent("Poisoned", "{}")]);
        var registry = new DeciderRegistry(store);
        registry.Register("offering", Offering());
        engine.Register(new ReactorConsumer(new Fixed("x", new() { [1] = [To("t"), To("s"), To("u")] }), registry));
        engine.Register(new ReactorConsumer(new Fixed("y", new() { [2] = [To("t")], [3] = [To("u")] }), registry));

        await engine.RunOnceAsync();
        var letters = await store.ListDeadLettersAsync();
        Assert.Equal(2, letters.Count);
        Assert.Equal([new StreamRef("offering", "s"), new StreamRef("offering", "u")], letters[0].Holds);
        Assert.Equal(3, letters[1].EventPosition);
        Assert.Equal(2, (await store.LoadStreamAsync("offering", "t")).Count);
        Assert.Empty(await store.LoadStreamAsync("offering", "u"));
    }

    [Fact]
    public async Task A_reaction_already_applied_is_not_held_when_its_event_is_retried()
    {
        var (store, engine, clock) = await SetUpAsync();
        var broken = true;
        var registry = new DeciderRegistry(store);
        // Typed refusals: a fault inside Decide is no refusal, so it is retried.
        registry.Register("offering", new Decider<bool>
        {
            TypedRejections = true,
            InitialState = () => false,
            Decide = (_, cmd) => cmd.Name == "Flaky" && broken
                ? throw new InvalidOperationException("the price list would not load")
                : [new NewEvent("Granted", "{}")],
            Evolve = (_, _) => true,
        });
        engine.Register(new ReactorConsumer(new Fixed("x", new() { [2] = [To("a"), To("b", "Flaky")] }), registry));

        // a applies, b fails and is retried.
        await PassAsync(engine);
        Assert.Single(await store.LoadStreamAsync("offering", "a"));
        Assert.Empty(await store.ListDeadLettersAsync());
        // Meanwhile a letter for an earlier event holds a; b is mended.
        var first = (await store.PollAsync(0, 1)).Single();
        await store.AddDeadLetterHoldingAsync("reactor:other", first, "boom", [new StreamRef("offering", "a")]);
        broken = false;
        clock.Now += TimeSpan.FromSeconds(2);

        await PassAsync(engine);
        Assert.Single(await store.ListDeadLettersAsync()); // only the one planted
        Assert.Single(await store.LoadStreamAsync("offering", "a"));
        Assert.Single(await store.LoadStreamAsync("offering", "b"));
    }

    [Fact]
    public async Task A_refusal_keeps_no_letter_and_holds_nothing()
    {
        var (store, engine, _) = await SetUpAsync();
        var registry = new DeciderRegistry(store);
        registry.Register("offering", Offering());
        engine.Register(new ReactorConsumer(new Fixed("x", new() { [1] = [To("s", "Grant")] }), registry));
        engine.Register(new ReactorConsumer(new Fixed("y", new() { [2] = [To("s", "Create")] }), registry));

        await engine.RunOnceAsync();
        Assert.Empty(await store.ListDeadLettersAsync(includeResolved: true));
        Assert.Equal(["Created"], (await store.LoadStreamAsync("offering", "s")).Select(e => e.Type));
    }
}
