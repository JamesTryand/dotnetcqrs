using DotnetCqrs.Consumers;
using DotnetCqrs.Deciders;
using DotnetCqrs.EventStore;
using DotnetCqrs.Reactors;

namespace DotnetCqrs.Tests;

/// <summary>
/// The venture hub's QUESTIONS GO1 (b) and GP1 (b), 2026-12-22: reactions bound for one stream run in the order of their
/// events, whichever reactor makes them, and while one is retried only later reactions to its stream wait. The shape is
/// commerce's: one reactor grants an entitlement when a purchase is paid, another revokes it when it is refunded, and
/// a revoke of an entitlement not there yet is refused, for good. The same cases as pocketcqrs's
/// reactors/order_test.go and consumers/reactions_test.go.
/// </summary>
public class ReactionOrderTests
{
    private sealed class ManualClock : TimeProvider
    {
        public DateTimeOffset Now { get; set; } = DateTimeOffset.UtcNow.AddDays(2);
        public override DateTimeOffset GetUtcNow() => Now;
    }

    private sealed class Fixed(string name, Dictionary<long, Reaction[]> at) : IReactor
    {
        public string Name => name;
        public IReadOnlyList<Reaction> React(Event ev) => at.GetValueOrDefault(ev.Position) ?? [];
    }

    private static Reaction[] To(string command, params string[] ids) =>
        [.. ids.Select(id => new Reaction("entitlement", id, new Command(command, $$"""{"id":"{{id}}"}""")))];

    // An entitlement store, some of whose streams are down; Log keeps what reached a verdict, in order.
    private sealed class World
    {
        public required SqliteEventStore Store { get; init; }
        public required DeciderRegistry Registry { get; init; }
        public ManualClock Clock { get; } = new();
        public HashSet<string> Down { get; } = [];
        public List<string> Log { get; } = [];

        public static async Task<World> CreateAsync(int events)
        {
            var store = await SqliteEventStore.OpenAsync(":memory:");
            await store.AppendAsync("purchase", "p", 0, [.. Enumerable.Repeat(new NewEvent("PurchaseRecorded", "{}"), events)]);
            var registry = new DeciderRegistry(store);
            var world = new World { Store = store, Registry = registry };
            registry.Register("entitlement", new Decider<bool>
            {
                TypedRejections = true,
                InitialState = () => false,
                Decide = (live, cmd) =>
                {
                    var id = System.Text.Json.JsonDocument.Parse(cmd.Payload).RootElement.GetProperty("id").GetString()!;
                    if (world.Down.Contains(id)) throw new InvalidOperationException("the store is down");
                    if (cmd.Name == "Revoke" && !live)
                    {
                        world.Log.Add($"refused Revoke {id}");
                        throw new CommandRejectedException("entitlement does not exist");
                    }
                    world.Log.Add($"{cmd.Name} {id}");
                    return [new NewEvent(cmd.Name, "{}")];
                },
                Evolve = (_, ev) => ev.Type == "Grant",
            });
            return world;
        }

        public ConsumerEngine Engine(params Fixed[] reactors)
        {
            var engine = new ConsumerEngine(Store, Store, timeProvider: Clock) { DeadLetters = Store, RetryFor = TimeSpan.FromHours(1) };
            foreach (var reactor in reactors)
                engine.Register(new ReactorConsumer(reactor, Registry));
            return engine;
        }
    }

    [Fact]
    public async Task A_reaction_waits_its_turn_when_both_events_arrive_in_one_pass()
    {
        var w = await World.CreateAsync(2);
        await w.Engine(new("revoke", new() { [2] = To("Revoke", "e1") }), new("grant", new() { [1] = To("Grant", "e1") })).RunOnceAsync();
        Assert.Equal(["Grant e1", "Revoke e1"], w.Log);
    }

    [Fact]
    public async Task A_reaction_does_not_overtake_a_reactor_still_retrying_an_earlier_event()
    {
        var w = await World.CreateAsync(3);
        w.Down.Add("e0");
        await w.Engine(new("grant", new() { [1] = To("Grant", "e0"), [2] = To("Grant", "e1") }), new("revoke", new() { [3] = To("Revoke", "e1") })).RunOnceAsync();
        Assert.Equal(["Grant e1", "Revoke e1"], w.Log); // and another buyer's failing grant held neither
    }

    [Fact]
    public async Task A_reaction_keeps_its_place_and_its_retry_time_across_a_restart()
    {
        var w = await World.CreateAsync(2);
        w.Down.Add("e1");
        Fixed grant = new("grant", new() { [1] = To("Grant", "e1") }), revoke = new("revoke", new() { [2] = To("Revoke", "e1") });
        await w.Engine(grant).RunOnceAsync();
        w.Clock.Now += TimeSpan.FromMinutes(50);
        var restarted = w.Engine(revoke, grant);
        await restarted.RunOnceAsync();
        Assert.Empty(w.Log);
        Assert.Empty(await w.Store.ListDeadLettersAsync());
        w.Clock.Now += TimeSpan.FromMinutes(11); // an hour after the first failure, not after the restart
        await restarted.RunOnceAsync();
        Assert.Equal(["reactor:grant", "reactor:revoke"], (await w.Store.ListDeadLettersAsync()).Select(l => l.Consumer));
        Assert.Empty(await w.Store.ListReactionRetriesAsync());
    }

    [Fact]
    public async Task Only_the_failing_reactions_stream_waits_and_it_goes_in_order_once_mended()
    {
        var w = await World.CreateAsync(4);
        w.Down.Add("s");
        var engine = w.Engine(
            new("b", new() { [2] = To("Revoke", "s"), [3] = To("Grant", "u") }),
            new("a", new() { [1] = To("Grant", "s"), [2] = To("Grant", "t"), [4] = To("Grant", "s") }));
        await engine.RunOnceAsync();
        Assert.Equal(["Grant t", "Grant u"], w.Log);
        w.Down.Clear();
        w.Clock.Now += TimeSpan.FromSeconds(1);
        await engine.RunOnceAsync();
        Assert.Equal(["Grant t", "Grant u", "Grant s", "Revoke s", "Grant s"], w.Log);
        Assert.Empty(await w.Store.ListReactionRetriesAsync());
        Assert.Empty(await w.Store.ListDeadLettersAsync(includeResolved: true));
    }

    // Fails without naming a stream, as a reactor whose own React throws does.
    private sealed class Throws(string name) : IReactor
    {
        public bool Broken { get; set; } = true;
        public string Name => name;
        // Only the purchases: one that also answered the grants it causes would never reach the end of the log.
        public IReadOnlyList<Reaction> React(Event ev) => ev.Type != "PurchaseRecorded" ? []
            : ev.Position == 1 && Broken ? throw new InvalidOperationException("a bug in the reactor")
            : To("Grant", $"{ev.Position}");
    }

    [Fact]
    public async Task A_failure_naming_no_stream_holds_nothing()
    {
        var w = await World.CreateAsync(2);
        var reactor = new Throws("bug");
        var engine = new ConsumerEngine(w.Store, w.Store, timeProvider: w.Clock) { DeadLetters = w.Store };
        engine.Register(new ReactorConsumer(reactor, w.Registry));
        await engine.RunOnceAsync();
        reactor.Broken = false;
        w.Clock.Now += TimeSpan.FromSeconds(1);
        await engine.RunOnceAsync();
        Assert.Equal(["Grant 2", "Grant 1"], w.Log); // known: nothing says what to wait for
    }

    [Fact]
    public async Task Reactors_at_different_positions_repeat_nothing()
    {
        var w = await World.CreateAsync(3);
        await w.Store.SaveCheckpointAsync("reactor:ahead", 2);
        Dictionary<long, Reaction[]> At(string id) => new() { [1] = To("Grant", id), [2] = To("Grant", id), [3] = To("Grant", id) };
        await w.Engine(new("ahead", At("a")), new("behind", At("b"))).RunOnceAsync();
        Assert.Equal(["Grant b", "Grant b", "Grant a", "Grant b"], w.Log);
    }

    [Fact]
    public async Task A_retry_whose_reactor_is_gone_is_kept_in_the_end()
    {
        var w = await World.CreateAsync(2);
        w.Down.Add("s");
        var engine = w.Engine(new("a", new() { [1] = To("Grant", "s") }), new("gone", new() { [2] = To("Revoke", "s") }), new("other", new()));
        await engine.RunOnceAsync();
        engine.Unregister("reactor:a");
        engine.Unregister("reactor:gone");
        for (var i = 0; i < 30; i++)
        {
            w.Clock.Now += TimeSpan.FromMinutes(5);
            await engine.RunOnceAsync();
        }
        var letters = await w.Store.ListDeadLettersAsync();
        Assert.Equal(["reactor:a", "reactor:gone"], letters.Select(l => l.Consumer));
        Assert.Contains("the store is down", letters[0].Error);
        Assert.Empty(await w.Store.ListReactionRetriesAsync());
    }

    [Fact]
    public async Task An_event_handed_over_again_keeps_one_retry()
    {
        var w = await World.CreateAsync(1);
        w.Down.Add("s");
        var engine = w.Engine(new Fixed("a", new() { [1] = To("Grant", "s", "u") }));
        await engine.RunOnceAsync();
        await w.Store.SaveCheckpointAsync("reactor:a", 0); // a stop between writing the retry and saving the position
        await engine.RunOnceAsync();
        Assert.Equal(2, Assert.Single(await w.Store.ListReactionRetriesAsync()).Holds.Count);
    }
}
