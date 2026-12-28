using DotnetCqrs.Deciders;
using DotnetCqrs.EventStore;
using DotnetCqrs.Reactors;

namespace DotnetCqrs.Tests;

/// <summary>A command for every matching row (eventmodelschema 6.5.0 <c>forEach</c>), at run time.</summary>
public class ForEachRowsTests
{
    private sealed class EndOnClose : IRowReactor
    {
        private static readonly ForEachRows Rows = new()
        {
            Key = "membershipId",
            Events = ["MemberJoined", "MemberPaused", "MembershipEnded"],
            Removes = ["MembershipEnded"],
            Sets = new Dictionary<string, IReadOnlyDictionary<string, string>>
            {
                ["MemberJoined"] = new Dictionary<string, string> { ["status"] = "\"active\"" },
                ["MemberPaused"] = new Dictionary<string, string> { ["status"] = "\"paused\"" },
            },
            Fields = ["clubId"],
            Match = [("clubId", "clubId"), ("status", "status")],
            Aggregate = "membership",
            IdField = "membershipId",
            Command = "EndMembership",
            FromRow = ["membershipId"],
            FromEvent = ["reason"],
        };

        public string Name => "endOnClose";
        public IReadOnlyCollection<string> RowEvents => Rows.Events;
        public bool Triggers(Event ev) => ev.Type == "ClubClosed";
        public IReadOnlyList<Reaction> ReactOver(Event ev, IReadOnlyList<Event> history) => Rows.Reactions(ev, history);
    }

    /// <summary>The rows standing just before the trigger, by the read model's rules (copied, set by an event, removed):
    /// one joined later is left out, and a second delivery repeats nothing.</summary>
    [Fact]
    public async Task The_consumer_sends_one_command_for_each_row_as_it_stood_before_the_trigger()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        async Task Add(string aggregate, string id, long after, string type, string data) =>
            await store.AppendAsync(aggregate, id, after, [new NewEvent(type, data)]);
        foreach (var (id, club) in new[] { ("m1", "c1"), ("m2", "c1"), ("m3", "c2"), ("m4", "c1") })
            await Add("membership", id, 0, "MemberJoined", $$"""{"clubId":"{{club}}"}""");
        await Add("membership", "m2", 1, "MembershipEnded", "{}");
        await Add("membership", "m4", 1, "MemberPaused", "{}");
        await Add("club", "c1", 0, "ClubClosed", """{"clubId":"c1","status":"active","reason":"no room"}""");
        await Add("membership", "m5", 0, "MemberJoined", """{"clubId":"c1"}""");

        var registry = new DeciderRegistry(store);
        registry.Register("membership", new Decider<bool>
        {
            InitialState = () => false,
            Decide = (_, cmd) => [new NewEvent("MembershipEnded", cmd.Payload)],
            Evolve = (state, _) => state,
        });
        var closed = (await store.LoadStreamAsync("club", "c1")).Single();
        var consumer = new ReactorConsumer(new EndOnClose(), registry);
        await consumer.ApplyAsync(closed, CancellationToken.None);
        await consumer.ApplyAsync(closed, CancellationToken.None);

        foreach (var (id, want) in new[] { ("m1", 2), ("m2", 2), ("m3", 1), ("m4", 2), ("m5", 1) })
            Assert.Equal(want, (await store.LoadStreamAsync("membership", id)).Count);
        Assert.Equal("""{"membershipId":"m1","reason":"no room"}""", (await store.LoadStreamAsync("membership", "m1"))[1].Data);
    }

    /// <summary>Several fields name the row together (schema 6.7.0): two rows that share one of them are two rows, and an
    /// event without one of them is an error, not a row keyed by nothing.</summary>
    [Fact]
    public void A_row_named_by_several_fields()
    {
        var rows = new ForEachRows
        {
            Key = "heldId", RowKeyFields = ["hall", "seat"], Events = ["SeatHeld", "SeatFreed"], Removes = ["SeatFreed"], Fields = ["show"],
            Match = [("show", "show")], Aggregate = "seat", IdField = "heldId", Command = "FreeSeat",
        };
        static Event On(string type, string data) => new(1, "e", "ledger", "l1", 1, type, data, "{}", "2026-10-01T00:00:00Z");
        var cancelled = On("ShowCancelled", """{"show":7}""");

        var sent = rows.Reactions(cancelled,
        [
            On("SeatHeld", """{"hall":"north","seat":"a1","show":7}"""),
            On("SeatHeld", """{"hall":"south","seat":"a1","show":7}"""),
            On("SeatHeld", """{"hall":"south:a","seat":"1","show":7}"""),
            On("SeatFreed", """{"hall":"north","seat":"a1"}"""),
        ]);

        Assert.Equal(["south%3Aa:1", "south:a1"], sent.Select(r => r.Id));
        Assert.Throws<InvalidOperationException>(() => rows.Reactions(cancelled, [On("SeatHeld", """{"hall":"north","show":7}""")]));
    }

    /// <summary>A store that gives no query of its own reads the same events through the log.</summary>
    [Fact]
    public async Task EventsBefore_gives_the_types_asked_for_before_the_position_in_order()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        for (var i = 0; i < 600; i++)
            await store.AppendAsync("a", $"s{i}", 0, [new NewEvent(i % 2 == 0 ? "Even" : "Odd", "{}")]);

        var own = await store.EventsBeforeAsync(["Even"], 591);
        var read = await ((IEventStore)new ReadThrough(store)).EventsBeforeAsync(["Even"], 591);

        Assert.Equal(295, own.Count);
        Assert.All(own, e => Assert.True(e.Type == "Even" && e.Position < 591));
        Assert.Equal(own.Select(e => e.Position), read.Select(e => e.Position));
    }

    private sealed class ReadThrough(IEventStore inner) : IEventStore
    {
        public Task<IReadOnlyList<Event>> PollAsync(long after, int limit, CancellationToken ct = default) => inner.PollAsync(after, limit, ct);
        public void Subscribe(Action<Event> handler) => inner.Subscribe(handler);
        public Task<IReadOnlyList<Event>> AppendAsync(string aggregate, string aggregateId, long expectedSequence, IReadOnlyList<NewEvent> events, CancellationToken ct = default) =>
            inner.AppendAsync(aggregate, aggregateId, expectedSequence, events, ct);
        public Task<IReadOnlyList<Event>> LoadStreamAsync(string aggregate, string aggregateId, CancellationToken ct = default) => inner.LoadStreamAsync(aggregate, aggregateId, ct);
        public Task<long> CheckpointAsync(string name, CancellationToken ct = default) => inner.CheckpointAsync(name, ct);
        public Task SaveCheckpointAsync(string name, long position, CancellationToken ct = default) => inner.SaveCheckpointAsync(name, position, ct);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
