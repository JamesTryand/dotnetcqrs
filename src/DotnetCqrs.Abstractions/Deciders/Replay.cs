using DotnetCqrs.EventStore;

namespace DotnetCqrs.Deciders;

/// <summary>What a stream's state is folded from: a state to start from (null for the initial one) and the events after
/// it, those of the streams it continues first. See <see cref="Continuation"/>.</summary>
internal sealed record Replay(
    CarriedState? Start, IReadOnlyList<Event> Events, IReadOnlyList<Event> Own, long Last, IReadOnlyList<StreamHead> Previous,
    string Continues, bool Forwarded, string ClosedInto)
{
    /// <summary>Loads by one rule: a stream with a carried state starts there; one without, whose first event continues
    /// another stream, starts with that stream, by the same rule; any other starts at its first event. A carried state
    /// made under another <paramref name="stateVersion"/> is passed over: the stream it came from is closed and kept, so
    /// replaying that gives the same answer.</summary>
    public static async Task<Replay> LoadAsync(IEventStore store, string aggregate, string id, string stateVersion, CancellationToken ct)
    {
        Replay? own = null;
        CarriedState? start = null;
        var previous = new List<StreamHead>();
        var segments = new List<IReadOnlyList<Event>>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var current = id; ;)
        {
            if (!seen.Add(current))
                throw new InvalidOperationException($"{aggregate}/{id} continues itself");
            var stream = await store.LoadStreamAsync(aggregate, current, ct);
            CarriedState? carried = null;
            if (stream.Count > 0 && Continuation.IsCarriedState(stream[0]))
            {
                carried = CarriedState.FromJson(stream[0].Data);
                stream = [.. stream.Skip(1)];
            }
            var last = stream.Count == 0 ? 0 : stream[^1].Sequence;
            var continues = stream.Count == 0 ? "" : Continuation.StringField(stream[0].Metadata, Continuation.ContinuesField);
            if (own is null)
                own = new Replay(null, stream, stream, last, [], continues, carried is not null,
                    stream.Count == 0 ? "" : Continuation.StringField(stream[^1].Metadata, Continuation.CarriedToField));
            else
                previous.Add(new StreamHead(aggregate, current, last));
            segments.Add(stream);
            if (carried is not null && stateVersion.Length > 0 && carried.StateVersion == stateVersion)
            {
                start = carried;
                break;
            }
            if (continues.Length == 0) break;
            current = continues;
        }
        if (segments.Count == 1) return own with { Start = start };
        segments.Reverse();
        return own with { Start = start, Previous = previous, Events = [.. segments.SelectMany(s => s)] };
    }

    /// <summary>This replay as that of a new stream continuing <paramref name="id"/>, the one it replays.</summary>
    public Replay Then(string aggregate, string id) =>
        new(Start, Events, [], 0, [new StreamHead(aggregate, id, Last), .. Previous], id, false, "");
}
