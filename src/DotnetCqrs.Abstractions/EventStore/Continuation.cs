using System.Text.Json;

namespace DotnetCqrs.EventStore;

/// <summary>
/// How one stream continues another, so that a long one can be split into periods (a year of an account, say).
/// <list type="bullet">
/// <item>The new stream's first event names the one before it (<see cref="ContinuesField"/> in its metadata), for good.</item>
/// <item>Until the one before is closed, a replay reads both, oldest first.</item>
/// <item>Closing it writes, in one transaction, its last event (<see cref="CarriedToField"/> in its metadata) and the new
/// stream's sequence 0: the state the old one ended with. A replay of the new stream then starts there.</item>
/// </list>
/// Sequences are otherwise 1-based, and only that closing writes a sequence 0. It is for replay alone: consumers have had
/// every event it stands for, so only <see cref="IEventStore.LoadStreamAsync"/> returns it.
/// </summary>
public static class Continuation
{
    /// <summary>The metadata key, on a stream's first event, naming the stream it continues.</summary>
    public const string ContinuesField = "continues";

    /// <summary>The metadata key, on a closed stream's last event, naming the stream its state was brought forward into.</summary>
    public const string CarriedToField = "carriedTo";

    /// <summary>The type of the event at sequence 0.</summary>
    public const string CarriedStateType = "$carriedState";

    /// <summary>Whether <paramref name="ev"/> is a stream's sequence 0.</summary>
    public static bool IsCarriedState(Event ev) => ev.Sequence == 0 && ev.Type == CarriedStateType;

    /// <summary>One string field of a JSON object, "" when it has none.</summary>
    public static string StringField(string json, string field)
    {
        if (string.IsNullOrEmpty(json) || !json.Contains(field, StringComparison.Ordinal)) return "";
        try
        {
            using var doc = JsonDocument.Parse(json);
            return doc.RootElement.ValueKind == JsonValueKind.Object
                && doc.RootElement.TryGetProperty(field, out var value)
                && value.ValueKind == JsonValueKind.String ? value.GetString()! : "";
        }
        catch (JsonException)
        {
            return "";
        }
    }

    /// <summary>Refuses an ordinary append of <see cref="CarriedStateType"/>. For a store's own use.</summary>
    public static void CheckNotReserved(IReadOnlyList<NewEvent> events)
    {
        foreach (var ev in events)
            if (ev.Type == CarriedStateType)
                throw new ArgumentException($"only bringing a stream forward writes {CarriedStateType}", nameof(events));
    }
}

/// <summary>The data of the event at sequence 0. <c>State</c> is the decider's folded state as JSON; <c>StateVersion</c>
/// names the fold that made it, and a decider with another replays the previous stream instead; <c>From</c> and
/// <c>FromSequence</c> are the stream it was folded from and its last event.</summary>
public sealed record CarriedState(JsonElement State, string StateVersion, string From, long FromSequence)
{
    private static readonly JsonSerializerOptions Options = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    /// <summary>As the event's data holds it.</summary>
    public string ToJson() => JsonSerializer.Serialize(this, Options);

    /// <summary>Reads an event's data.</summary>
    public static CarriedState FromJson(string data) => JsonSerializer.Deserialize<CarriedState>(data, Options)
        ?? throw new JsonException("a carried state is empty");
}

/// <summary>A stream and the sequence of its last event.</summary>
public sealed record StreamHead(string Aggregate, string AggregateId, long Sequence);

/// <summary>The state a closing stream leaves at sequence 0 of <c>To</c>, the stream that continues it.</summary>
public sealed record Carry(string To, CarriedState State);

/// <summary>One decided command to append: its events, the other streams the decision was made from, which must still
/// end where they did, and the state it brings forward.</summary>
public sealed record DecidedAppend(
    string Aggregate, string AggregateId, long ExpectedSequence, IReadOnlyList<NewEvent> Events,
    IReadOnlyList<StreamHead> Unchanged, Carry? Carry = null);
