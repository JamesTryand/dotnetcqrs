using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using DotnetCqrs.Deciders;
using DotnetCqrs.EventStore;

namespace DotnetCqrs.Edges;

/// <summary>
/// eventmodelschema's architecture schema (0.2.0) <c>edgeMessage</c>: what crosses between two systems, whatever
/// carries it. A public event at its public version, with only the fields some internal edge from it maps. The same
/// shape pocketcqrs's <c>edges.Message</c> sends and reads, so either runtime can be on either end of an edge.
/// </summary>
public sealed record EdgeMessage(
    [property: JsonPropertyName("id")] string Id,
    [property: JsonPropertyName("system")] string System,
    [property: JsonPropertyName("event")] string Event,
    [property: JsonPropertyName("version")] int Version,
    [property: JsonPropertyName("data")] JsonObject Data,
    [property: JsonPropertyName("correlationId"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    string? CorrelationId = null,
    // coordinating document 0.4.0: the source event's position in its own stream (its aggregate instance's, 1 for the
    // first; never the store's). An edge may derive it into a command field. A sender on an older runtime leaves it out.
    [property: JsonPropertyName("sequence"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    long? Sequence = null);

/// <summary>One public event this system publishes for its internal edges: its type in this store, its name and
/// public version in the coordinating document, and the only fields that leave.</summary>
public sealed record EdgeOut(string EventType, string System, string Event, int Version, IReadOnlyList<string> Fields);

/// <summary>One internal edge into this system: the source event at its version, the local aggregate and command,
/// the source field the target stream id comes from (rule 2), and each command field's source field (rule 1). Since
/// coordinating document 0.4.0, <paramref name="TargetFields"/> names the fields of a target id made of several (then
/// <paramref name="TargetField"/> is empty), joined by <see cref="Edges.JoinTarget"/>, and
/// <paramref name="Derived"/> maps a command field to a value the edge itself makes:
/// <see cref="Edges.DerivedTargetId"/> or <see cref="Edges.DerivedSequence"/>.</summary>
public sealed record EdgeIn(
    string Id, string FromSystem, string FromEvent, int FromVersion,
    string Aggregate, string Command, string TargetField, IReadOnlyDictionary<string, string> Fields,
    IReadOnlyList<string>? TargetFields = null, IReadOnlyDictionary<string, string>? Derived = null)
{
    /// <summary>Whether <paramref name="m"/> is this edge's source event, at its version.</summary>
    public bool Matches(EdgeMessage m) => m.System == FromSystem && m.Event == FromEvent && m.Version == FromVersion;

    /// <summary>The command <paramref name="m"/> becomes on this edge, and the stream it goes to; <c>null</c> when
    /// the message has no value for a target field (the command has nowhere to go, so it is dropped). Throws
    /// <see cref="EdgeSequenceMissingException"/> when the edge derives the sequence and the message carries none: the
    /// command is never sent without it, so a carrier keeps the message as a dead letter.</summary>
    public EdgeCommand? Translate(EdgeMessage m)
    {
        var id = TargetIdOf(m.Data);
        if (id is null) return null;
        var values = new SortedDictionary<string, JsonNode?>(StringComparer.Ordinal);
        foreach (var (commandField, eventField) in Fields)
            if (m.Data.TryGetPropertyValue(eventField, out var value))
                values[commandField] = value?.DeepClone();
        foreach (var (commandField, what) in Derived ?? new Dictionary<string, string>())
        {
            if (what == Edges.DerivedTargetId) values[commandField] = JsonValue.Create(id);
            else if (what == Edges.DerivedSequence)
            {
                if (m.Sequence is not { } sequence || sequence < 1) throw new EdgeSequenceMissingException(Id, commandField);
                values[commandField] = JsonValue.Create(sequence);
            }
            else
                throw new InvalidOperationException(
                    $"edges: edge {Id} derives \"{what}\" into \"{commandField}\", which is neither \"{Edges.DerivedTargetId}\" nor \"{Edges.DerivedSequence}\"");
        }
        var payload = new JsonObject();
        foreach (var (k, v) in values) payload[k] = v;
        return new EdgeCommand(Aggregate, id, new DotnetCqrs.Deciders.Command(Command, payload.ToJsonString()));
    }

    // the stream id the data names on this edge: TargetField's value, or TargetFields' values joined
    private string? TargetIdOf(JsonObject data)
    {
        if (TargetFields is not { Count: > 0 } several) return Edges.TargetId(data[TargetField]);
        var parts = new List<string>(several.Count);
        foreach (var f in several)
        {
            if (Edges.TargetId(data[f]) is not { } part) return null;
            parts.Add(part);
        }
        return Edges.JoinTarget(parts);
    }
}

/// <summary>Thrown by <see cref="EdgeIn.Translate"/> when the edge derives the sequence and the message carries none
/// (its sender's runtime is older): the command is never sent without it, so a carrier keeps the message as a dead
/// letter rather than dropping it.</summary>
public sealed class EdgeSequenceMissingException(string edge, string field) : InvalidOperationException(
    $"edges: edge {edge}: the message carries no sequence, which the edge derives into \"{field}\"; kept as a dead letter, never sent without it");

/// <summary>A translated command and the stream it goes to.</summary>
public sealed record EdgeCommand(string Aggregate, string Id, Command Command);

/// <summary>What a system's edge tables mean. No carrier is named here: a host hands <see cref="Publish"/>'s
/// messages to whatever sends them, and each message it receives to <see cref="Find"/> and
/// <see cref="EdgeIn.Translate"/>. Which carrier, and its subjects and credentials, is surface tooling's.</summary>
public static class Edges
{
    /// <summary>A value an edge derives into a command field (coordinating document 0.4.0): the target id it makes,
    /// one field's value or several joined.</summary>
    public const string DerivedTargetId = "targetId";

    /// <summary>A value an edge derives into a command field: the source event's position in its own stream.</summary>
    public const string DerivedSequence = "sequence";

    /// <summary>A target id made of several fields' values (coordinating document 0.4.0): each with <c>%</c> written
    /// <c>%25</c> and <c>:</c> written <c>%3A</c>, joined by <c>:</c> in order, so two different sets of values never make
    /// one id. eventmodelschema's architecture-check.js and pocketcqrs's <c>edges.JoinTarget</c> join exactly so.</summary>
    public static string JoinTarget(IEnumerable<string> parts) =>
        string.Join(":", parts.Select(p => p.Replace("%", "%25").Replace(":", "%3A")));

    /// <summary>The message <paramref name="ev"/> becomes, or <c>null</c> when no internal edge starts from its
    /// type (it stays in this system).</summary>
    public static EdgeMessage? Publish(IReadOnlyList<EdgeOut> outs, Event ev)
    {
        var o = outs.FirstOrDefault(x => x.EventType == ev.Type);
        if (o is null) return null;
        var data = JsonNode.Parse(ev.Data) as JsonObject
            ?? throw new InvalidOperationException($"event {ev.Id} ({ev.Type}) data is not an object");
        return new EdgeMessage(ev.Id, o.System, o.Event, o.Version, Only(data, o.Fields), Correlation(ev), ev.Sequence);
    }

    /// <summary>Keeps only the named fields of <paramref name="data"/>: what a sender publishes.</summary>
    public static JsonObject Only(JsonObject data, IEnumerable<string> fields)
    {
        var kept = new JsonObject();
        foreach (var f in fields)
            if (data.TryGetPropertyValue(f, out var v))
                kept[f] = v?.DeepClone();
        return kept;
    }

    /// <summary>The edges in <paramref name="ins"/> whose source is <paramref name="m"/>'s event, by id.</summary>
    public static IReadOnlyList<EdgeIn> Find(IEnumerable<EdgeIn> ins, EdgeMessage m) =>
        ins.Where(e => e.Matches(m)).OrderBy(e => e.Id, StringComparer.Ordinal).ToList();

    /// <summary>A target field's value as a stream id: a non-empty string, or a number written plainly (as
    /// pocketcqrs writes it); anything else has no target.</summary>
    public static string? TargetId(JsonNode? value)
    {
        if (value is not JsonValue v) return null;
        if (v.TryGetValue<string>(out var s)) return s.Length > 0 ? s : null;
        if (v.TryGetValue<JsonElement>(out var el) && el.ValueKind == JsonValueKind.Number)
            return el.GetDouble().ToString("R", CultureInfo.InvariantCulture);
        if (v.TryGetValue<double>(out var d)) return d.ToString("R", CultureInfo.InvariantCulture);
        if (v.TryGetValue<long>(out var l)) return l.ToString(CultureInfo.InvariantCulture);
        return null;
    }

    private static string Correlation(Event ev)
    {
        try
        {
            if (JsonNode.Parse(ev.Metadata) is JsonObject meta && meta["correlationId"] is JsonValue c &&
                c.TryGetValue<string>(out var corr) && corr.Length > 0)
                return corr;
        }
        catch (JsonException) { }
        return ev.Id;
    }
}
