using System.Text.Json;
using DotnetCqrs.Deciders;
using DotnetCqrs.EventStore;

namespace DotnetCqrs.Reactors;

/// <summary>An <see cref="IReactor"/> whose reactions depend on earlier events too: rows made of them, as they stood just
/// before the triggering event. <see cref="ReactorConsumer"/> reads those events from the log for each trigger and calls
/// <see cref="ReactOver"/> in place of <see cref="IReactor.React"/>, so a redelivery sees what the first delivery
/// saw.</summary>
public interface IRowReactor : IReactor
{
    /// <summary>The event types the rows are made of.</summary>
    IReadOnlyCollection<string> RowEvents { get; }

    /// <summary>Whether an event starts the reactor.</summary>
    bool Triggers(Event ev);

    /// <summary>Maps an event to reactions, given the row events before it, in log order.</summary>
    IReadOnlyList<Reaction> ReactOver(Event ev, IReadOnlyList<Event> history);

    /// <summary>Nothing: this reactor needs its history (<see cref="ReactOver"/>).</summary>
    IReadOnlyList<Reaction> IReactor.React(Event ev) => [];
}

/// <summary>A generated automation that sends one command for every matching row (eventmodelschema 6.5.0
/// <c>forEach</c>). The rows follow a read model's own rules, made here from its events: the read model itself
/// lags.</summary>
public sealed class ForEachRows
{
    /// <summary>The field holding a row's key.</summary>
    public required string Key { get; init; }

    /// <summary>The event field that names the row; null for the event's own stream.</summary>
    public string? RowKeyField { get; init; }

    /// <summary>The event fields that name the row together, in place of <see cref="RowKeyField"/> (schema 6.7.0): the row's
    /// key is their values joined. Empty: not used.</summary>
    public IReadOnlyList<string> RowKeyFields { get; init; } = [];

    /// <summary>Every event type the rows are made of. Each copies its fields onto its row, unless it is one of
    /// <see cref="Removes"/>, which removes it.</summary>
    public required IReadOnlyList<string> Events { get; init; }

    public IReadOnlyList<string> Removes { get; init; } = [];

    /// <summary>The literals an event sets, by event type and field, as JSON.</summary>
    public IReadOnlyDictionary<string, IReadOnlyDictionary<string, string>> Sets { get; init; } =
        new Dictionary<string, IReadOnlyDictionary<string, string>>();

    /// <summary>The copied row fields the automation uses.</summary>
    public IReadOnlyList<string> Fields { get; init; } = [];

    /// <summary>Each row field and the triggering event's field it must equal.</summary>
    public required IReadOnlyList<(string Row, string Event)> Match { get; init; }

    /// <summary>Where each command goes: <see cref="IdField"/> is a row field.</summary>
    public required string Aggregate { get; init; }

    public required string IdField { get; init; }

    public required string Command { get; init; }

    /// <summary>The command's fields, by where each comes from.</summary>
    public IReadOnlyList<string> FromRow { get; init; } = [];

    public IReadOnlyList<string> FromEvent { get; init; } = [];

    /// <summary>The command for each matching row, in the order of the rows' keys.</summary>
    public IReadOnlyList<Reaction> Reactions(Event ev, IReadOnlyList<Event> history)
    {
        var trigger = FieldsOf(ev);
        var reactions = new List<Reaction>();
        foreach (var row in Rows(history).Values)
        {
            if (!Match.All(m => Same(Value(row, m.Row), Value(trigger, m.Event)))) continue;
            var payload = new Dictionary<string, JsonElement>();
            foreach (var name in FromRow)
                if (Value(row, name) is { } value) payload[name] = value;
            foreach (var name in FromEvent)
                if (trigger.TryGetValue(name, out var said)) payload[name] = said; // null too: it clears (schema 6.9.0)
            // not a string: no target, which ReactorConsumer drops and logs
            var id = Value(row, IdField) is { ValueKind: JsonValueKind.String } target ? target.GetString()! : "";
            reactions.Add(new Reaction(Aggregate, id, new Command(Command, JsonSerializer.Serialize(payload))));
        }
        return reactions;
    }

    private SortedDictionary<string, Dictionary<string, JsonElement>> Rows(IReadOnlyList<Event> history)
    {
        var rows = new SortedDictionary<string, Dictionary<string, JsonElement>>(StringComparer.Ordinal);
        foreach (var ev in history)
        {
            if (!Events.Contains(ev.Type)) continue;
            var data = FieldsOf(ev);
            var key = RowKeyFields.Count > 0 ? global::DotnetCqrs.Edges.Edges.JoinTarget(RowKeyFields.Select(f => Part(ev, data, f)))
                : RowKeyField is null ? ev.AggregateId : Part(ev, data, RowKeyField);
            if (Removes.Contains(ev.Type))
            {
                rows.Remove(key);
                continue;
            }
            if (!rows.TryGetValue(key, out var row)) rows[key] = row = [];
            foreach (var name in Fields)
                if (data.TryGetValue(name, out var value)) row[name] = value;
            foreach (var (name, json) in Sets.GetValueOrDefault(ev.Type) ?? new Dictionary<string, string>())
                row[name] = JsonSerializer.Deserialize<JsonElement>(json);
            row[Key] = JsonSerializer.SerializeToElement(key);
        }
        return rows;
    }

    private static string Part(Event ev, Dictionary<string, JsonElement> data, string field) =>
        Text(Value(data, field)) is { Length: > 0 } part
            ? part
            : throw new InvalidOperationException($"event {ev.Type} at {ev.Position} carries no {field} to key its row");

    private static Dictionary<string, JsonElement> FieldsOf(Event ev) =>
        string.IsNullOrWhiteSpace(ev.Data) ? [] : JsonSerializer.Deserialize<Dictionary<string, JsonElement>>(ev.Data) ?? [];

    private static JsonElement? Value(Dictionary<string, JsonElement> fields, string name) =>
        fields.TryGetValue(name, out var value) && value.ValueKind != JsonValueKind.Null ? value : null;

    private static string Text(JsonElement? value) => value switch
    {
        null => "",
        { ValueKind: JsonValueKind.String } s => s.GetString()!,
        { } other => other.GetRawText(),
    };

    // Scalars by value: 1 and 1.0 are the same; a missing value matches nothing.
    private static bool Same(JsonElement? a, JsonElement? b) => (a, b) switch
    {
        ({ ValueKind: JsonValueKind.Number } x, { ValueKind: JsonValueKind.Number } y) => x.GetDouble() == y.GetDouble(),
        ({ ValueKind: JsonValueKind.String } x, { ValueKind: JsonValueKind.String } y) => x.GetString() == y.GetString(),
        ({ ValueKind: JsonValueKind.True }, { ValueKind: JsonValueKind.True }) => true,
        ({ ValueKind: JsonValueKind.False }, { ValueKind: JsonValueKind.False }) => true,
        _ => false,
    };
}
