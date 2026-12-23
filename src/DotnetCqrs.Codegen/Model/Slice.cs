using System.Text.Json;
using System.Text.Json.Serialization;

namespace DotnetCqrs.Codegen.Model;

/// <summary>
/// One slice, shaped by <c>pattern</c> per the schema's three conditional shapes
/// (<c>stateChange</c>/<c>stateView</c>/<c>automation</c>) — a discriminated union via
/// <see cref="SliceConverter"/> (see its doc comment for why not the native
/// <c>[JsonPolymorphic]</c> attribute).
/// </summary>
[JsonConverter(typeof(SliceConverter))]
public abstract record Slice(
    string Id,
    string Name,
    string SwimlaneId,
    string? ChapterId,
    string? BusinessCapability,
    string Status,
    IReadOnlyList<Scenario> Scenarios);

public sealed record StateChangeSlice(
    string Id, string Name, string SwimlaneId, string? ChapterId, string? BusinessCapability,
    string Status, IReadOnlyList<Scenario> Scenarios,
    string? ScreenId, string CommandId, IReadOnlyList<string> EventIds,
    IReadOnlyList<OutcomeDef>? Outcomes = null,
    // schema 3.4.0: started by an outside input instead of a screen
    string? IngressId = null)
    : Slice(Id, Name, SwimlaneId, ChapterId, BusinessCapability, Status, Scenarios);

public sealed record StateViewSlice(
    string Id, string Name, string SwimlaneId, string? ChapterId, string? BusinessCapability,
    string Status, IReadOnlyList<Scenario> Scenarios,
    string ScreenId, string ReadModelId)
    : Slice(Id, Name, SwimlaneId, ChapterId, BusinessCapability, Status, Scenarios);

public sealed record AutomationSlice(
    string Id, string Name, string SwimlaneId, string? ChapterId, string? BusinessCapability,
    string Status, IReadOnlyList<Scenario> Scenarios,
    string AutomationId, IReadOnlyList<string> TriggerEventIds, string? ReadModelId,
    string CommandId, IReadOnlyList<string> ResultEventIds,
    IReadOnlyList<OutcomeDef>? Outcomes = null,
    // schema 5.0.0, required with triggerEventIds: the trigger events' field whose value is the id of the
    // stream the command acts on; the command declares the same field as its idAttribute
    string? TargetIdField = null,
    // a delay or a call out: fired by its source (surface tooling), so no reaction is generated
    AutomationDelayDef? Delay = null,
    AutomationEffectDef? Effect = null,
    // schema 6.5.0: one command for every matching row of a read model
    ForEachDef? ForEach = null)
    : Slice(Id, Name, SwimlaneId, ChapterId, BusinessCapability, Status, Scenarios);

/// <summary>Schema 6.5.0 <c>forEach</c>: the automation sends its command once for every row of the read model whose
/// fields equal the trigger's (<c>Match</c>: row field to event field), as the rows stood just before it.</summary>
public sealed record ForEachDef(string ReadModelId, IReadOnlyDictionary<string, string> Match);

public sealed class SliceConverter() : DiscriminatedUnionConverter<Slice>("pattern", new Dictionary<string, Type>
{
    ["stateChange"] = typeof(StateChangeSlice),
    ["stateView"] = typeof(StateViewSlice),
    ["automation"] = typeof(AutomationSlice),
});

/// <summary>One alternative of a slice's <c>outcomes</c>: the events emitted together, and
/// (schema 3.12.0) when it applies and the values it fixes on them. 3.3.0's form, a bare list
/// of ids, reads as an alternative with no <c>When</c>. <c>When</c> is kept as raw JSON (the
/// string <c>"hand"</c>, or a list of <c>{ "all": [...] }</c> groups) for the mapper to
/// resolve; <c>Set</c> is event id, then field name, then value. <c>Repeated</c> (schema
/// 3.13.0): those of its events that occur zero or more times, one per item.</summary>
[JsonConverter(typeof(OutcomeDefConverter))]
public sealed record OutcomeDef(
    IReadOnlyList<string> EventIds,
    string? Description = null,
    JsonElement? When = null,
    IReadOnlyDictionary<string, IReadOnlyDictionary<string, JsonElement>>? Set = null,
    IReadOnlyList<string>? Repeated = null);

/// <summary>One <c>{ "all": [...] }</c> group of a declared <c>when</c>: it holds when every
/// condition does. The conditions are <c>refuseWhen</c>'s.</summary>
public sealed record OutcomeConditionDef(IReadOnlyList<RefusalConditionDef> All);

/// <summary>Reads an alternative in either form: a list of event ids (3.3.0) or an object
/// (3.12.0).</summary>
public sealed class OutcomeDefConverter : JsonConverter<OutcomeDef>
{
    private sealed record ObjectForm(
        IReadOnlyList<string> EventIds, string? Description, JsonElement? When,
        IReadOnlyDictionary<string, IReadOnlyDictionary<string, JsonElement>>? Set,
        IReadOnlyList<string>? Repeated);

    public override OutcomeDef? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType == JsonTokenType.StartArray)
            return new OutcomeDef(JsonSerializer.Deserialize<List<string>>(ref reader, options)!);
        var form = JsonSerializer.Deserialize<ObjectForm>(ref reader, options)!;
        return new OutcomeDef(form.EventIds, form.Description, form.When, form.Set, form.Repeated);
    }

    public override void Write(Utf8JsonWriter writer, OutcomeDef value, JsonSerializerOptions options) =>
        JsonSerializer.Serialize(writer, new ObjectForm(value.EventIds, value.Description, value.When, value.Set, value.Repeated), options);
}
