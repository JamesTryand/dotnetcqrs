using System.Text.Json;
using System.Text.Json.Serialization;

namespace DotnetCqrs.Codegen.Model;

/// <summary>The schema's "5 elements" (Event/Command/ReadModel/Screen/Automation) plus
/// the optional notation layer (swimlane, chapter, actor lane) — all simple, flat
/// records, unlike <see cref="Slice"/>/<see cref="Scenario"/> which are conditionally
/// shaped and need polymorphic deserialization.</summary>
public sealed record Swimlane(string Id, string Name, string Kind, string? Description);

public sealed record EventDef(string Name, string SwimlaneId, string? Description, string? Aggregate, bool? EndsStream, IReadOnlyList<Field>? Fields,
    PublicEventMarkerDef? Public = null, string? Continues = null, string? CarriesTo = null);

/// <summary><c>RequiredRole</c>/<c>FieldGatedRole</c>/<c>RequiredOwnership</c>/<c>Scope</c>
/// are schema 2.5.0's command-authorization declarations -- see
/// <see cref="CommandFieldGatedRoleDef"/>/<see cref="CommandOwnershipDef"/>/
/// <see cref="CommandScopeDef"/> for each shape.</summary>
public sealed record CommandDef(
    string Name, string? Description, string? Reason, string? Aggregate, IReadOnlyList<Field>? Fields,
    [property: JsonConverter(typeof(RoleOrRolesConverter))] IReadOnlyList<string>? RequiredRole,
    CommandFieldGatedRoleDef? FieldGatedRole,
    CommandOwnershipDef? RequiredOwnership,
    CommandScopeDef? Scope,
    IReadOnlyList<CommandRefusalDef>? RefuseWhen = null,
    PublicMarkerDef? Public = null);

/// <summary>Schema 4.2.0 <c>public</c>: part of the system's public contract, at a version. Read since 6.1.0, when a
/// public command's slice may name neither a screen nor an ingress (another system sends it).</summary>
public sealed record PublicMarkerDef(int Version);

/// <summary>An event's <c>public</c> marker: its contract version and, since schema 6.2.0, the fields it publishes.
/// With <see cref="Fields"/>, those fields of the event leave the system over an internal edge and nothing else of it,
/// and an edge may read only those: the system's own document says what leaves it. Without, what leaves is what the
/// edges from it map (6.1.0). A command's marker takes no list (the schema refuses one).</summary>
public sealed record PublicEventMarkerDef(int Version, IReadOnlyList<string>? Fields = null);

/// <summary>Schema 3.10.0 <c>command.refuseWhen</c>: one rule. It refuses the command, with
/// <c>Message</c>, when every condition in <c>All</c> holds.</summary>
public sealed record CommandRefusalDef(string Message, IReadOnlyList<RefusalConditionDef> All);

/// <summary>One condition of a <see cref="CommandRefusalDef"/>: exactly one of
/// <c>State</c>/<c>Command</c> names the field, and exactly one operator applies. The
/// operand of <c>equals</c>/<c>notEquals</c> is a literal or a <c>{state|command: field}</c>
/// object, kept as raw JSON for the mapper to resolve.</summary>
public sealed record RefusalConditionDef(
    string? State,
    string? Command,
    string? Is,
    [property: JsonPropertyName("equals")] JsonElement? EqualTo,
    [property: JsonPropertyName("notEquals")] JsonElement? NotEqualTo,
    JsonElement? Contains,
    // Schema 3.11.0: numeric comparisons, each against a number or a {state|command: field}.
    JsonElement? LessThan = null,
    JsonElement? AtMost = null,
    JsonElement? GreaterThan = null,
    JsonElement? AtLeast = null);

/// <summary><c>RequiredRole</c> is schema 2.7.0's <c>readModel.requiredRole</c> -- the
/// read-side mirror of <see cref="CommandDef.RequiredRole"/>, same shape (a role id, or
/// a non-empty array, satisfied by membership) and same converter.</summary>
public sealed record ReadModelDef(
    string Name, string? Description, string? Question, IReadOnlyList<string>? BuiltFromEventIds,
    IReadOnlyList<Field>? Fields, IReadOnlyList<ReadModelScopeDef>? Scopes, IReadOnlyList<ReadModelFilterDef>? Filters,
    [property: JsonConverter(typeof(RoleOrRolesConverter))] IReadOnlyList<string>? RequiredRole,
    ReadModelSelfAccessDef? SelfAccess = null,
    IReadOnlyList<string>? RemovedByEventIds = null,
    // Schema 6.7.0: one field, or several that name the row together.
    [property: JsonConverter(typeof(FieldOrFieldsConverter))] IReadOnlyList<string>? RowKeyField = null,
    // Schema 6.10.0: why RowKeyField leaves out the id of the stream an event is on, so that two streams may write one row.
    string? RowsSharedBecause = null,
    ReadModelRowsPerListItemDef? RowsPerListItem = null,
    string? Projection = null,
    bool? Public = null);

/// <summary><c>readModel.rowsPerListItem</c> (schema 3.16.0): one row per group of a stream's list
/// items. <c>ListField</c> is a list the read model's events carry (each carrying event replaces the
/// stream's list); <c>GroupBy</c> is the item subfield naming an item's group.</summary>
public sealed record ReadModelRowsPerListItemDef(string ListField, string GroupBy);

/// <summary><c>readModel.selfAccess</c> (schema 3.2.0; <c>Param</c> 3.8.0): a caller without
/// <c>requiredRole</c> sees only the rows whose <c>SubjectField</c> is their own subject id, and
/// a request carrying <c>Param</c> narrows any caller to those rows. <c>Via</c> (a subject id
/// that is not the login id) is not implemented here; the mapper refuses a document that
/// declares it rather than silently reading the caller's id instead.</summary>
public sealed record ReadModelSelfAccessDef(string SubjectField, JsonElement? Via, string? Param);

/// <summary>One <c>readModel.scopes</c> entry: a query param that resolves through
/// another read model rather than naming one of this model's own columns — the
/// semi-join case (e.g. <c>memberId</c> → <c>team-members.memberId</c> →
/// <c>team-members.teamId</c> → this model's own <c>teamId</c>).</summary>
///
/// <para><c>GrantsAccess</c> (schema 3.8.0): the param is bound to the caller's own subject id,
/// and a caller without <c>requiredRole</c> may see the rows this scope admits for them.</para>
public sealed record ReadModelScopeDef(string Param, ReadModelScopeVia Via, bool? GrantsAccess = null);

public sealed record ReadModelScopeVia(string ReadModelId, string MatchParamTo, string SelectField, string FilterLocalField);

/// <summary>One <c>readModel.filters</c> entry (schema 2.4.0): a query param naming a
/// single-field WHERE-range filter with named presets (e.g. <c>dateRange</c> over
/// <c>taskDate</c>, presets <c>last7Days</c>/<c>lastCalendarMonth</c>/<c>custom</c>).
/// <c>Presets</c> is nullable/optional here even though the schema's own
/// <c>allOf</c>/<c>if</c>/<c>then</c> requires it whenever <c>kind</c> is
/// <c>"dateRange"</c> (the only kind that exists) — real documents can never reach
/// <see cref="Mapping.DocumentMapper"/> with it missing, since JSON Schema validation
/// already rejects that shape before mapping runs, but a <see cref="Document"/> built
/// directly in C# (as a defensive unit test does) can, so the mapper still guards it.</summary>
///
/// <para>Schema 3.1.0 adds <c>kind: "match"</c>: <c>Mode</c> (<c>exact</c>/<c>prefix</c>/
/// <c>contains</c>, required for match), <c>Normalize</c> (optional, default
/// <c>caseFold</c>) and <c>MinPrefixLength</c> (prefix only). They are null for a
/// dateRange filter, just as <c>Presets</c> is null for a match.</para>
public sealed record ReadModelFilterDef(string Param, string Field, string Kind, IReadOnlyList<string>? Presets,
    string? Mode = null, string? Normalize = null, int? MinPrefixLength = null);

public sealed record ScreenDef(string Name, string? Description, string? ActorLaneId);

public sealed record AutomationDef(string Name, string? Description);

/// <summary>A message entering from outside as a command (schema 3.4.0; from 6.0.0 only its name, description and
/// swimlane: how it is carried and checked is its source's, configured by surface tooling).</summary>
public sealed record IngressDef(string Name, string? Description, string? SwimlaneId);

/// <summary>A message leaving after an event with nothing coming back (schema 6.0.0). <c>Fields</c> names what leaves,
/// from its trigger events. Nothing is generated from it.</summary>
public sealed record OutputDef(string Name, string? Description, string SwimlaneId, IReadOnlyList<string> TriggerEventIds,
    IReadOnlyList<string>? Fields);

/// <summary>An automation's delay (schema 3.5.0; its length only from 6.0.0): the business's rule. Firing it is a
/// source's. <c>After</c> is a duration or a named setting with a default, kept raw.</summary>
public sealed record AutomationDelayDef(System.Text.Json.JsonElement? After, string? At, string? Key);

/// <summary>An automation's call out (schema 3.6.0): its answer comes back as the slice's command, its give-up as
/// <c>GaveUp</c>'s.</summary>
public sealed record AutomationEffectDef(string SwimlaneId, string? Description, EffectGaveUpDef GaveUp);

public sealed record EffectGaveUpDef(string CommandId, IReadOnlyList<string> ResultEventIds, IReadOnlyList<OutcomeDef>? Outcomes = null);

public sealed record Chapter(string Name, string? Description);

public sealed record ActorLane(string Name, string? Description);

/// <summary>A field name, or an array of them (<c>readModel.rowKeyField</c> since schema 6.7.0).</summary>
public sealed class FieldOrFieldsConverter : JsonConverter<IReadOnlyList<string>>
{
    public override IReadOnlyList<string>? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
        reader.TokenType == JsonTokenType.String ? [reader.GetString()!] : JsonSerializer.Deserialize<List<string>>(ref reader, options);

    public override void Write(Utf8JsonWriter writer, IReadOnlyList<string> value, JsonSerializerOptions options)
    {
        if (value.Count == 1) writer.WriteStringValue(value[0]);
        else JsonSerializer.Serialize(writer, value.ToList(), options);
    }
}
