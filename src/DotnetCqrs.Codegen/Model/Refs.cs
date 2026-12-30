using System.Text.Json;

namespace DotnetCqrs.Codegen.Model;

/// <summary>References one event, with optional payload data — used in a scenario's
/// <c>given</c>/<c>then</c> and a slice's implicit event linkage. <c>Stream</c> (schema 6.6.0) is the stream a command
/// scenario's given event was recorded on, null for the command's own.</summary>
/// <remarks><c>Unset</c> (schema 6.10.0), in a <c>then</c> only, says how a field has no value: <c>cleared</c>, the event names it
/// as null, or <c>leftOut</c>, it does not mention it. A null in <c>Data</c> means either.</remarks>
public sealed record EventRef(string EventId, JsonElement? Data, string? Stream = null, IReadOnlyDictionary<string, string>? Unset = null);

/// <summary>References one command, with optional payload data — used in a
/// <c>stateChange</c>/<c>error</c> scenario's <c>when</c>. <c>Actor</c>/<c>At</c> (schema
/// 3.10.0) say who sends it and when, for verifying against a host's own deciders, which
/// stamp both onto events; generated stand-ins ignore them. <c>Role</c> (schema 4.1.0) is the role the
/// actor holds, which verify runs the command's authorization with; absent, the actor holds the command's
/// required roles and none of its bypass roles.</summary>
public sealed record CommandRef(string CommandId, JsonElement? Data, string? Actor = null, string? At = null, string? Role = null,
    // Schema 6.10.0, for a command an automation sends: as an EventRef's.
    IReadOnlyDictionary<string, string>? Unset = null);

/// <summary>References one read model query — used in a <c>stateView</c> scenario's
/// <c>when</c>. <c>AsOf</c> (schema 2.6.0) pins what "today" means for a
/// <c>filters</c>-declared <c>dateRangePreset</c> param (<c>last7Days</c>/
/// <c>lastCalendarMonth</c>) — consumed only by the scenario-verify harness's
/// <c>SelectRowsAsync</c> (<c>Verification/HarnessProgram.txt</c>), via
/// <c>Generation.DateRangeResolver</c>. Absent, resolution falls back to the live
/// clock, unchanged from before 2.6.0.</summary>
///
/// <para><c>Caller</c> (schema 3.8.0) is who the scenario reads as: the subject id the runtime
/// would resolve for them and the role it would check against <c>requiredRole</c>. Absent, the
/// scenario reads as a caller holding <c>requiredRole</c>, which is what every scenario meant
/// before 3.8.0.</para>
public sealed record ReadModelQuery(string ReadModelId, JsonElement? QueryParams, string? AsOf, ScenarioCaller? Caller = null);

/// <summary>A stateView scenario's caller (schema 3.8.0 <c>when.caller</c>).</summary>
public sealed record ScenarioCaller(string SubjectId, string? Role);
