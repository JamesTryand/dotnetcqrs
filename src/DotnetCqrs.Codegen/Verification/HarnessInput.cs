namespace DotnetCqrs.Codegen.Verification;

/// <summary>
/// What <see cref="ScenarioVerifier"/> hands to the compiled harness: every scenario
/// already resolved to generated names/types, so the harness itself is a fixed,
/// reusable program (see <c>HarnessProgram.txt</c>) rather than something generated per
/// document. Only used for JSON serialization to the harness's input file — the
/// harness has its own matching record definitions, deliberately not shared code,
/// since it compiles as a separate scratch program.
/// </summary>
public sealed record HarnessInput(
    IReadOnlyList<CommandScenarioInput> CommandScenarios,
    IReadOnlyList<ViewScenarioInput> ViewScenarios,
    IReadOnlyList<AutomationScenarioInput>? AutomationScenarios = null);

/// <summary>An automation scenario (schema 6.5.0): the reactor, the events up to the one it reacts to, and every command
/// it should send, in any order.</summary>
public sealed record AutomationScenarioInput(
    string SliceId,
    string ScenarioId,
    string Name,
    string ReactorTypeName, // e.g. "Generated.Club.EndOnCloseReactor"
    IReadOnlyList<StreamEventInput> Given,
    IReadOnlyList<SentCommandInput> Expected);

public sealed record StreamEventInput(string Aggregate, string StreamId, string Type, string Data);

/// <summary>A command an automation should send: <c>StreamId</c> is empty when the scenario names none, and <c>Data</c>
/// (raw JSON) null when it gives none; neither is then compared.</summary>
public sealed record SentCommandInput(string Aggregate, string Command, string StreamId, string? Data);

/// <summary>A command scenario's given event. Of the rest (schema 6.6.0), all null when no stream continues another:
/// <c>Stream</c> is the stream it is on, <c>Continues</c> the one that stream continues, for the event that opens it, and
/// <c>PiiFields</c> what to encrypt before recording it, as in <see cref="ViewGivenEventInput"/>.</summary>
public sealed record GivenEventInput(
    string Type, string Data, string? Stream = null, string? Continues = null, IReadOnlyDictionary<string, string>? PiiFields = null);

/// <summary>A stateView scenario's given event, with a per-event row key already
/// resolved for the main projection and each active scope's via-projection — see
/// <see cref="ScenarioVerifier"/>'s row-key resolution doc comment. Distinct rows in the
/// same table (e.g. two different orders) need distinct keys; events about the
/// same entity (or carrying no identifying data at all) need the SAME key so they fold
/// onto one row, matching how a real event stream would replay.</summary>
public sealed record ViewGivenEventInput(
    string Type,
    string Data,
    string MainKey,
    IReadOnlyDictionary<string, string> ViaKeys, // via-projection type name -> row key
    IReadOnlyDictionary<string, string> PiiFields); // pii field -> its piiSubject field; the harness encrypts these before applying, as the real write path would

/// <summary>A stateChange or error scenario, ready for the harness to run without
/// consulting the document again.</summary>
public sealed record CommandScenarioInput(
    string SliceId,
    string ScenarioId,
    string Name,
    string Kind, // "stateChange" | "error"
    string DeciderTypeName, // e.g. "Generated.Order.OrderDecider"
    string Aggregate,
    string StreamId,
    IReadOnlyList<GivenEventInput> Given, // this aggregate's own events only -- see ScenarioVerifier's SplitGiven
    string CommandName,
    string CommandPayload,
    IReadOnlyList<string> ExpectedEventTypes, // empty/unused for "error" kind
    string? ExpectedErrorMessage = null, // "error" kind only: the refusal must say exactly this
    IReadOnlyList<string?>? ExpectedEventData = null, // "stateChange" only: each then.events[i].data (raw JSON, null when absent), checked against a host's deciders
    string? Actor = null, // when.actor / when.at (schema 3.10.0): who sends the command, and when,
    string? At = null, // for a host's deciders, which stamp both
    IReadOnlyList<IReadOnlyList<HandOutcomeEvent>>? HandOutcomes = null, // schema 3.12.0: the command's alternatives (event types), when one has a hand-written condition or (3.13.0) repeated events; generated stand-ins only
    IReadOnlyList<AuthorizationReadModelInput>? AuthorizationReadModels = null, // the read models the command's authorization reads (ownership via, scope), built from every given event
    string? Role = null, // when.role (schema 4.1.0): the role the actor holds; null holds the required roles and no bypass role
    bool RoleDeclarations = false); // the command declares requiredRole or fieldGatedRole, so a Role has something to check

/// <summary>A read model a command's authorization reads, for the harness to build from a command scenario's
/// given events before it runs the generated authorization. Each event carries its row key for this projection
/// in <c>MainKey</c>. <c>ReadModelId</c> lets a host's verify use its own projection for the read model
/// (<c>HostDeciders.Projections</c>).</summary>
public sealed record AuthorizationReadModelInput(
    string ProjectionTypeName,
    string Aggregate,
    IReadOnlyList<ViewGivenEventInput> Given,
    string? ReadModelId = null);

/// <summary>One event of an alternative, for the harness: <c>Repeated</c> (schema 3.13.0) when it
/// may occur any number of times, zero included, in its place.</summary>
public sealed record HandOutcomeEvent(string Type, bool Repeated);

/// <summary>A stateView scenario, ready for the harness to run without consulting the
/// document again.</summary>
public sealed record ViewScenarioInput(
    string SliceId,
    string ScenarioId,
    string Name,
    string ProjectionTypeName, // e.g. "Generated.Order.OrderSummaryProjection"
    string Aggregate,
    string TableName,
    IReadOnlyList<ViewGivenEventInput> Given,
    string? QueryParams,
    string? AsOf, // schema 2.6.0 -- when present, pins "today" for a dateRange preset in QueryParams instead of the live clock
    string ExpectedResult,
    IReadOnlyList<ViewScopeInput> Scopes, // only entries whose param is present in QueryParams
    IReadOnlyList<ViewFilterInput> Filters, // every readModel.filters entry -- the harness only acts on one whose param is actually present in QueryParams
    IReadOnlyList<string> PiiColumns, // snake_case columns holding the envelope; revealed through PiiColumnRevealer like a real query route
    string? SearchIndexTypeName = null, // the generated {Collection}SearchIndex, when the read model has pii contains filters
    string? HashedIndexTypeName = null, // the generated {Collection}HashedIndex, when it has pii exact/prefix filters
    ViewAccessInput? Access = null, // schema 3.8.0: the read model's access rules, when it declares any
    ViewCallerInput? Caller = null); // schema 3.8.0 when.caller; null reads as a caller holding requiredRole

/// <summary>A read model's access declarations (schema 3.2.0/3.8.0), as columns: the harness
/// builds the same <c>ReadAccess.Policy</c> the generated route bakes in. <c>GrantParams</c>
/// names which entries of <see cref="ViewScenarioInput.Scopes"/> grant access.</summary>
public sealed record ViewAccessInput(IReadOnlyList<string>? RequiredRole, string? SubjectColumn, string? SelfParam, IReadOnlyList<string> GrantParams);

/// <summary>A stateView scenario's caller (schema 3.8.0).</summary>
public sealed record ViewCallerInput(string SubjectId, string? Role);

/// <summary>One active <c>readModel.scopes</c> entry for this scenario's query --
/// resolved to the VIA read model's own generated projection, so the harness can seed
/// its table from the same `given` events before running the scoped query. A stateView
/// scenario's `given` is already NOT split by aggregate (see <c>BuildViewScenario</c>),
/// so it's real fixture history for the via projection too, whichever stream it
/// actually belongs to.</summary>
public sealed record ViewScopeInput(
    string Param,
    string ViaProjectionTypeName,
    string ViaTableName,
    string MatchParamToColumn,
    string SelectColumn,
    string FilterLocalColumn);

/// <summary>One <c>readModel.filters</c> entry (schema 2.4.0), resolved to this read
/// model's own physical column name — see <c>Domain.ReadModelFilter</c>. Passed
/// whole rather than pre-filtered by whether its param appears in <c>QueryParams</c>
/// (unlike <see cref="ViewScopeInput"/>, which needs another read model to have been
/// generated at all): a filter references no other element, so there's no failure mode
/// to check ahead of time, and the harness's own <c>SelectRowsAsync</c> only consults an
/// entry whose param it actually sees.</summary>
///
/// <para>For a schema 3.1.0 <c>match</c> filter, <c>MatchClause</c> is the exact WHERE
/// clause the generated route uses (from <c>GenerationSupport.MatchClause</c>), with
/// <c>{0}</c> where the parameter goes, so the two can't drift. <c>Hashed</c> marks a pii
/// <c>exact</c>/<c>prefix</c> filter, whose parameter is the HMAC of the normalized term
/// rather than a pattern.</para>
public sealed record ViewFilterInput(string Param, string Field, string Kind,
    string? Mode = null, string? Normalize = null, int? MinPrefixLength = null, string? MatchClause = null, bool Hashed = false);
