namespace DotnetCqrs.Codegen.Domain;

/// <summary>
/// The intermediate model a document maps onto: what a slice IS, independent of the
/// document format that described it and of the code generated from
/// it. Ports pocketcqrs's <c>scaffold.Domain</c> (its own doc comment: "generating from
/// the model, not from the input format, is what keeps [multiple front-ends] from
/// growing separate opinions").
///
/// THE MODEL RECORDS WHAT CAN RESULT, NOT HOW THE RESULT IS CHOSEN: a command may list
/// several events; nothing here says which one applies when, because that's business
/// logic and belongs in the generated <c>Decide</c> body, which the author edits.
///
/// Mutable, unlike <c>Model</c>'s records: <see cref="Mapping.DocumentMapper"/> builds
/// these up incrementally while walking a document's slices, appending to one
/// aggregate's lists across multiple, non-adjacent slices.
/// </summary>
public sealed class Domain
{
    public required string Aggregate { get; init; }
    public List<Command> Commands { get; } = [];
    public List<ReadModel> ReadModels { get; } = [];
    public List<Reactor> Reactors { get; } = [];

    /// <summary>Every event the commands may produce, flattened across commands in
    /// declaration order and de-duplicated.</summary>
    public IReadOnlyList<string> Events()
    {
        var seen = new HashSet<string>();
        var result = new List<string>();
        foreach (var command in Commands)
            foreach (var @event in command.Events)
                if (seen.Add(@event.Name))
                    result.Add(@event.Name);
        return result;
    }
}

/// <summary>One intent and the events it may record.</summary>
public sealed class Command
{
    public required string Name { get; init; }

    /// <summary>Events this command MAY append. More than one covers both shapes a
    /// document can describe (conjunction: all of them together; disjunction: one of
    /// them by state) — indistinguishable in the model on purpose, since choosing
    /// between them is the business logic the generated code's author writes.</summary>
    public List<Event> Events { get; } = [];

    public List<Field> Fields { get; } = [];

    /// <summary>The field (sanitized) holding the id the command is sent to: the first marked idAttribute; null for
    /// none.</summary>
    public string? IdField { get; init; }

    /// <summary>The fields (sanitized) the document neither calls optional nor shows accepted without: a request from
    /// outside must carry each.</summary>
    public IReadOnlyList<string> Needs { get; init; } = [];

    /// <summary>May only succeed on a fresh stream — the "create" of the aggregate;
    /// generated code refuses a repeat.</summary>
    public bool Once { get; init; }

    /// <summary>A <see cref="Once"/> command that may begin its stream again after an
    /// <c>endsStream</c> event: a scenario of its slice creates again after the end (a
    /// re-assign after an unassign). Without that evidence, an ended stream stays ended
    /// and the create refuses it (a deleted entry is never logged again).</summary>
    public bool CanBeginAgain { get; init; }

    /// <summary>Needs the aggregate to already exist.</summary>
    public bool RequiresExisting { get; init; }

    /// <summary>Schema 3.10.0 <c>refuseWhen</c>, in declared order: after the existence
    /// checks, the first rule whose conditions all hold refuses the command with its
    /// message. Rules read only this aggregate's state and the command.</summary>
    public List<Refusal> Refusals { get; } = [];

    /// <summary>Schema 3.3.0/3.12.0 <c>outcomes</c>, in declared order: after the refusals, the
    /// first whose condition holds is the result, and the last has none (the default). Empty
    /// when the slice declares none, and the command emits its first event as before.</summary>
    public List<Outcome> Outcomes { get; } = [];

    /// <summary>The actor's own role must be one of these (schema 2.5.0
    /// <c>command.requiredRole</c>). Null when undeclared -- today's default, no role
    /// requirement at all.</summary>
    public IReadOnlyList<string>? RequiredRole { get; init; }

    /// <summary><see cref="FieldGatedRolePolicy.RequiredRole"/> applies only when the
    /// command payload's own <see cref="FieldGatedRolePolicy.Field"/> equals
    /// <see cref="FieldGatedRolePolicy.Value"/> (schema 2.5.0 <c>command.fieldGatedRole</c>).</summary>
    public FieldGatedRolePolicy? FieldGatedRole { get; init; }

    /// <summary>The actor must own the command's own target (schema 2.5.0
    /// <c>command.requiredOwnership</c>).</summary>
    public OwnershipPolicy? RequiredOwnership { get; init; }

    /// <summary>Schema 3.15.0 <c>requiredOwnership.stateField</c>: the aggregate decides who owns it, from
    /// its own state. Generated into <c>Decide</c> after the existence checks; nothing is checked before
    /// the command (<see cref="RequiredOwnership"/> stays null).</summary>
    public StateOwnership? OwnedBy { get; init; }

    /// <summary>Role bypasses outright, else the actor must be a member of a resolved
    /// set (schema 2.5.0 <c>command.scope</c>).</summary>
    public ScopePolicy? Scope { get; init; }
}

/// <summary>Domain-level counterpart of <see cref="Model.CommandFieldGatedRoleDef"/>:
/// <see cref="Value"/> is resolved to a typed <see cref="FieldGatedRoleValue"/> once,
/// here, so <see cref="Generation"/> never re-consults the document's raw JSON.</summary>
public sealed record FieldGatedRolePolicy(string Field, FieldGatedRoleValue Value, IReadOnlyList<string> RequiredRole);

/// <summary>One JSON scalar a <see cref="FieldGatedRolePolicy"/> compares a command
/// payload field against -- the schema allows a string, boolean, or number
/// (<c>commandFieldGatedRole.value</c>), never an object/array/null.</summary>
public abstract record FieldGatedRoleValue;

public sealed record StringFieldValue(string Value) : FieldGatedRoleValue;

public sealed record BoolFieldValue(bool Value) : FieldGatedRoleValue;

public sealed record NumberFieldValue(double Value) : FieldGatedRoleValue;

/// <summary>Domain-level counterpart of <see cref="Model.CommandOwnershipDef"/>:
/// <see cref="ViaCollection"/> is already the target physical collection/table name
/// (resolved once, here, from the document's own <c>via.readModelId</c> -- generation
/// never re-consults the document), same posture as <see cref="ReadModelScope"/>.</summary>
public sealed record OwnershipPolicy(IReadOnlyList<string> BypassRoles, string ViaCollection, string KeyField, string OwnerField);

/// <summary>Domain-level counterpart of <see cref="Model.ErasureAuthorizationDef"/>: who may request a subject's
/// erasure. <see cref="Via"/>, when set, maps a caller to the subject ids they own (its <c>ViaCollection</c>
/// resolved, as for <see cref="OwnershipPolicy"/>; its bypass roles unused).</summary>
public sealed record ErasureRequestPolicy(bool Self, IReadOnlyList<string> Roles, OwnershipPolicy? Via);

/// <summary>Schema 3.15.0: the state field (sanitized, as state fields are) that names the owner, and the
/// refusal's message when the actor isn't them.</summary>
public sealed record StateOwnership(string StateField, string Message);

/// <summary>Domain-level counterpart of <see cref="Model.CommandScopeDef"/>: both
/// <c>*Collection</c> names are already resolved physical collection/table names, same
/// posture as <see cref="OwnershipPolicy"/>/<see cref="ReadModelScope"/>. <c>Message</c> (schema 4.0.0) is the
/// refusal's own message, null when the document names none.</summary>
public sealed record ScopePolicy(
    IReadOnlyList<string> BypassRoles,
    string ResolveViaCollection, string ResolveKeyField, string ResolveSelectField,
    string MemberOfViaCollection, string MemberOfMatchField, string MemberOfActorField,
    string? Message = null);

/// <summary>One declared refusal of a command: it refuses with <c>Message</c> when every
/// condition in <c>All</c> holds.</summary>
public sealed record Refusal(string Message, IReadOnlyList<RefusalCondition> All);

/// <summary>Schema 6.4.0: a <c>set</c> value that copies <c>Field</c> (sanitized) of the aggregate's
/// state as folded before the command, or of the command, onto the outcome's event. A state field
/// with no value is left out of the event (schema 6.9.0). <c>Add</c> counts (schema 6.8.0): so many more than the state's
/// number, or, below zero, so many fewer; a state field no event has set counts as 0 there. Of the
/// state only; no expressions.</summary>
public sealed record SetCopy(RefusalSide Side, string Field, long Add = 0);

/// <summary>One alternative of a command's outcomes: the events it emits together, in order.
/// <c>When</c> holds when any of its groups does, and a group when all its conditions do (they
/// are refusal conditions, read the same way); null for the last alternative. <c>ByHand</c>: the
/// condition is hand-written (<c>when: "hand"</c>), so the generator emits a hook for it.
/// <c>Set</c> is event type name, then field name, then a literal (<c>string</c>, <c>double</c>
/// or <c>bool</c>) the alternative fixes on that event, or (schema 6.4.0) a <see cref="SetCopy"/>.
/// <c>Repeated</c> (schema 3.13.0): the
/// event type names that occur zero or more times, one per item, which a hook returns.</summary>
public sealed record Outcome(
    IReadOnlyList<string> EventNames,
    IReadOnlyList<IReadOnlyList<RefusalCondition>>? When,
    bool ByHand,
    IReadOnlyDictionary<string, IReadOnlyDictionary<string, object?>> Set)
{
    public IReadOnlyList<string> Repeated { get; init; } = [];

    /// <summary>Whether a generated stand-in can't produce this alternative's events by itself: its
    /// condition, or its repeated items, are hand-written.</summary>
    public bool NeedsHand => ByHand || Repeated.Count > 0;
}

/// <summary>Which side a refusal condition (or its operand) reads: the aggregate's state,
/// folded from its own events, or the command's payload.</summary>
public enum RefusalSide { State, Command }

/// <summary>One condition. <c>Field</c> is the sanitised field name on <c>Side</c>.
/// <c>Operator</c> is <c>set</c>, <c>notSet</c>, <c>webName</c>, <c>notWebName</c> (schema 6.5.0), <c>equals</c>, <c>notEquals</c>,
/// <c>contains</c>, or (schema 3.11.0) one of the numeric comparisons <c>lessThan</c>,
/// <c>atMost</c>, <c>greaterThan</c>, <c>atLeast</c>; all but the first four have an
/// <c>Operand</c>.</summary>
public sealed record RefusalCondition(RefusalSide Side, string Field, string Operator, RefusalOperand? Operand);

/// <summary>What a condition compares with: a literal (<c>string</c>, <c>double</c> or
/// <c>bool</c>), or another field.</summary>
public sealed record RefusalOperand(object? Literal, RefusalSide? Side = null, string? Field = null);

/// <summary>One event a command may record. Fields are never inherited implicitly from
/// the command — "carries nothing" (<see cref="NoFields"/>) and "nobody said what it
/// carries" (empty <see cref="Fields"/>, <see cref="NoFields"/> false) must not look
/// alike.</summary>
public sealed class Event
{
    public required string Name { get; init; }
    public List<Field> Fields { get; } = [];
    public bool NoFields { get; init; }

    /// <summary>When folded, resets the aggregate's synthesized <c>Exists</c> to
    /// <c>false</c> instead of <c>true</c> — the terminal event of a lifecycle. It may
    /// begin again only through a create with <see cref="Command.CanBeginAgain"/>
    /// (unassign before a re-assign); otherwise the end is final (a delete).
    /// Generator-synthesized state, not a schema concept of its own; see
    /// <c>eventmodelschema</c>'s <c>event.endsStream</c>.</summary>
    public bool EndsStream { get; init; }

    /// <summary>The field (sanitized) naming the stream this event's own continues (schema 6.6.0); null for none.</summary>
    public string? Continues { get; init; }

    /// <summary>The field (sanitized) naming the stream this event, closing its own, brings the state forward into
    /// (schema 6.6.0); null for none.</summary>
    public string? CarriesTo { get; init; }
}

/// <summary>One payload/column field. <c>Type</c> is one of a minimal, target-agnostic
/// set — <c>text</c>/<c>number</c>/<c>bool</c>/<c>date</c>/<c>json</c> — that either a
/// C# or a JS code generator maps onto its own concrete types (see
/// <see cref="FieldTypeFolding"/>). <c>Derivation</c> is only ever set on a read-model
/// field; a command/event field carries none. <c>Pii</c> is a direct passthrough of
/// <see cref="Model.Field.Pii"/> — same shape as <c>RequiredRole</c>/<c>Filters</c>, no
/// via-resolution needed. <c>Type</c> stays the field's underlying folded type even when
/// <c>Pii</c> is true; a generator wraps it (e.g. C#'s <c>Pii&lt;T&gt;</c>) rather than
/// this record encoding the wrapping itself. <c>PiiSubject</c> (schema 3.0.0
/// <c>field.piiSubject</c>) is the already-sanitised name of the sibling field whose
/// value is the data subject's id — the key a PII value is encrypted under. Always
/// present when <c>Pii</c> is true: <see cref="Mapping.DocumentMapper"/> rejects a PII
/// field without a resolvable subject rather than defaulting one.</summary>
public sealed record Field(string Name, string Type, Derivation? Derivation = null, bool Pii = false, string? PiiSubject = null);

/// <summary>How a read-model field is computed as a fold over named (already
/// generator-resolved) event type names, instead of copied from a same-named payload
/// key — the domain-level counterpart of <see cref="Model.FieldDerivation"/>, with
/// every id already resolved to the generated event type name and every row-key default
/// already applied.</summary>
public abstract record Derivation;

public sealed record ToggleDerivation(IReadOnlyList<string> OnEvents, IReadOnlyList<string> OffEvents, bool Initial) : Derivation;

public sealed record CountDerivation(IReadOnlyList<string> IncrementOnEvents, IReadOnlyList<string> DecrementOnEvents, string RowKeyField) : Derivation;

public sealed record SumDerivation(IReadOnlyList<string> AddOnEvents, IReadOnlyList<string> SubtractOnEvents, string AmountField, string RowKeyField) : Derivation;

/// <summary>Grouped-rollup fold (schema 2.3.0): the field's own value is a nested list of
/// rows, one per distinct value of <see cref="GroupByField"/> (a contributing event's own
/// payload field). Each of <see cref="Subfields"/> is an ordinary <see cref="Field"/>
/// whose own <see cref="Derivation"/> (<see cref="CountDerivation"/>/
/// <see cref="SumDerivation"/> only -- see <see cref="Mapping.DocumentMapper"/>'s own doc
/// comment for why <see cref="ToggleDerivation"/> is rejected here) is computed within
/// that group's own row, reusing exactly the row-key mechanism <see cref="CountDerivation"/>/
/// <see cref="SumDerivation"/> already have (a subfield's own <c>RowKeyField</c> still
/// names which TOP-LEVEL read-model row the contributing event targets -- unrelated to
/// <see cref="GroupByField"/>, which only picks the entry WITHIN that row's list).</summary>
public sealed record GroupByDerivation(string GroupByField, IReadOnlyList<Field> Subfields) : Derivation;

/// <summary>Schema 3.16.0 <c>byEvent</c>: a literal per event, keyed by the generated event type name.
/// Each value is a string, a double or a bool, matching the field's type (checked by the mapper).</summary>
public sealed record ByEventDerivation(IReadOnlyList<KeyValuePair<string, object>> Values) : Derivation;

/// <summary>Schema 3.16.0 <c>sumOfItems</c>: the sum of <see cref="Subfield"/> (sanitised) over a
/// <see cref="ReadModel.RowsPerListItem"/> row's items; null unless every item carries a number for it.</summary>
public sealed record SumOfItemsDerivation(string Subfield) : Derivation;

/// <summary>Schema 3.16.0 <c>readModel.rowsPerListItem</c>, resolved: the list field (a column of the
/// read model and a field its events carry) and the item subfield naming each item's group (also a
/// column of the read model, which takes the group's value). Both names sanitised.</summary>
public sealed record ReadModelRowsPerListItem(string ListField, string GroupBy);

/// <summary>A projection's target read-model table.</summary>
public sealed class ReadModel
{
    public required string Collection { get; init; }

    /// <summary>The field carrying row identity — the aggregate id, in the generated
    /// projection, so one row per stream, unless <see cref="RowKeyField"/> says otherwise.</summary>
    public required string Key { get; init; }

    /// <summary>Schema 3.14.0 <c>rowKeyField</c> (sanitised): the field of each seed and removal
    /// event that names its row, in place of the event's stream id. Several (schema 6.7.0) name it together, and
    /// <see cref="Key"/> holds their values joined. Null: a row is a stream.</summary>
    public IReadOnlyList<string>? RowKeyField { get; init; }

    /// <summary>Schema 3.16.0 <c>rowsPerListItem</c>: a row per group of each stream's list items,
    /// keyed <c>&lt;stream&gt;|&lt;group&gt;</c>, in place of a row per stream. Null: a row is a stream.</summary>
    public ReadModelRowsPerListItem? RowsPerListItem { get; init; }

    public List<Field> Fields { get; } = [];

    /// <summary>Event names that update the row.</summary>
    public List<string> On { get; } = [];

    /// <summary>Event names that delete the row they target, the row keyed by the event's own
    /// stream id (schema 3.9.0 <c>removedByEventIds</c>). Always a subset of <see cref="SeedOn"/>.</summary>
    public List<string> RemovedOn { get; } = [];

    /// <summary>The subset of <see cref="On"/> whose OWN stream is this row — i.e.
    /// <c>ev.AggregateId</c> is a valid key for it, so these (and only these) get the
    /// generic row-seed insert and the plain-column/toggle copy. A <c>count</c>/<c>sum</c>
    /// derivation's events are in <see cref="On"/> (so the projection reacts to them at
    /// all) but never here — they live on a different stream, and are keyed by their
    /// own payload's <c>rowKeyField</c> instead (see <see cref="CountDerivation"/>/
    /// <see cref="SumDerivation"/>). Equal to <see cref="On"/> whenever a read model
    /// declares no derivation, which is every read model before this feature and
    /// exactly reproduces the generated code it already got.</summary>
    public List<string> SeedOn { get; } = [];

    /// <summary>Declared semi-joins for a query param that names no column of this read
    /// model — see <see cref="ReadModelScope"/>.</summary>
    public List<ReadModelScope> Scopes { get; } = [];

    /// <summary>Declared single-field WHERE-range filters (schema 2.4.0) — see
    /// <see cref="ReadModelFilter"/>.</summary>
    public List<ReadModelFilter> Filters { get; } = [];

    /// <summary>The actor's own role must be one of these to query this read model at
    /// all (schema 2.7.0 <c>readModel.requiredRole</c>) — the read-side mirror of
    /// <see cref="Command.RequiredRole"/>, same shape and same "null means undeclared,
    /// no requirement" default. Unlike <see cref="Command.RequiredRole"/>, which a
    /// runtime policy TABLE resolves per-request (<c>CommandAuthorizationGenerator</c>'s
    /// own doc comment explains why: one shared gateway route dispatches every command),
    /// this is checked directly in the generated per-read-model route itself
    /// (<see cref="Generation.ReadModelQueryGenerator"/>) — each route already only ever
    /// needs its OWN read model's fixed role list, so there's no runtime lookup to do.</summary>
    public IReadOnlyList<string>? RequiredRole { get; init; }

    /// <summary><c>readModel.selfAccess</c> (schema 3.2.0, <c>Param</c> 3.8.0), resolved: the
    /// column holding each row's subject id, and the optional param that asks for the caller's
    /// own rows. See <see cref="Generation.ReadAccess"/> for the rule.</summary>
    public ReadModelSelfAccess? SelfAccess { get; init; }

    /// <summary><c>readModel.public</c> (schema 6.3.0): anyone, signed in or not, reads every row. The
    /// generated query and live routes are marked <c>AllowAnonymous</c>, so a host's
    /// <c>RequireAuthorization()</c> does not close them. The mapper refuses it with an access rule or
    /// personal data.</summary>
    public bool Public { get; init; }

    /// <summary>Whether this read model declares any access rule beyond
    /// <see cref="RequiredRole"/>: <see cref="SelfAccess"/> or a scope with
    /// <see cref="ReadModelScope.GrantsAccess"/> (schema 3.8.0).</summary>
    public bool HasAccessRules => SelfAccess is not null || Scopes.Any(s => s.GrantsAccess);
}

/// <summary><c>readModel.selfAccess</c>, resolved: <c>SubjectField</c> is a field of this read
/// model (sanitised; snake-cased at the use site like every column), <c>Param</c> the optional
/// query param that narrows any caller to their own rows.</summary>
public sealed record ReadModelSelfAccess(string SubjectField, string? Param);

/// <summary>One <c>readModel.scopes</c> entry, fully resolved: <c>ViaCollection</c> is
/// already the target physical collection/table name (resolved once, here, from the
/// document's own <c>via.readModelId</c> — generation never re-consults the document),
/// and the field names are the via-model's and this model's own, unresolved beyond
/// <see cref="Domain.Names.SanitizeName"/> since the generator snake-cases columns at
/// its own use site the same way it already does for every other field.</summary>
///
/// <para><c>GrantsAccess</c> (schema 3.8.0): the param is bound to the caller's own subject id
/// (the request's value is ignored), and a caller without <c>requiredRole</c> may see the rows
/// this scope admits for them.</para>
public sealed record ReadModelScope(string Param, string ViaCollection, string MatchParamToField, string SelectField, string FilterLocalField,
    bool GrantsAccess = false);

/// <summary>One <c>readModel.filters</c> entry, fully resolved (schema 2.4.0): a
/// single-field WHERE-range filter with named presets, sibling to
/// <see cref="ReadModelScope"/>'s semi-join. <c>Kind</c> is currently always
/// <c>"dateRange"</c> — the schema's own <c>filterKind</c> enum has one member so far —
/// carried through rather than hard-coded so a generator/harness consulting this record
/// fails loudly on an unrecognized future kind instead of silently mis-filtering.
/// <c>Presets</c> names which of <c>last7Days</c>/<c>lastCalendarMonth</c>/<c>custom</c>
/// this param accepts at query time; resolving one to concrete bounds is
/// <see cref="Generation.DateRangeResolver"/>'s job, not this record's.</summary>
///
/// <para><c>Kind</c> <c>"match"</c> (schema 3.1.0) searches <c>Field</c>: <c>Mode</c> is
/// <c>exact</c>/<c>prefix</c>/<c>contains</c>, <c>Normalize</c> is resolved (never null for
/// a match; the schema's default is <c>caseFold</c>), and <c>MinPrefixLength</c> is the
/// shortest accepted prefix term, if declared. <c>Presets</c> is empty for a match.</para>
public sealed record ReadModelFilter(string Param, string Field, string Kind, IReadOnlyList<string> Presets,
    string? Mode = null, string? Normalize = null, int? MinPrefixLength = null)
{
    public bool IsMatch => Kind == "match";
}

/// <summary>Maps events to a command on another aggregate — the automation shape.</summary>
public sealed class Reactor
{
    /// <summary>The generated file's basename and the durable checkpoint suffix.</summary>
    public required string Name { get; init; }

    /// <summary>Event type names that trigger it.</summary>
    public List<string> On { get; } = [];

    public required string Aggregate { get; init; }
    public required string Command { get; init; }

    /// <summary>The triggering event's field whose value is the target stream's id (eventmodelschema 5.0.0
    /// <c>targetIdField</c>): the same stream a command sent directly with that id reaches. Nothing else is
    /// derived, so a redelivery reaches the same stream, where the registry skips a reaction already
    /// applied.</summary>
    public required string IdField { get; init; }

    /// <summary>Schema 6.5.0 <c>forEach</c>: one command for every matching row; <see cref="IdField"/> is then a row's
    /// field, not the event's. Null: one command per event.</summary>
    public ForEach? ForEach { get; init; }
}

/// <summary>Schema 6.5.0 <c>forEach</c>: which rows of a read model an automation sends its command for, and where the
/// command's fields come from.</summary>
public sealed class ForEach
{
    public required string Collection { get; init; }

    /// <summary>Each row field and the trigger's field it must equal.</summary>
    public required IReadOnlyList<(string Row, string Event)> Match { get; init; }

    public required IReadOnlyList<string> FromRow { get; init; }
    public required IReadOnlyList<string> FromEvent { get; init; }

    /// <summary>The read model the rows follow, set once the read models are mapped.</summary>
    public ReadModel? Rows { get; set; }
}
