using System.Text.Json;
using DotnetCqrs.Codegen.Domain;
using DotnetCqrs.Codegen.Model;

namespace DotnetCqrs.Codegen.Mapping;

/// <summary>
/// Maps a validated <see cref="Document"/> onto <see cref="Domain.Domain"/> instances,
/// one per aggregate — ports pocketcqrs's <c>emschema.Map</c>. This is the importer's
/// whole job: <c>document -&gt; Domain</c>, never <c>document -&gt; C#</c> directly, so a
/// later code generator (and any other future front-end) can't grow a separate opinion
/// about what a decider looks like.
///
/// Referential integrity (does a referenced command/event/read-model id actually
/// exist?) is checked here rather than in a separate up-front pass the way pocketcqrs's
/// <c>emschema.Lint</c> does: Go's map indexing returns a silent zero-value on a
/// missing key, so pocketcqrs genuinely needs Lint to run first or Map would silently
/// process bogus data. C#'s <see cref="Dictionary{TKey,TValue}"/> forces a
/// <c>TryGetValue</c> check at every access point regardless, so folding the check into
/// mapping itself is a deliberate simplification, not an oversight. Per-pattern property
/// legality and per-pattern scenario-kind legality are also NOT re-checked here (unlike
/// <c>emschema.Lint</c>'s <c>lintSlice</c>/<c>lintScenarios</c>): the loader's JSON
/// Schema validation already enforces both via the schema's own conditional
/// <c>allOf</c>/<c>if</c>/<c>then</c> shapes, and the discriminated-union deserialization
/// can't even construct a <see cref="StateChangeSlice"/> missing a required field.
/// </summary>
public sealed partial class DocumentMapper
{
    private readonly Document _document;
    private readonly MappingOptions _options;
    private readonly MappingReport _report;
    private readonly Dictionary<string, Domain.Domain> _byAggregate = [];

    // Remembers where each event id landed, so a read model can find the aggregate that owns its events.
    private readonly Dictionary<string, string> _eventAggregate = [];

    // Which aggregate's stream each event belongs to, resolved statically from every
    // slice's own command tag (not the incremental `_eventAggregate`, which only knows
    // about events from slices already mapped) -- ScenarioNetExists needs this for
    // every given event up front, including ones from slices later in document order.
    private Dictionary<string, string> _eventOwners = [];

    // Every event id the document marks `endsStream: true` -- ScenarioNetExists needs
    // this to fold a scenario's `given` in order rather than merely scan it for any
    // own-stream event (see its doc comment).
    private HashSet<string> _endsStreamEvents = [];

    // The forEach automations, whose rows wait for the read models to be mapped.
    private readonly List<(string SliceId, string ReadModelId, Domain.ForEach ForEach)> _forEach = [];

    private DocumentMapper(Document document, MappingOptions options, MappingReport report)
    {
        _document = document;
        _options = options;
        _report = report;
    }

    /// <summary>Maps <paramref name="document"/>. Throws <see cref="DocumentMappingException"/>
    /// if it can't be mapped; check <see cref="MappingResult.Report"/> either way for
    /// warnings/lossy notes about decisions made on the document's behalf.</summary>
    public static MappingResult Map(Document document, MappingOptions? options = null)
    {
        var report = new MappingReport();
        var mapper = new DocumentMapper(document, options ?? new MappingOptions(), report);
        return mapper.Run();
    }

    private MappingResult Run()
    {
        if (_document.Aside is { } aside)
        {
            foreach (var error in aside.Errors) _report.Error(error);
            foreach (var warning in aside.Warnings) _report.Warn(warning);
        }
        CheckReferentialIntegrity();
        if (_report.HasErrors) throw new DocumentMappingException(_report);

        MapSlices();
        MapReadModels();
        MapForEachRows();
        WarnRowsUnderAnothersId();
        WarnAutomationOnlyStarts();
        WarnRefusedBeforeItsWords();
        CheckRefusals();
        if (_report.HasErrors) throw new DocumentMappingException(_report);

        var domains = new List<Domain.Domain>();
        foreach (var name in _byAggregate.Keys.OrderBy(n => n, StringComparer.Ordinal))
        {
            var domain = _byAggregate[name];
            try
            {
                domain.Validate();
            }
            catch (DomainValidationException ex)
            {
                _report.Error($"aggregate \"{name}\": {ex.Message}");
                continue;
            }
            _report.Warnings.AddRange(domain.Warnings());
            domains.Add(domain);
        }

        NotePii();
        NoteLossy();
        var erasureRequest = BuildErasureRequest(domains);

        if (_report.HasErrors) throw new DocumentMappingException(_report);

        return new MappingResult { Domains = domains, Report = _report, ErasureRequest = erasureRequest };
    }

    // ---- referential integrity (see the class doc comment for why this replaces a
    // separate Lint pass) ----

    private void CheckReferentialIntegrity()
    {
        var swimlaneIds = new HashSet<string>();
        foreach (var swimlane in _document.Swimlanes)
            if (!swimlaneIds.Add(swimlane.Id))
                _report.Error($"swimlane id \"{swimlane.Id}\" is declared twice");

        if (_document.Events is not null)
            foreach (var (id, ev) in _document.Events)
                if (!swimlaneIds.Contains(ev.SwimlaneId))
                    _report.Error($"event \"{id}\" references swimlane \"{ev.SwimlaneId}\", which does not exist");

        var sliceIds = new HashSet<string>();
        foreach (var slice in _document.Slices)
        {
            if (!sliceIds.Add(slice.Id))
                _report.Error($"slice id \"{slice.Id}\" is declared twice");
            CheckSlice(slice, swimlaneIds);
        }

        // an output (schema 6.0.0): its trigger events exist, and each field it says leaves is on every one of them,
        // so what leaves (personal data too) is what the model says
        foreach (var (id, output) in (_document.Outputs ?? new Dictionary<string, OutputDef>()).OrderBy(o => o.Key, StringComparer.Ordinal))
        {
            if (!swimlaneIds.Contains(output.SwimlaneId))
                _report.Error($"output \"{id}\" references swimlane \"{output.SwimlaneId}\", which does not exist");
            foreach (var eventId in output.TriggerEventIds)
            {
                if (_document.Events?.GetValueOrDefault(eventId) is not { } ev)
                {
                    _report.Error($"output \"{id}\" references event \"{eventId}\", which does not exist");
                    continue;
                }
                foreach (var f in output.Fields ?? [])
                    if (!(ev.Fields ?? []).Any(x => x.Name == f))
                        _report.Error($"output \"{id}\": field \"{f}\", which it says leaves, is not a field of trigger event \"{eventId}\"");
            }
        }

        // the fields a public event publishes (schema 6.2.0) are its own
        foreach (var (id, ev) in (_document.Events ?? new Dictionary<string, EventDef>()).OrderBy(e => e.Key, StringComparer.Ordinal))
            foreach (var f in ev.Public?.Fields ?? [])
                if (!(ev.Fields ?? []).Any(x => x.Name == f))
                    _report.Error($"event \"{id}\" publishes \"{f}\", which is not one of its fields");

        // expects (schema 6.2.0) is about other systems: a system never expects from itself
        if (_document.Expects?.ContainsKey(_document.Id) == true)
            _report.Error($"expects names \"{_document.Id}\", this document's own id: a system never expects from itself");

        if (_document.ReadModels is not null)
            foreach (var (id, rm) in _document.ReadModels)
            {
                foreach (var eventId in rm.BuiltFromEventIds ?? [])
                    if (!EventExists(eventId))
                        _report.Error($"read model \"{id}\" is built from event \"{eventId}\", which does not exist");
                foreach (var scope in rm.Scopes ?? [])
                    if (!ReadModelExists(scope.Via.ReadModelId))
                        _report.Error($"read model \"{id}\" scope on param \"{scope.Param}\" references " +
                            $"read model \"{scope.Via.ReadModelId}\", which does not exist");
            }
    }

    private bool EventExists(string id) => _document.Events?.ContainsKey(id) == true;
    private bool CommandExists(string id) => _document.Commands?.ContainsKey(id) == true;
    private bool ReadModelExists(string id) => _document.ReadModels?.ContainsKey(id) == true;
    private bool AutomationExists(string id) => _document.Automations?.ContainsKey(id) == true;
    private bool ChapterExists(string id) => _document.Chapters?.ContainsKey(id) == true;

    private void CheckSlice(Slice slice, HashSet<string> swimlaneIds)
    {
        if (!swimlaneIds.Contains(slice.SwimlaneId))
            _report.Error($"slice \"{slice.Id}\" references swimlane \"{slice.SwimlaneId}\", which does not exist");
        if (!string.IsNullOrEmpty(slice.ChapterId) && !ChapterExists(slice.ChapterId))
            _report.Error($"slice \"{slice.Id}\" references chapter \"{slice.ChapterId}\", which does not exist");

        switch (slice)
        {
            case StateChangeSlice s:
                if (!string.IsNullOrEmpty(s.IngressId) && _document.Ingresses?.ContainsKey(s.IngressId) != true)
                    _report.Error($"slice \"{s.Id}\" references ingress \"{s.IngressId}\", which does not exist");
                // 6.1.0: neither a screen nor an ingress means another system sends it, over a coordinating
                // document's edge, which needs the command public
                if (string.IsNullOrEmpty(s.ScreenId) && string.IsNullOrEmpty(s.IngressId)
                    && _document.Commands?.TryGetValue(s.CommandId, out var started) == true && started.Public is null)
                    _report.Error($"slice \"{s.Id}\" has no screenId or ingressId, and its command \"{s.CommandId}\" " +
                        "is not public: nothing starts it (a screen for a person, an ingress for an outside input, or, " +
                        "for a public command, another system over a coordinating document's edge)");
                if (!CommandExists(s.CommandId))
                    _report.Error($"slice \"{s.Id}\" references command \"{s.CommandId}\", which does not exist");
                foreach (var id in s.EventIds)
                    if (!EventExists(id))
                        _report.Error($"slice \"{s.Id}\" references event \"{id}\" in eventIds, which does not exist");
                CheckOutcomes(s.Id, "eventIds", s.EventIds, s.Outcomes);
                break;
            case StateViewSlice s:
                if (!ReadModelExists(s.ReadModelId))
                    _report.Error($"slice \"{s.Id}\" references read model \"{s.ReadModelId}\", which does not exist");
                break;
            case AutomationSlice s:
                if (!AutomationExists(s.AutomationId))
                    _report.Error($"slice \"{s.Id}\" references automation \"{s.AutomationId}\", which does not exist");
                foreach (var id in s.TriggerEventIds)
                    if (!EventExists(id))
                        _report.Error($"slice \"{s.Id}\" references event \"{id}\" in triggerEventIds, which does not exist");
                if (!CommandExists(s.CommandId))
                    _report.Error($"slice \"{s.Id}\" references command \"{s.CommandId}\", which does not exist");
                foreach (var id in s.ResultEventIds)
                    if (!EventExists(id))
                        _report.Error($"slice \"{s.Id}\" references event \"{id}\" in resultEventIds, which does not exist");
                CheckOutcomes(s.Id, "resultEventIds", s.ResultEventIds, s.Outcomes);
                if (!string.IsNullOrEmpty(s.ReadModelId) && !ReadModelExists(s.ReadModelId))
                    _report.Error($"slice \"{s.Id}\" references read model \"{s.ReadModelId}\", which does not exist");
                if (s.ForEach is { } forEach && !ReadModelExists(forEach.ReadModelId))
                    _report.Error($"slice \"{s.Id}\": forEach references read model \"{forEach.ReadModelId}\", which does not exist");
                foreach (var a in s.Scenarios.OfType<AutomationScenario>())
                {
                    if (a.Given.Count == 0 || !s.TriggerEventIds.Contains(a.Given[^1].EventId))
                        _report.Error($"scenario \"{a.Id}\": the last event an automation scenario gives must be one of its " +
                            $"triggers ({string.Join(", ", s.TriggerEventIds)})");
                    foreach (var c in a.Then.Commands.Where(c => c.CommandId != s.CommandId))
                        _report.Error($"scenario \"{a.Id}\" expects command \"{c.CommandId}\", but the automation sends \"{s.CommandId}\"");
                    foreach (var c in a.Then.Commands)
                        CheckUnset(a.Id, "command", c.CommandId, c.Data, c.Unset, _document.Commands?.GetValueOrDefault(c.CommandId)?.Fields);
                }
                break;
        }

        foreach (var scenario in slice.Scenarios)
            CheckScenario(slice.Id, scenario);
    }

    private void CheckScenario(string sliceId, Scenario scenario)
    {
        foreach (var given in scenario.Given)
            if (!EventExists(given.EventId))
                _report.Error($"scenario \"{scenario.Id}\" (slice \"{sliceId}\") gives event \"{given.EventId}\", which does not exist");

        switch (scenario)
        {
            case StateChangeScenario s:
                if (!CommandExists(s.When.CommandId))
                    _report.Error($"scenario \"{s.Id}\" uses command \"{s.When.CommandId}\", which does not exist");
                foreach (var e in s.Then.Events)
                    if (!EventExists(e.EventId))
                        _report.Error($"scenario \"{s.Id}\" expects event \"{e.EventId}\", which does not exist");
                    else
                        CheckUnset(s.Id, "event", e.EventId, e.Data, e.Unset, _document.Events![e.EventId].Fields);
                break;
            case ErrorScenario s:
                if (!CommandExists(s.When.CommandId))
                    _report.Error($"scenario \"{s.Id}\" uses command \"{s.When.CommandId}\", which does not exist");
                break;
            case StateViewScenario s:
                if (!ReadModelExists(s.When.ReadModelId))
                    _report.Error($"scenario \"{s.Id}\" queries read model \"{s.When.ReadModelId}\", which does not exist");
                break;
        }
    }

    /// <summary>Schema 6.10.0: a scenario says how a field of the event or command has no value. A misspelt one would always
    /// be left out, so it is refused.</summary>
    private void CheckUnset(string scenarioId, string kind, string id, JsonElement? data, IReadOnlyDictionary<string, string>? unset,
        IReadOnlyList<Model.Field>? fields)
    {
        // the name unset travels under to the harness: written in data, it would be taken for the real thing
        if (data is { ValueKind: JsonValueKind.Object } d && d.TryGetProperty(Verification.ScenarioValueMatch.UnsetKey, out _))
            _report.Error($"scenario \"{scenarioId}\" names \"{Verification.ScenarioValueMatch.UnsetKey}\" in the data of {kind} \"{id}\", which has no such field");
        foreach (var (field, how) in unset ?? new Dictionary<string, string>())
            if ((fields ?? []).All(f => f.Name != field))
                _report.Error($"scenario \"{scenarioId}\" says \"{field}\" is {how} on {kind} \"{id}\", which has no such field");
    }

    // ---- slice mapping ----

    private Domain.Domain GetOrCreateDomain(string aggregate)
    {
        if (!_byAggregate.TryGetValue(aggregate, out var domain))
        {
            domain = new Domain.Domain { Aggregate = aggregate };
            _byAggregate[aggregate] = domain;
        }
        return domain;
    }

    /// <summary>Resolves the aggregate owning an element, in precedence order: the
    /// document's own tag, then the operator's override, then a refusal naming the
    /// element.</summary>
    private (string Aggregate, bool Ok) AggregateFor(string kind, string id, string? tagged)
    {
        // lower-camel is this project's aggregate convention ("order", "supportTicket")
        // while the schema's tag is free-form prose, so the case is normalized here
        // rather than leaking a foreign convention into every generated file/route.
        if (!string.IsNullOrEmpty(tagged))
            return (Names.LowerFirst(Names.SanitizeName(tagged)), true);

        if (_options.AggregateOverrides.TryGetValue(id, out var overrideName) && !string.IsNullOrEmpty(overrideName))
        {
            _report.Warn($"{kind} \"{id}\" has no `aggregate` tag; using the supplied override \"{overrideName}\"");
            return (Names.LowerFirst(Names.SanitizeName(overrideName)), true);
        }

        _report.Error($"{kind} \"{id}\" has no `aggregate` tag and no override was supplied. " +
            "This project's write side is organised by aggregate and an automation's result events are " +
            $"real log entries, so something must own the stream. Supply an aggregate override for \"{id}\", " +
            "or add the tag to the document; deriving one from the swimlane would silently merge unrelated stream families");
        return ("", false);
    }

    /// <summary>A given event's <c>stream</c> (schema 6.6.0) says something only in a command scenario: refused anywhere
    /// else, where it would be ignored.</summary>
    private void CheckScenarioStreams()
    {
        foreach (var slice in _document.Slices)
            foreach (var scenario in slice.Scenarios ?? [])
            {
                IEnumerable<EventRef> misplaced = scenario switch
                {
                    StateChangeScenario s => s.Then.Events,
                    ErrorScenario => [],
                    _ => scenario.Given,
                };
                if (misplaced.Any(e => e.Stream is not null))
                    _report.Error($"scenario \"{scenario.Id}\": stream is for a given event of a command scenario only");
            }
    }

    private void MapSlices()
    {
        _eventOwners = BuildEventOwners();
        _endsStreamEvents = BuildEndsStreamEvents();
        CheckScenarioStreams();

        // stateChange slices first: an automation's dispatched command is only a
        // create when its target aggregate has no other beginning (see
        // MapAutomation), so every stateChange-derived create must already be
        // registered before the automation pass runs.
        foreach (var slice in _document.Slices.OfType<StateChangeSlice>())
            MapStateChange(slice);
        foreach (var slice in _document.Slices.OfType<AutomationSlice>())
            MapAutomation(slice);
        // StateViewSlice: the read model itself is mapped separately; the slice
        // adds only a screen, which has no runtime concept here.
    }

    /// <summary>Resolves, for every event a stateChange or automation slice produces,
    /// which aggregate's stream it belongs to -- statically, from each slice's own
    /// command tag, independent of document order. <see cref="IsCreate"/> needs this to
    /// tell a scenario's own-aggregate `given` (real evidence the stream already
    /// exists) apart from a cross-aggregate precondition (a different stream's event,
    /// which says nothing about this one).</summary>
    private Dictionary<string, string> BuildEventOwners()
    {
        var owners = new Dictionary<string, string>();

        void Assign(string aggregate, IReadOnlyList<string> eventIds)
        {
            // recorded by the commands of several aggregates: the one its tag names, else the first by name, never the one drawn last
            foreach (var id in eventIds)
            {
                var tag = _document.Events?.GetValueOrDefault(id)?.Aggregate is { Length: > 0 } t ? Names.LowerFirst(Names.SanitizeName(t)) : null;
                if (!owners.TryGetValue(id, out var was) || aggregate == tag || (was != tag && string.CompareOrdinal(aggregate, was) < 0))
                    owners[id] = aggregate;
            }
        }

        foreach (var slice in _document.Slices.OfType<StateChangeSlice>())
        {
            if (!TryGetCommand(slice.CommandId, out var cmd)) continue;
            var (aggregate, ok) = AggregateFor("command", slice.CommandId, cmd.Aggregate);
            if (ok) Assign(aggregate, slice.EventIds);
        }
        foreach (var slice in _document.Slices.OfType<AutomationSlice>())
        {
            if (!TryGetCommand(slice.CommandId, out var cmd)) continue;
            var (aggregate, ok) = AggregateFor("command", slice.CommandId, cmd.Aggregate);
            if (!ok) continue;
            Assign(aggregate, slice.ResultEventIds);
            if (slice.Effect is { } effect)
                Assign(aggregate, effect.GaveUp.ResultEventIds);
        }

        return owners;
    }

    /// <summary>Every event id the document marks <c>endsStream: true</c> — see
    /// <see cref="ScenarioNetExists"/>.</summary>
    private HashSet<string> BuildEndsStreamEvents()
    {
        var ids = new HashSet<string>();
        if (_document.Events is not null)
            foreach (var (id, ev) in _document.Events)
                if (ev.EndsStream == true)
                    ids.Add(id);
        return ids;
    }

    private void MapStateChange(StateChangeSlice slice)
    {
        if (!TryGetCommand(slice.CommandId, out var cmd)) return;
        if (string.IsNullOrEmpty(slice.ScreenId) && string.IsNullOrEmpty(slice.IngressId))
            _report.Warn($"slice \"{slice.Id}\": {slice.CommandId} is sent by another system (no screen or ingress): its " +
                "command is generated; the reaction that sends it comes from the coordinating document's edge, not this " +
                "document");
        var (aggregate, ok) = AggregateFor("command", slice.CommandId, cmd.Aggregate);
        if (!ok) return;

        // A command with scenario evidence for BOTH cases -- a fresh stream (see
        // HasCreateEvidence) and an already-existing one (HasUpdateEvidence) -- is a
        // real upsert: neither flag is set, so DeciderGenerator emits no existence
        // check at all and the command always succeeds. Without update evidence it's
        // the ordinary create-only rule (see IsCreate's doc comment); without create
        // evidence, the pre-existing default (RequiresExisting) is unchanged.
        var hasCreate = HasCreateEvidence(slice, aggregate);
        var hasUpdate = HasUpdateEvidence(slice, aggregate);
        var once = hasCreate && !hasUpdate;
        var requiresExisting = !hasCreate;
        GetOrCreateDomain(aggregate).Commands.Add(BuildCommand(aggregate, slice.CommandId, cmd, slice.EventIds, once, requiresExisting,
            canBeginAgain: once && HasBeginAgainEvidence(slice, aggregate), sliceId: slice.Id, outcomes: slice.Outcomes));
    }

    /// <summary>Turns an automation slice into a reactor plus the command it
    /// dispatches — event(s) → command → event(s), the multi-aggregate "saga" shape.</summary>
    private void MapAutomation(AutomationSlice slice)
    {
        if (!TryGetCommand(slice.CommandId, out var cmd)) return;
        var (aggregate, ok) = AggregateFor("command", slice.CommandId, cmd.Aggregate);
        if (!ok) return;
        if (!(slice.ForEach is { } forEach ? CheckForEach(slice, forEach, cmd) : CheckTarget(slice, slice.CommandId, cmd))) return;
        CommandDef? gaveUpCmd = null;
        if (slice.Effect is { } effect)
        {
            if (!TryGetCommand(effect.GaveUp.CommandId, out var g)) return;
            var (gAggregate, gOk) = AggregateFor("command", effect.GaveUp.CommandId, g.Aggregate);
            if (!gOk) return;
            if (gAggregate != aggregate)
            {
                _report.Error($"automation \"{slice.Id}\": its give-up command \"{effect.GaveUp.CommandId}\" is on {gAggregate}, " +
                    $"its answer \"{slice.CommandId}\" on {aggregate}; both come back to the stream the trigger names, so they " +
                    "must be on one aggregate");
                return;
            }
            if (!CheckTarget(slice, effect.GaveUp.CommandId, g)) return;
            gaveUpCmd = g;
        }

        // the reactor belongs to whichever aggregate OWNS the trigger events -- that's
        // the stream it consumes, and it may well not be the target
        var source = aggregate;
        foreach (var id in slice.TriggerEventIds)
        {
            if (_eventOwners.TryGetValue(id, out var owner)) // whole before any slice is mapped: the trigger's own slice may be drawn later
            {
                source = owner;
                break;
            }
        }

        // An automation dispatching ACROSS aggregates derives the target id from the
        // source event, so it opens a new target stream per fire -- but only when this
        // slice's own scenario evidence says so, same rule as IsCreate uses for a
        // directly-invoked command (see its doc comment): a `given` event on the
        // TARGET aggregate's own stream is real evidence the stream already exists
        // (the fan-out-lock case: create an item, then a reaction on another aggregate locks it);
        // foreign-aggregate given events (the trigger's own history) are not. This
        // also means two independent automations/commands can each genuinely create
        // the same aggregate TYPE (e.g. two different triggers each raising a fresh
        // "notification" instance) without one disqualifying the other -- unlike a
        // single "has this aggregate got a create yet" flag would. An automation whose
        // target is its own trigger's aggregate (auto-ship an order) is never a create
        // either.
        // Evidence of both a fresh and an existing target stream is an upsert, as for a stateChange
        // command (MapStateChange): neither guard applies.
        var crossAggregate = source != aggregate;
        var target = GetOrCreateDomain(aggregate);
        var hasCreate = crossAggregate && HasCreateEvidence(slice, aggregate);
        var isCreate = hasCreate && !HasUpdateEvidence(slice, aggregate);
        if (DefinedBy(slice) is { } definer)
        {
            // Another slice defines the command (a person sends it too): the automation only sends it, so it may not say
            // otherwise what it records.
            if (!definer.EventIds.ToHashSet().SetEquals(slice.ResultEventIds))
            {
                _report.Error($"automation \"{slice.Id}\" sends \"{slice.CommandId}\", which slice \"{definer.Id}\" defines, but its " +
                    $"resultEventIds ({string.Join(", ", slice.ResultEventIds)}) are not that slice's eventIds ({string.Join(", ", definer.EventIds)})");
                return;
            }
        }
        else
        {
            target.Commands.Add(BuildCommand(aggregate, slice.CommandId, cmd, slice.ResultEventIds, isCreate, requiresExisting: !hasCreate,
                canBeginAgain: isCreate && HasBeginAgainEvidence(slice, aggregate), sliceId: slice.Id, outcomes: slice.Outcomes));
        }
        if (slice.Effect is { } fx && gaveUpCmd is not null)
        {
            // the answer and the give-up are alternatives: either may begin the stream, guarded alike, so whichever
            // comes first begins it and the other is refused ("already exists"): a call has exactly one outcome
            // (hub L16: several commands may begin a stream)
            target.Commands.Add(BuildCommand(aggregate, fx.GaveUp.CommandId, gaveUpCmd, fx.GaveUp.ResultEventIds, isCreate,
                requiresExisting: !hasCreate, sliceId: slice.Id, outcomes: fx.GaveUp.Outcomes));
        }
        // A delay or an effect is fired by its source (a timer; the call and its answer), configured by surface
        // tooling: the commands are the model's and are generated, but a reaction sending at once would be wrong.
        if (slice.Delay is not null)
        {
            _report.Warn($"automation \"{slice.Id}\" waits before sending \"{slice.CommandId}\": the command is generated; " +
                "sending it after the delay is its source's (surface tooling), so no reaction is generated");
            return;
        }
        if (slice.Effect is not null)
        {
            _report.Warn($"automation \"{slice.Id}\" calls out: its answer \"{slice.CommandId}\" and give-up " +
                $"\"{slice.Effect.GaveUp.CommandId}\" are generated; the call is its source's (surface tooling), so no " +
                "reaction is generated");
            return;
        }

        var triggers = slice.TriggerEventIds.Select(EventTypeName).ToList();
        if (!string.IsNullOrEmpty(slice.ReadModelId))
            _report.Warn($"automation \"{slice.Id}\" consults read model \"{slice.ReadModelId}\"; the generated " +
                "reaction does not read it -- the author adds that access if the rule needs it");

        // Where the command goes (schema 5.0.0): the stream named by the trigger event's targetIdField, the same
        // stream a command sent directly with that id reaches. It used to be derived (the trigger's own stream, or
        // a prefix plus the trigger's stream id and sequence), which could never reach an existing stream named by
        // a field.
        var reactor = new Reactor
        {
            Name = ReactorName(slice),
            Aggregate = aggregate,
            Command = CommandName(slice.CommandId),
            IdField = Names.SanitizeName(slice.TargetIdField!),
            ForEach = MapForEach(slice, cmd),
        };
        reactor.On.AddRange(triggers);
        GetOrCreateDomain(source).Reactors.Add(reactor);
    }

    internal static string ReactorName(AutomationSlice slice) =>
        Names.LowerFirst(Names.SanitizeName(Names.TypeName(slice.Name, slice.Id)));

    /// <summary>The stateChange slice that already defines the command an automation sends, when the automation says
    /// nothing of its own about it: no scenario of the command, no outcomes, no call out. One that does say something
    /// still defines the command itself, as before.</summary>
    private StateChangeSlice? DefinedBy(AutomationSlice slice) =>
        slice.Effect is not null || slice.Outcomes is { Count: > 0 } || slice.Scenarios.Any(s => s is not AutomationScenario)
            ? null
            : _document.Slices.OfType<StateChangeSlice>().FirstOrDefault(s => s.CommandId == slice.CommandId);

    /// <summary>Refuses a <c>forEach</c> (schema 6.5.0) whose rows a reactor can't make or whose fields don't line up: the
    /// target and each match field are the row's, what they equal is on every trigger, and each command field comes from
    /// the row or else the trigger, of the same type.</summary>
    private bool CheckForEach(AutomationSlice slice, ForEachDef forEach, CommandDef cmd)
    {
        var ok = true;
        void Fail(string what)
        {
            _report.Error($"automation \"{slice.Id}\": forEach {what}");
            ok = false;
        }

        var (rmId, target) = (forEach.ReadModelId, slice.TargetIdField ?? "");
        var rm = _document.ReadModels![rmId];
        var rowFields = rm.Fields ?? [];
        var commandFields = cmd.Fields ?? [];
        Model.Field? OnTrigger(string eventId, string name) =>
            _document.Events?.GetValueOrDefault(eventId)?.Fields?.FirstOrDefault(f => f.Name == name);

        if (rm.Projection == "hand")
            Fail($"over read model \"{rmId}\", whose projection is hand-written: its rows can't be made from its declarations");
        if (rm.RowsPerListItem is not null)
            Fail($"over read model \"{rmId}\", which has rowsPerListItem: not supported");
        foreach (var f in rowFields.Where(f => f.Pii == true))
            Fail($"over read model \"{rmId}\", whose \"{f.Name}\" is personal data: name a read model of ids only");
        var used = forEach.Match.Keys.Append(target).Concat(commandFields.Select(f => f.Name)).ToHashSet();
        foreach (var f in rowFields.Where(f => used.Contains(f.Name) && f.Derivation is not (null or Model.ByEventDerivation)))
            Fail($"uses \"{f.Name}\" of read model \"{rmId}\", which is worked out rather than copied from an event");

        var rowTarget = rowFields.FirstOrDefault(f => f.Name == target);
        if (rowTarget is null)
            Fail($"needs its targetIdField \"{target}\" to be a field of read model \"{rmId}\"");
        else if (Shape(rowTarget) != "string")
            Fail($"needs its targetIdField \"{target}\" to be a single string on read model \"{rmId}\", not {Shape(rowTarget)}");
        if (!commandFields.Any(f => f.Name == target && f.IdAttribute == true))
            Fail($"needs command \"{slice.CommandId}\" to declare \"{target}\" with idAttribute: true, the identity of the stream it acts on");
        if (forEach.Match.Count == 0)
            Fail($"matches nothing: pair at least one field of \"{rmId}\" with the trigger's");

        foreach (var (rowField, eventField) in forEach.Match.OrderBy(m => m.Key, StringComparer.Ordinal))
        {
            if (rowFields.FirstOrDefault(f => f.Name == rowField) is not { } rf)
            {
                Fail($"matches \"{rowField}\", which is not a field of read model \"{rmId}\"");
                continue;
            }
            if (Cardinality(rf) != "single")
                Fail($"matches \"{rowField}\", which is a list on read model \"{rmId}\"");
            foreach (var id in slice.TriggerEventIds)
                if (OnTrigger(id, eventField) is not { } ef)
                    Fail($"matches \"{rowField}\" to \"{eventField}\", which is not a field of trigger event \"{id}\"");
                else if (Shape(ef) != Shape(rf))
                    Fail($"matches \"{rowField}\" ({Shape(rf)}) to \"{eventField}\" of trigger event \"{id}\" ({Shape(ef)}): they must be the same type");
        }

        foreach (var cf in commandFields)
        {
            if (rowFields.FirstOrDefault(f => f.Name == cf.Name) is { } rf)
            {
                if (Shape(rf) != Shape(cf))
                    Fail($"gives command \"{slice.CommandId}\" its \"{cf.Name}\" from read model \"{rmId}\", but it is {Shape(rf)} there and {Shape(cf)} on the command");
                continue;
            }
            foreach (var id in slice.TriggerEventIds)
                if (OnTrigger(id, cf.Name) is not { } ef)
                    _report.Warn($"automation \"{slice.Id}\": command \"{slice.CommandId}\"'s \"{cf.Name}\" is on neither read model " +
                        $"\"{rmId}\" nor trigger event \"{id}\", so it is sent without it");
                else if (Shape(ef) != Shape(cf))
                    Fail($"gives command \"{slice.CommandId}\" its \"{cf.Name}\" from trigger event \"{id}\", but it is {Shape(ef)} there and {Shape(cf)} on the command");
        }
        return ok;
    }

    private Domain.ForEach? MapForEach(AutomationSlice slice, CommandDef cmd)
    {
        if (slice.ForEach is not { } def) return null;
        var rm = _document.ReadModels![def.ReadModelId];
        var onRow = (rm.Fields ?? []).Select(f => f.Name).ToHashSet();
        var forEach = new Domain.ForEach
        {
            Collection = Names.SanitizeName(CollectionName(rm.Name, def.ReadModelId)),
            Match = def.Match.OrderBy(m => m.Key, StringComparer.Ordinal)
                .Select(m => (Names.SanitizeName(m.Key), Names.SanitizeName(m.Value))).ToList(),
            FromRow = (cmd.Fields ?? []).Where(f => onRow.Contains(f.Name)).Select(f => Names.SanitizeName(f.Name)).ToList(),
            FromEvent = (cmd.Fields ?? []).Where(f => !onRow.Contains(f.Name)).Select(f => Names.SanitizeName(f.Name)).ToList(),
        };
        _forEach.Add((slice.Id, def.ReadModelId, forEach));
        return forEach;
    }

    /// <summary>Gives each forEach its read model, now it is mapped.</summary>
    private void MapForEachRows()
    {
        foreach (var (sliceId, readModelId, forEach) in _forEach)
        {
            forEach.Rows = _byAggregate.Values.SelectMany(d => d.ReadModels).FirstOrDefault(r => r.Collection == forEach.Collection);
            if (forEach.Rows is null || forEach.Rows.SeedOn.Count == 0)
                _report.Error($"automation \"{sliceId}\": forEach over read model \"{readModelId}\", which is built from no events");
        }
    }

    /// <summary>Refuses an automation that doesn't say where its command goes (schema 5.0.0
    /// <c>targetIdField</c>), or names a field a trigger event doesn't carry or the command doesn't declare as
    /// its identity (<c>idAttribute</c>).</summary>
    private bool CheckTarget(AutomationSlice slice, string commandId, CommandDef cmd)
    {
        var field = slice.TargetIdField;
        if (string.IsNullOrEmpty(field))
        {
            _report.Error($"automation \"{slice.Id}\" names no targetIdField: name the trigger event's field whose " +
                $"value is the id of the stream \"{commandId}\" acts on (schema 5.0.0; the stream is no longer derived)");
            return false;
        }
        var ok = true;
        foreach (var id in slice.TriggerEventIds)
        {
            var fields = _document.Events?.GetValueOrDefault(id)?.Fields ?? [];
            if (!fields.Any(f => f.Name == field))
            {
                _report.Error($"automation \"{slice.Id}\": its targetIdField \"{field}\" is not a field of trigger event \"{id}\"");
                ok = false;
            }
        }
        if (!(cmd.Fields ?? []).Any(f => f.Name == field && f.IdAttribute == true))
        {
            _report.Error($"automation \"{slice.Id}\": command \"{commandId}\" must declare \"{field}\" with " +
                "idAttribute: true, the identity of the stream it acts on (the automation's targetIdField)");
            ok = false;
        }
        // The reaction copies the trigger's data into the command, so a field both declare must be the same type and
        // cardinality on both: a date string copied into a yyyymmdd integer was found in a real model, and no
        // scenario could show it (none crosses from the trigger to the command).
        foreach (var id in slice.TriggerEventIds)
        {
            var eventFields = _document.Events?.GetValueOrDefault(id)?.Fields ?? [];
            foreach (var cf in cmd.Fields ?? [])
            {
                var ef = eventFields.FirstOrDefault(f => f.Name == cf.Name);
                if (ef is null || (ef.Type == cf.Type && Cardinality(ef) == Cardinality(cf))) continue;
                _report.Error($"automation \"{slice.Id}\": \"{cf.Name}\" is {Shape(ef)} on trigger event \"{id}\" but " +
                    $"{Shape(cf)} on command \"{commandId}\"; the reaction copies it by name, so they must match");
                ok = false;
            }
        }
        return ok;
    }

    private static string Cardinality(Model.Field f) => string.IsNullOrEmpty(f.Cardinality) ? "single" : f.Cardinality;

    private static string Shape(Model.Field f) => Cardinality(f) == "list" ? "a list of " + f.Type : f.Type;

    /// <summary>Whether a scenario shows the command accepted without this field, so a request may leave it out too: a
    /// document never refuses what it shows accepted.</summary>
    private bool LeftOut(string commandId, string field) => (_document.Slices ?? []).SelectMany(s => s.Scenarios ?? []).OfType<StateChangeScenario>()
        .Any(s => s.When.CommandId == commandId && s.When.Data is { ValueKind: JsonValueKind.Object } sent && !sent.TryGetProperty(field, out _));

    private Domain.Command BuildCommand(string aggregate, string id, CommandDef cmd, IReadOnlyList<string> eventIds, bool once, bool requiresExisting,
        bool canBeginAgain = false, string? sliceId = null, IReadOnlyList<OutcomeDef>? outcomes = null)
    {
        // decided on the stream it continues (schema 6.6.0), which must be there; that its own is not is the registry's
        if (eventIds.Any(e => _document.Events?.GetValueOrDefault(e)?.Continues is not null))
            (once, requiresExisting, canBeginAgain) = (false, true, false);
        var command = new Domain.Command
        {
            Name = CommandName(id),
            IdField = cmd.Fields?.FirstOrDefault(f => f.IdAttribute == true) is { } own ? Names.SanitizeName(own.Name) : null,
            Needs = (cmd.Fields ?? []).Where(f => f.Optional != true && !LeftOut(id, f.Name)).Select(f => Names.SanitizeName(f.Name)).ToList(),
            Once = once,
            CanBeginAgain = canBeginAgain,
            RequiresExisting = requiresExisting,
            RequiredRole = cmd.RequiredRole,
            FieldGatedRole = BuildFieldGatedRole(id, cmd.FieldGatedRole),
            RequiredOwnership = BuildOwnership(id, cmd.RequiredOwnership),
            OwnedBy = BuildStateOwnership(aggregate, CommandName(id), cmd.RequiredOwnership),
            Scope = BuildScope(id, cmd.Scope),
        };
        command.Fields.AddRange(BuildFields($"command \"{id}\"", cmd.Fields ?? []));
        command.Refusals.AddRange(BuildRefusals(cmd.RefuseWhen ?? []));

        foreach (var eventId in eventIds)
        {
            if (!TryGetEvent(eventId, out var eventDef)) continue;
            _eventAggregate[eventId] = aggregate;

            var hasFields = eventDef.Fields is { Count: > 0 };
            CheckContinuation(aggregate, id, cmd, eventId, eventDef, eventIds);
            var domainEvent = new Domain.Event
            {
                Name = EventTypeName(eventId), NoFields = !hasFields, EndsStream = eventDef.EndsStream == true,
                Continues = eventDef.Continues is { } c ? Names.SanitizeName(c) : null,
                CarriesTo = eventDef.CarriesTo is { } t ? Names.SanitizeName(t) : null,
            };
            if (hasFields)
            {
                domainEvent.Fields.AddRange(BuildFields($"event \"{eventId}\"", eventDef.Fields!));
            }
            else
            {
                // the schema makes `fields` optional throughout, so this is the common
                // case for a v1-era document; saying "no payload" out loud is what
                // stops it reading as "nobody has specified this"
                _report.Warn($"event \"{eventId}\" declares no fields; generated as carrying no payload");
            }
            command.Events.Add(domainEvent);
        }
        if (outcomes is { Count: > 0 })
            command.Outcomes.AddRange(BuildOutcomes(sliceId!, command, outcomes));
        return command;
    }

    /// <summary>Refuses an event that continues a stream or carries one forward (schema 6.6.0) where the runtime could not
    /// do it: the other stream's id must be a text field of the event and of the command.</summary>
    private void CheckContinuation(string aggregate, string commandId, CommandDef cmd, string eventId, EventDef ev, IReadOnlyList<string> eventIds)
    {
        var (word, field) = ev.CarriesTo is null ? ("continues", ev.Continues) : ("carriesTo", ev.CarriesTo);
        if (field is null) return;
        foreach (var (what, fields) in new[] { ($"event \"{eventId}\"", ev.Fields), ($"command \"{commandId}\"", cmd.Fields) })
        {
            var f = (fields ?? []).FirstOrDefault(f => f.Name == field);
            if (f is null || f.Type != "string" || Cardinality(f) == "list" || f.Pii == true)
                _report.Error($"event \"{eventId}\" {word} the stream its \"{field}\" names, so {what} must have it as one " +
                    "string field, not personal data");
        }
        if (ev.Continues is not null && eventIds.Count > 1)
            _report.Error($"command \"{commandId}\" opens a stream that continues another (\"{eventId}\"), so it can record nothing else");
        if (ev.CarriesTo is not null && _document.Events?.Any(o => o.Value.Continues is not null && _eventOwners.GetValueOrDefault(o.Key) == aggregate) != true)
            _report.Error($"event \"{eventId}\" carries its state to another stream, but no event of \"{aggregate}\" continues one");
    }

    // ---- schema 3.3.0 / 3.12.0 outcomes ----

    private static readonly JsonSerializerOptions ConditionOptions = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    /// <summary>Schema 3.12.0: the alternatives are tried in order, the first whose <c>when</c>
    /// holds is the result, and the last has none, so a decision always has exactly one answer.
    /// 3.3.0's alternatives without any <c>when</c> say what may happen but not which, so more
    /// than one of them is refused: there is nothing to generate. One alternative alone needs no
    /// condition: it is what the command emits.</summary>
    private void CheckOutcomes(string sliceId, string listName, IReadOnlyList<string> eventIds, IReadOnlyList<OutcomeDef>? outcomes)
    {
        if (outcomes is not { Count: > 0 }) return;
        for (var i = 0; i < outcomes.Count; i++)
        {
            foreach (var id in outcomes[i].EventIds)
                if (!eventIds.Contains(id))
                    _report.Error($"slice \"{sliceId}\" outcome {i} names event \"{id}\", which is not in its {listName}");
            foreach (var id in outcomes[i].Repeated ?? [])
                if (!outcomes[i].EventIds.Contains(id))
                    _report.Error($"slice \"{sliceId}\" outcome {i}: repeated names event \"{id}\", which is not one of this outcome's events");
        }

        if (outcomes.Count > 1 && outcomes.All(o => o.When is null))
        {
            _report.Error($"slice \"{sliceId}\" lists {outcomes.Count} outcomes but not which applies (schema 3.3.0); " +
                "say when each applies with when (schema 3.12.0), or \"hand\" for a hand-written condition");
            return;
        }
        if (outcomes.All(o => o.When is null)) return;
        if (outcomes[^1].When is not null)
            _report.Error($"slice \"{sliceId}\": the last outcome is the default and must have no when");
        for (var i = 0; i < outcomes.Count - 1; i++)
            if (outcomes[i].When is null)
                _report.Error($"slice \"{sliceId}\": outcome {i} needs a when: only the last outcome may have none");
    }

    private IEnumerable<Domain.Outcome> BuildOutcomes(string sliceId, Domain.Command command, IReadOnlyList<OutcomeDef> outcomes)
    {
        var built = new List<Domain.Outcome>();
        for (var i = 0; i < outcomes.Count; i++)
        {
            var outcome = outcomes[i];
            var byHand = outcome.When is { ValueKind: JsonValueKind.String } hand && hand.GetString() == "hand";
            IReadOnlyList<IReadOnlyList<Domain.RefusalCondition>>? when = outcome.When is { ValueKind: JsonValueKind.Array } groups
                ? JsonSerializer.Deserialize<List<OutcomeConditionDef>>(groups.GetRawText(), ConditionOptions)!
                    .Select(g => (IReadOnlyList<Domain.RefusalCondition>)g.All.Select(BuildCondition).ToList()).ToList()
                : null;

            var set = new Dictionary<string, IReadOnlyDictionary<string, object?>>();
            foreach (var (eventId, values) in outcome.Set ?? new Dictionary<string, IReadOnlyDictionary<string, JsonElement>>())
            {
                var where = $"slice \"{sliceId}\" outcome {i}";
                if (!outcome.EventIds.Contains(eventId))
                {
                    _report.Error($"{where}: set names event \"{eventId}\", which is not one of this outcome's events");
                    continue;
                }
                if (outcome.Repeated?.Contains(eventId) == true)
                {
                    _report.Error($"{where}: set names event \"{eventId}\", which is repeated: its values are hand-written, one per item");
                    continue;
                }
                var @event = command.Events.Single(e => e.Name == EventTypeName(eventId));
                var fields = new Dictionary<string, object?>();
                foreach (var (fieldName, value) in values)
                {
                    var name = Names.SanitizeName(fieldName);
                    var field = @event.Fields.FirstOrDefault(f => f.Name == name);
                    if (field is null)
                    {
                        _report.Error($"{where}: set names field \"{fieldName}\", which event \"{eventId}\" does not carry");
                        continue;
                    }
                    if (value.ValueKind == JsonValueKind.Object)
                    {
                        // schema 6.4.0: a copy of a state or command field; that it exists, with this
                        // field's type, is checked with the refusals' fields (CheckRefusals)
                        var state = value.TryGetProperty("state", out var s) && s.ValueKind == JsonValueKind.String ? s.GetString() : null;
                        var fromCommand = value.TryGetProperty("command", out var c) && c.ValueKind == JsonValueKind.String ? c.GetString() : null;
                        if (field.Pii)
                            _report.Error($"{where}: set copies into pii field \"{fieldName}\" of event \"{eventId}\"; a model never holds personal data");
                        else if (state is not null && value.EnumerateObject().Count() == 2
                            && (value.TryGetProperty("plus", out var amount) || value.TryGetProperty("minus", out amount)))
                        {
                            // schema 6.8.0: counted, by a whole amount of at least 1
                            if (amount.ValueKind != JsonValueKind.Number || !amount.TryGetInt64(out var by) || by < 1)
                                _report.Error($"{where}: set gives field \"{fieldName}\" of event \"{eventId}\" {value.GetRawText()}; a count is of a whole amount of at least 1");
                            else
                                fields[name] = new Domain.SetCopy(Domain.RefusalSide.State, Names.SanitizeName(state), value.TryGetProperty("minus", out _) ? -by : by);
                        }
                        else if ((state is null) == (fromCommand is null) || value.EnumerateObject().Count() != 1)
                            _report.Error($"{where}: set gives field \"{fieldName}\" of event \"{eventId}\" {value.GetRawText()}; a copy names exactly one of state and command, and only a state's number is counted, by plus or minus");
                        else
                            fields[name] = state is not null
                                ? new Domain.SetCopy(Domain.RefusalSide.State, Names.SanitizeName(state))
                                : new Domain.SetCopy(Domain.RefusalSide.Command, Names.SanitizeName(fromCommand!));
                        continue;
                    }
                    object? literal = value.ValueKind switch
                    {
                        JsonValueKind.String => value.GetString(),
                        JsonValueKind.Number => value.GetDouble(),
                        JsonValueKind.True => true,
                        JsonValueKind.False => false,
                        _ => null,
                    };
                    var literalType = literal switch { string => "text", double => "number", bool => "bool", _ => null };
                    if (field.Pii)
                        _report.Error($"{where}: set fixes pii field \"{fieldName}\" of event \"{eventId}\"; a model never holds personal data");
                    else if (literalType != field.Type && !(literalType == "number" && field.Type == "decimal"))
                        _report.Error($"{where}: set gives field \"{fieldName}\" ({field.Type}) of event \"{eventId}\" a {literalType ?? "null"} value");
                    else
                        fields[name] = literal;
                }
                set[EventTypeName(eventId)] = fields;
            }

            // Schema 3.13.0: a repeated event's items are what a hook returns, so it must carry
            // fields (what tells one item from the next); an id the alternative doesn't list was
            // reported by CheckOutcomes.
            var repeated = (outcome.Repeated ?? []).Where(outcome.EventIds.Contains).ToList();
            foreach (var eventId in repeated)
                if (command.Events.Single(e => e.Name == EventTypeName(eventId)).Fields.Count == 0)
                    _report.Error($"slice \"{sliceId}\" outcome {i}: repeated event \"{eventId}\" carries no fields, so nothing tells one item from the next");

            built.Add(new Domain.Outcome(outcome.EventIds.Select(EventTypeName).ToList(), when, byHand, set)
            {
                Repeated = repeated.Select(EventTypeName).ToList(),
            });
        }
        return built;
    }

    // ---- schema 3.10.0 refuseWhen ----

    /// <summary>The declared refusals, structurally: field names sanitised the way state and
    /// payload properties are, literals turned into <c>string</c>/<c>double</c>/<c>bool</c>.
    /// Whether each named field exists, and can be compared that way, is checked once the
    /// aggregate's state is known (<see cref="CheckRefusals"/>).</summary>
    private static IEnumerable<Domain.Refusal> BuildRefusals(IReadOnlyList<CommandRefusalDef> rules) =>
        rules.Select(rule => new Domain.Refusal(rule.Message, rule.All.Select(BuildCondition).ToList()));

    private static Domain.RefusalCondition BuildCondition(RefusalConditionDef c)
    {
        var (side, field) = c.State is not null ? (Domain.RefusalSide.State, c.State) : (Domain.RefusalSide.Command, c.Command!);
        var (op, operand) =
            c.Is is not null ? (c.Is, (Domain.RefusalOperand?)null)
            : c.EqualTo is { } eq ? ("equals", BuildOperand(eq))
            : c.NotEqualTo is { } ne ? ("notEquals", BuildOperand(ne))
            : c.LessThan is { } lt ? ("lessThan", BuildOperand(lt))
            : c.AtMost is { } am ? ("atMost", BuildOperand(am))
            : c.GreaterThan is { } gt ? ("greaterThan", BuildOperand(gt))
            : c.AtLeast is { } al ? ("atLeast", BuildOperand(al))
            : ("contains", BuildOperand(c.Contains!.Value));
        return new Domain.RefusalCondition(side, Names.SanitizeName(field), op, operand);
    }

    private static Domain.RefusalOperand BuildOperand(JsonElement value) => value.ValueKind switch
    {
        JsonValueKind.Object when value.TryGetProperty("state", out var s) =>
            new Domain.RefusalOperand(null, Domain.RefusalSide.State, Names.SanitizeName(s.GetString()!)),
        JsonValueKind.Object when value.TryGetProperty("command", out var c) =>
            new Domain.RefusalOperand(null, Domain.RefusalSide.Command, Names.SanitizeName(c.GetString()!)),
        JsonValueKind.String => new Domain.RefusalOperand(value.GetString()),
        JsonValueKind.Number => new Domain.RefusalOperand(value.GetDouble()),
        JsonValueKind.True => new Domain.RefusalOperand(true),
        JsonValueKind.False => new Domain.RefusalOperand(false),
        _ => new Domain.RefusalOperand(null),
    };

    /// <summary>Schema 6.8.0: a count is of whole numbers, so the event's field and the state's, on every event of the
    /// aggregate that carries it, are <c>integer</c> or <c>long</c>. A domain's field is folded to one kind of number,
    /// so the document's own type is read. Null when they are; else what is not.</summary>
    private string? NotWhole(Domain.Domain domain, string eventName, string fieldName, string stateField)
    {
        var own = domain.Commands.SelectMany(c => c.Events).Select(e => e.Name).ToHashSet();
        foreach (var (id, ev) in _document.Events ?? new Dictionary<string, EventDef>())
        {
            var name = EventTypeName(id);
            if (!own.Contains(name)) continue;
            foreach (var field in ev.Fields ?? [])
            {
                var counted = Names.SanitizeName(field.Name);
                if ((counted == stateField || (name == eventName && counted == fieldName)) && field.Type is not ("integer" or "long"))
                    return $"\"{field.Name}\" of event \"{id}\" is {field.Type}";
            }
        }
        return null;
    }

    /// <summary>Every field a refusal names must exist and be comparable the way the rule
    /// compares it, or the document is refused: a rule the generated decider silently skipped
    /// would let through exactly what the model says to refuse. A <c>state</c> field is one of
    /// the aggregate's event fields (its state); a <c>command</c> field is one the command
    /// declares. <c>equals</c>/<c>notEquals</c> compare text, numbers and bools of one type;
    /// <c>contains</c> needs a list; a numeric comparison (3.11.0) compares a number with a
    /// number; <c>webName</c>/<c>notWebName</c> (6.5.0) read a text; a pii field may only be tested for <c>set</c>/<c>notSet</c> (a rule never reads
    /// personal data).</summary>
    private void CheckRefusals()
    {
        foreach (var (aggregate, domain) in _byAggregate)
        {
            var (stateFields, _) = Generation.GenerationSupport.CollectEventFields(domain);
            var state = stateFields.ToDictionary(f => f.Name, f => (f.Type, f.Pii));
            foreach (var command in domain.Commands)
            {
                var payload = command.Fields.ToDictionary(f => f.Name, f => (f.Type, f.Pii));
                var owner = $"command \"{command.Name}\" ({aggregate})";

                (string Type, bool Pii)? Lookup(Domain.RefusalSide side, string field, string where)
                {
                    var fields = side == Domain.RefusalSide.State ? state : payload;
                    if (fields.TryGetValue(field, out var found)) return found;
                    _report.Error(side == Domain.RefusalSide.State
                        ? $"{owner}: {where} names state field \"{field}\", which no event of this aggregate carries"
                        : $"{owner}: {where} names command field \"{field}\", which the command does not declare");
                    return null;
                }

                // Schema 3.15.0: the owner is a string field of this aggregate's own state.
                if (command.OwnedBy is { } ownedBy && Lookup(Domain.RefusalSide.State, ownedBy.StateField, "requiredOwnership") is { } ownerField
                    && ownerField.Type != "text")
                    _report.Error($"{owner}: requiredOwnership.stateField \"{ownedBy.StateField}\" is {ownerField.Type}; an owner is text (a string)");

                var rules = command.Refusals.Select(r => ($"refusal \"{r.Message}\"", r.All))
                    .Concat(command.Outcomes.SelectMany((o, i) => (o.When ?? []).Select(g => ($"outcome {i}", g))));
                foreach (var (where, conditions) in rules)
                {
                    foreach (var condition in conditions)
                    {
                        if (Lookup(condition.Side, condition.Field, where) is not { } left) continue;
                        if (condition.Operator is "set" or "notSet") continue;
                        if (left.Pii)
                        {
                            _report.Error($"{owner}: {where} compares pii field \"{condition.Field}\"; a rule may only test pii for set or notSet");
                            continue;
                        }
                        if (condition.Operator is "webName" or "notWebName")
                        {
                            if (left.Type != "text")
                                _report.Error($"{owner}: {where}: {condition.Operator} reads a text, but \"{condition.Field}\" is {left.Type}");
                            continue;
                        }
                        if (condition.Operator is "lessThan" or "atMost" or "greaterThan" or "atLeast")
                        {
                            if (!Generation.GenerationSupport.IsNumeric(left.Type))
                            {
                                _report.Error($"{owner}: {where}: {condition.Operator} compares numbers, but \"{condition.Field}\" is {left.Type}");
                                continue;
                            }
                            var bound = condition.Operand!;
                            if (bound.Side is { } boundSide)
                            {
                                if (Lookup(boundSide, bound.Field!, where) is not { } boundField) continue;
                                if (boundField.Pii)
                                    _report.Error($"{owner}: {where} compares pii field \"{bound.Field}\"; a rule may only test pii for set or notSet");
                                else if (!Generation.GenerationSupport.IsNumeric(boundField.Type))
                                    _report.Error($"{owner}: {where}: {condition.Operator} compares numbers, but \"{bound.Field}\" is {boundField.Type}");
                            }
                            else if (bound.Literal is not double)
                            {
                                _report.Error($"{owner}: {where}: {condition.Operator} compares numbers, but its operand is not a number");
                            }
                            continue;
                        }
                        if (condition.Operator == "contains")
                        {
                            if (left.Type != "json")
                                _report.Error($"{owner}: {where}: contains needs a list, but \"{condition.Field}\" is {left.Type}");
                            // What it looks for is one value: a literal, or a text, number or bool field. A
                            // list's element type is folded away, so a mismatch there is not caught here.
                            if (condition.Operand!.Side is { } itemSide && Lookup(itemSide, condition.Operand.Field!, where) is { } item)
                            {
                                if (item.Pii)
                                    _report.Error($"{owner}: {where} compares pii field \"{condition.Operand.Field}\"; a rule may only test pii for set or notSet");
                                else if (item.Type is not ("text" or "number" or "decimal" or "bool"))
                                    _report.Error($"{owner}: {where}: contains looks for one text, number or bool value, but \"{condition.Operand.Field}\" is {item.Type}");
                            }
                            continue;
                        }
                        // A date compares for equality with another date field, by calendar day.
                        if (left.Type is not ("text" or "number" or "decimal" or "bool" or "date"))
                        {
                            _report.Error($"{owner}: {where}: {condition.Operator} compares text, numbers, bools or dates, but \"{condition.Field}\" is {left.Type}");
                            continue;
                        }
                        var operand = condition.Operand!;
                        string? rightType;
                        if (operand.Side is { } rightSide)
                        {
                            if (Lookup(rightSide, operand.Field!, where) is not { } right) continue;
                            if (right.Pii)
                            {
                                _report.Error($"{owner}: {where} compares pii field \"{operand.Field}\"; a rule may only test pii for set or notSet");
                                continue;
                            }
                            rightType = right.Type;
                        }
                        else
                        {
                            rightType = operand.Literal switch { string => "text", double => "number", bool => "bool", _ => null };
                        }
                        if (rightType != left.Type && !(rightType is { } r && Generation.GenerationSupport.IsNumeric(r) && Generation.GenerationSupport.IsNumeric(left.Type)))
                        {
                            var what = operand.Side is null ? "a literal" : $"\"{operand.Field}\"";
                            _report.Error($"{owner}: {where}: {condition.Operator} compares \"{condition.Field}\" ({left.Type}) with {what} ({rightType ?? "null"})");
                        }
                    }
                }

                // Schema 6.4.0: a set copy names a field that exists, of the event field's own type, and
                // neither end is personal data (a pii target was refused when the outcome was built).
                for (var i = 0; i < command.Outcomes.Count; i++)
                    foreach (var (eventName, values) in command.Outcomes[i].Set)
                        foreach (var (fieldName, value) in values)
                        {
                            if (value is not Domain.SetCopy copy) continue;
                            var where = $"outcome {i} set {eventName}.{fieldName}";
                            if (Lookup(copy.Side, copy.Field, where) is not { } source) continue;
                            var target = command.Events.First(e => e.Name == eventName).Fields.First(f => f.Name == fieldName);
                            if (source.Pii)
                                _report.Error($"{owner}: {where} copies pii field \"{copy.Field}\"; a model never holds personal data");
                            else if (copy.Add != 0 && NotWhole(domain, eventName, fieldName, copy.Field) is { } notWhole)
                                _report.Error($"{owner}: {where} counts from \"{copy.Field}\", but {notWhole}; a count is integer or long");
                            else if (source.Type != target.Type)
                                _report.Error($"{owner}: {where} copies \"{copy.Field}\" ({source.Type}) into a {target.Type} field");
                        }
            }
        }
    }

    /// <param name="defaultRowKeyField">The read model's own key field, used as
    /// <c>rowKeyField</c>'s fallback for a <c>count</c>/<c>sum</c> derivation that
    /// doesn't name one explicitly. Null for command/event fields, which never carry a
    /// derivation in practice (nothing stops the schema from allowing one there too --
    /// it's a structural, not semantic, constraint -- but a generator only ever
    /// consults <see cref="Domain.Field.Derivation"/> on a read model's own fields).</summary>
    private List<Domain.Field> BuildFields(string owner, IReadOnlyList<Model.Field> fields, string? defaultRowKeyField = null,
        IReadOnlyList<Model.Field>? siblings = null)
    {
        siblings ??= fields;
        var result = new List<Domain.Field>(fields.Count);
        foreach (var field in fields)
        {
            var note = FieldTypeFolding.Note(owner, field);
            if (note is not null) _report.Warn(note);
            var derivation = BuildDerivation(owner, field, defaultRowKeyField);
            var piiSubject = ResolvePiiSubject(owner, field, siblings);
            result.Add(new Domain.Field(Names.SanitizeName(field.Name), FieldTypeFolding.Fold(field), derivation, field.Pii == true, piiSubject));
        }
        return result;
    }

    /// <summary>Resolves schema 3.0.0's <c>field.piiSubject</c> to the sanitised name of the
    /// sibling field whose value is the data subject's id. The schema enforces
    /// "<c>pii</c> ⇒ <c>piiSubject</c>" and "<c>piiSubject</c> ⇒ <c>pii</c>" structurally but
    /// leaves the reference checks to generators; a <see cref="Model.Document"/> built directly
    /// in C# can bypass even the structural ones, so all four are checked here. Every failure is
    /// an <b>error</b>, never a default: a value encrypted under the wrong subject survives that
    /// person's erasure, which is the one outcome crypto-shredding exists to prevent.</summary>
    private string? ResolvePiiSubject(string owner, Model.Field field, IReadOnlyList<Model.Field> siblings)
    {
        var isPii = field.Pii == true;
        if (field.PiiSubject is null)
        {
            if (isPii)
                _report.Error($"{owner}: field \"{field.Name}\" is pii but declares no piiSubject -- name the sibling field that holds the data subject's id");
            return null;
        }
        if (!isPii)
        {
            _report.Error($"{owner}: field \"{field.Name}\" declares piiSubject \"{field.PiiSubject}\" but is not pii");
            return null;
        }
        var subject = siblings.FirstOrDefault(s => s.Name == field.PiiSubject);
        if (subject is null)
        {
            _report.Error($"{owner}: field \"{field.Name}\" names piiSubject \"{field.PiiSubject}\", which is not a sibling field");
            return null;
        }
        if (subject.Pii == true)
        {
            _report.Error($"{owner}: field \"{field.Name}\" names piiSubject \"{field.PiiSubject}\", which is itself pii -- a subject id cannot be encrypted under its own key");
            return null;
        }
        WarnIfSubjectLooksPersonal(owner, field, subject);
        return Names.SanitizeName(subject.Name);
    }

    /// <summary>Erasure is terminal per subject id, so a person who is erased and later
    /// returns is a NEW subject with a NEW id. That only
    /// works if subject ids are opaque: a model that uses the email address itself as the
    /// subject id reuses the id on a rejoin, and either hits the terminal erased state or
    /// silently re-links the new person to the erased one's history.
    ///
    /// <para>A warning, not an error, deliberately: this is a guess from a field NAME,
    /// and a name-shaped heuristic that hard-fails generation would be worse than the
    /// problem. A subject field that IS marked pii is already a hard error above -- this
    /// catches the plain (unflagged) email/phone field used as a subject.</para></summary>
    private void WarnIfSubjectLooksPersonal(string owner, Model.Field field, Model.Field subject)
    {
        string[] personalHints = ["email", "mail", "phone", "mobile", "telephone", "msisdn", "ssn", "nino", "passport"];
        var name = subject.Name.ToLowerInvariant();
        if (!personalHints.Any(h => name.Contains(h, StringComparison.Ordinal))) return;

        _report.Warn($"{owner}: field \"{field.Name}\" names piiSubject \"{subject.Name}\", which looks like personal data " +
            "rather than an opaque id. Erasure is terminal per subject id, so a subject who is erased and later returns " +
            "needs a NEW id; a natural key like an email address is reused on their return and re-links them to erased " +
            "history. Prefer a system-generated id, and mark the personal value itself pii.");
    }

    /// <summary>Resolves a field's <see cref="Model.FieldDerivation"/> (raw schema ids,
    /// an optional row key) into a <see cref="Domain.Derivation"/> (generated event type
    /// names, a row key that's always present) -- once, here, so <see cref="Generation"/>
    /// never re-consults the document.</summary>
    private Domain.Derivation? BuildDerivation(string owner, Model.Field field, string? defaultRowKeyField)
    {
        switch (field.Derivation)
        {
            case null:
                return null;
            case Model.ToggleDerivation t:
                return new Domain.ToggleDerivation(
                    t.OnEventIds.Select(EventTypeName).ToList(),
                    t.OffEventIds.Select(EventTypeName).ToList(),
                    t.Initial ?? false);
            case Model.CountDerivation c:
                var countKey = ResolveRowKeyField(owner, field.Name, c.RowKeyField, defaultRowKeyField);
                return countKey is null ? null : new Domain.CountDerivation(
                    c.IncrementOnEventIds.Select(EventTypeName).ToList(),
                    (c.DecrementOnEventIds ?? []).Select(EventTypeName).ToList(),
                    countKey);
            case Model.SumDerivation s:
                var sumKey = ResolveRowKeyField(owner, field.Name, s.RowKeyField, defaultRowKeyField);
                return sumKey is null ? null : new Domain.SumDerivation(
                    s.AddOnEventIds.Select(EventTypeName).ToList(),
                    (s.SubtractOnEventIds ?? []).Select(EventTypeName).ToList(),
                    Names.SanitizeName(s.AmountField),
                    sumKey);
            case Model.GroupByDerivation g:
                // subfields recurse through the SAME BuildFields/BuildDerivation path as
                // a read model's own top-level fields, with the SAME defaultRowKeyField --
                // a subfield's count/sum still names which TOP-LEVEL row a contributing
                // event targets (unrelated to groupByField, which only picks the entry
                // WITHIN that row's list), so reusing the read model's own key as the
                // default is exactly as correct here as it is at the top level.
                var subfields = new List<Domain.Field>();
                foreach (var subfield in field.Subfields ?? [])
                {
                    if (subfield.Derivation is Model.ToggleDerivation)
                    {
                        // ToggleDerivation carries no rowKeyField at all (schema-enforced --
                        // it's only ever meaningful same-stream), so there's no way to know
                        // which top-level row a toggle subfield's event should update once
                        // it's nested inside a groupBy field, which is foreign-stream by
                        // construction (that's the whole reason groupBy exists). Reported,
                        // not guessed at -- narrowing scope explicitly beats generating
                        // code that silently updates the wrong row.
                        _report.Error($"{owner}: field \"{field.Name}\" groupBy subfield \"{subfield.Name}\" " +
                            "declares a toggle derivation, which is not supported inside groupBy -- only count/sum subfields are");
                        continue;
                    }
                    subfields.AddRange(BuildFields($"{owner} groupBy subfield", [subfield], defaultRowKeyField, siblings: field.Subfields));
                }
                return new Domain.GroupByDerivation(Names.SanitizeName(g.GroupByField), subfields);
            case Model.ByEventDerivation b:
                return BuildByEvent(owner, field, b);
            case Model.SumOfItemsDerivation sumOfItems:
                // Its subfield is checked against the read model's list in CheckRowsPerListItem.
                return new Domain.SumOfItemsDerivation(Names.SanitizeName(sumOfItems.Subfield));
            default:
                throw new InvalidOperationException($"unhandled field derivation kind: {field.Derivation.GetType().Name}");
        }
    }

    /// <summary>Schema 3.16.0 <c>byEvent</c>: each named event must exist, and each value must suit the
    /// field's own type (text or a date takes a string, a number a number, a bool a boolean), since the
    /// value is written into the field's column as it is.</summary>
    private Domain.ByEventDerivation? BuildByEvent(string owner, Model.Field field, Model.ByEventDerivation derivation)
    {
        var type = FieldTypeFolding.Fold(field);
        var values = new List<KeyValuePair<string, object>>();
        var ok = true;
        foreach (var (eventId, value) in derivation.Values.OrderBy(v => v.Key, StringComparer.Ordinal))
        {
            if (!TryGetEvent(eventId, out _))
            {
                _report.Error($"{owner}: field \"{field.Name}\" byEvent names \"{eventId}\", which is not an event");
                ok = false;
                continue;
            }
            object? literal = (type, value.ValueKind) switch
            {
                ("text" or "date", JsonValueKind.String) => value.GetString()!,
                ("number" or "decimal", JsonValueKind.Number) => value.GetDouble(),
                ("bool", JsonValueKind.True) => true,
                ("bool", JsonValueKind.False) => false,
                _ => null,
            };
            if (literal is null)
            {
                _report.Error($"{owner}: field \"{field.Name}\" byEvent value for \"{eventId}\" is not a {type} value, as the field is");
                ok = false;
                continue;
            }
            values.Add(new(EventTypeName(eventId), literal));
        }
        return ok ? new Domain.ByEventDerivation(values) : null;
    }

    private string? ResolveRowKeyField(string owner, string fieldName, string? explicitRowKeyField, string? defaultRowKeyField)
    {
        var rowKey = explicitRowKeyField ?? defaultRowKeyField;
        if (rowKey is null)
        {
            _report.Error($"{owner}: field \"{fieldName}\" declares a count/sum derivation with no `rowKeyField` " +
                "and no read-model key to default to -- name the payload field on the counted events that identifies this row");
            return null;
        }
        return Names.SanitizeName(rowKey);
    }

    // ---- read models ----

    /// <summary>Attaches each read model to the aggregate owning the events it folds. A
    /// read model spanning several is legitimate — the schema gives them no aggregate
    /// precisely because they're cross-cutting — so it lands on the first (alphabetical)
    /// owner and the span is reported.</summary>
    private void MapReadModels()
    {
        if (_document.ReadModels is null) return;

        foreach (var id in _document.ReadModels.Keys.OrderBy(k => k, StringComparer.Ordinal))
        {
            var rm = _document.ReadModels[id];
            var owners = new HashSet<string>();
            var onEventIds = new List<string>();
            var seedEventIds = new HashSet<string>();
            var seenEventIds = new HashSet<string>();

            // seed: true for an event whose OWN stream is this read model's row
            // (ev.AggregateId is a valid row key for it) -- builtFromEventIds, and a
            // toggle's on/off events (the schema gives toggle no rowKeyField, so it's
            // only ever meaningful same-aggregate). seed: false for a count/sum
            // derivation's events: those live on a DIFFERENT stream (that's the whole
            // reason a roll-up needs declaring), so ev.AggregateId is not this table's
            // key at all -- only the payload's own rowKeyField is.
            void AddOnEvent(string eventId, bool seed)
            {
                if (seenEventIds.Add(eventId)) onEventIds.Add(eventId);
                if (seed) seedEventIds.Add(eventId);
                // the same however the slices are drawn
                if (_eventOwners.TryGetValue(eventId, out var owner) || _eventAggregate.TryGetValue(eventId, out owner))
                    owners.Add(owner);
            }

            foreach (var eventId in rm.BuiltFromEventIds ?? [])
                AddOnEvent(eventId, seed: true);

            foreach (var field in rm.Fields ?? [])
            {
                switch (field.Derivation)
                {
                    case Model.ToggleDerivation t:
                        foreach (var eid in t.OnEventIds) AddOnEvent(eid, seed: true);
                        foreach (var eid in t.OffEventIds) AddOnEvent(eid, seed: true);
                        break;
                    case Model.ByEventDerivation b:
                        // Schema 3.16.0: same-stream, as a toggle is. An unknown id is reported by BuildByEvent.
                        foreach (var eid in b.Values.Keys.Where(e => TryGetEvent(e, out _))) AddOnEvent(eid, seed: true);
                        break;
                    case Model.CountDerivation c:
                        foreach (var eid in c.IncrementOnEventIds) AddOnEvent(eid, seed: false);
                        foreach (var eid in c.DecrementOnEventIds ?? []) AddOnEvent(eid, seed: false);
                        break;
                    case Model.SumDerivation s:
                        foreach (var eid in s.AddOnEventIds) AddOnEvent(eid, seed: false);
                        foreach (var eid in s.SubtractOnEventIds ?? []) AddOnEvent(eid, seed: false);
                        break;
                    case Model.GroupByDerivation:
                        // same seed:false reasoning as count/sum: a groupBy subfield's own
                        // contributing events live on a different stream by construction
                        // (that's the whole reason a grouped rollup needs declaring).
                        foreach (var subfield in field.Subfields ?? [])
                        {
                            switch (subfield.Derivation)
                            {
                                case Model.CountDerivation c:
                                    foreach (var eid in c.IncrementOnEventIds) AddOnEvent(eid, seed: false);
                                    foreach (var eid in c.DecrementOnEventIds ?? []) AddOnEvent(eid, seed: false);
                                    break;
                                case Model.SumDerivation s:
                                    foreach (var eid in s.AddOnEventIds) AddOnEvent(eid, seed: false);
                                    foreach (var eid in s.SubtractOnEventIds ?? []) AddOnEvent(eid, seed: false);
                                    break;
                                // Model.ToggleDerivation: rejected in BuildDerivation with a
                                // mapping error -- nothing to collect here either.
                            }
                        }
                        break;
                }
            }

            if (onEventIds.Count == 0)
            {
                _report.Warn($"read model \"{id}\" lists no builtFromEventIds, so the generated projection would never fire; skipped");
                continue;
            }
            if (seedEventIds.Count == 0)
                _report.Warn($"read model \"{id}\" has no builtFromEventIds or toggle-derived event beyond its count/sum " +
                    "derivations, so nothing seeds its row by aggregate id; a count/sum field written here has no row to " +
                    "land on unless some other event already created one");

            var chosenOwner = owners.Count == 0 ? null : owners.OrderBy(o => o, StringComparer.Ordinal).First();
            if (chosenOwner is null)
            {
                _report.Error($"read model \"{id}\" folds events owned by no aggregate this document defines");
                continue;
            }
            if (owners.Count > 1)
                _report.Warn($"read model \"{id}\" folds events from {owners.Count} aggregates; its projection is generated " +
                    $"under \"{chosenOwner}\" but listens to all of them, which is what a cross-cutting read model means");

            var (key, keyNote) = ReadModelKey(id, rm, chosenOwner);
            if (keyNote is not null) _report.Warn(keyNote);
            CheckReadModelPii(id, rm, seedEventIds, key);

            var readModel = new Domain.ReadModel
            {
                Collection = Names.SanitizeName(CollectionName(rm.Name, id)), Key = key, RequiredRole = rm.RequiredRole,
                RowKeyField = rm.RowKeyField?.Select(Names.SanitizeName).ToList(),
                RowsPerListItem = rm.RowsPerListItem is { } perItem
                    ? new Domain.ReadModelRowsPerListItem(Names.SanitizeName(perItem.ListField), Names.SanitizeName(perItem.GroupBy))
                    : null,
                SelfAccess = rm.SelfAccess is { } selfAccess
                    ? new Domain.ReadModelSelfAccess(Names.SanitizeName(selfAccess.SubjectField), selfAccess.Param)
                    : null,
                Public = PublicOf(id, rm),
            };
            readModel.Fields.AddRange(BuildFields($"read model \"{id}\"", rm.Fields ?? [], defaultRowKeyField: key));
            readModel.On.AddRange(onEventIds.Select(EventTypeName));
            readModel.SeedOn.AddRange(onEventIds.Where(seedEventIds.Contains).Select(EventTypeName));
            // Schema 3.9.0: an event that removes the row it targets. "Targets" is the seed rule
            // (the event's own stream id is the row key), so it must be one of this read
            // model's builtFromEventIds, and not also a count/sum event here, whose row is a
            // different one.
            foreach (var eventId in rm.RemovedByEventIds ?? [])
            {
                if (!(rm.BuiltFromEventIds ?? []).Contains(eventId))
                {
                    _report.Error($"read model \"{id}\" removedByEventIds names \"{eventId}\", which is not in its builtFromEventIds -- " +
                        "a removal targets the row the event's own stream keys, as a seed event does");
                    continue;
                }
                var typeName = EventTypeName(eventId);
                if (readModel.Fields.Any(fl => fl.Derivation is Domain.CountDerivation c && (c.IncrementOnEvents.Contains(typeName) || c.DecrementOnEvents.Contains(typeName))
                    || fl.Derivation is Domain.SumDerivation s && (s.AddOnEvents.Contains(typeName) || s.SubtractOnEvents.Contains(typeName))))
                {
                    _report.Error($"read model \"{id}\" removedByEventIds names \"{eventId}\", which also drives a count/sum here -- " +
                        "one event cannot both remove its own row and update another");
                    continue;
                }
                readModel.RemovedOn.Add(typeName);
            }
            foreach (var scopeDef in rm.Scopes ?? [])
            {
                var viaCollection = ResolveReadModelCollection(scopeDef.Via.ReadModelId);
                if (viaCollection is null)
                {
                    _report.Error($"read model \"{id}\" scope on param \"{scopeDef.Param}\" references " +
                        $"read model \"{scopeDef.Via.ReadModelId}\", which does not exist");
                    continue;
                }
                readModel.Scopes.Add(new Domain.ReadModelScope(
                    scopeDef.Param, viaCollection,
                    Names.SanitizeName(scopeDef.Via.MatchParamTo),
                    Names.SanitizeName(scopeDef.Via.SelectField),
                    Names.SanitizeName(scopeDef.Via.FilterLocalField),
                    scopeDef.GrantsAccess == true));
            }
            foreach (var filterDef in rm.Filters ?? [])
            {
                // The schema's own allOf/if/then already requires `presets` whenever
                // `kind` is "dateRange" (the only kind that exists) and closes both to
                // fixed enums -- unreachable via a real, schema-validated document. This
                // guard exists for a Document built directly (a defensive unit test, or
                // any future non-JSON front-end), the same belt-and-suspenders posture
                // ResolveRowKeyField already takes for count/sum's own optional field.
                if (filterDef.Kind == "match")
                {
                    if (MapMatchFilter(id, readModel, filterDef) is { } match)
                        readModel.Filters.Add(match);
                    continue;
                }
                if (filterDef.Kind != "dateRange")
                {
                    _report.Error($"read model \"{id}\" filter on param \"{filterDef.Param}\" declares unsupported kind " +
                        $"\"{filterDef.Kind}\" -- only \"dateRange\" and \"match\" are supported");
                    continue;
                }
                if (filterDef.Presets is not { Count: > 0 })
                {
                    _report.Error($"read model \"{id}\" filter on param \"{filterDef.Param}\" (kind dateRange) declares no " +
                        "presets -- name at least one of last7Days/lastCalendarMonth/custom");
                    continue;
                }
                readModel.Filters.Add(new Domain.ReadModelFilter(
                    filterDef.Param, Names.SanitizeName(filterDef.Field), filterDef.Kind, filterDef.Presets));
            }
            // A pii column holds non-deterministic ciphertext, so a SQL comparison
            // against it can never match: a scope or range filter on one is a modelling
            // error, not something to discover as an always-empty result at query time.
            var piiColumns = readModel.Fields.Where(f => f.Pii).Select(f => f.Name).ToHashSet(StringComparer.Ordinal);
            foreach (var scope in readModel.Scopes.Where(sc => piiColumns.Contains(sc.FilterLocalField)))
                _report.Error($"read model \"{id}\" scope on param \"{scope.Param}\" filters on pii field \"{scope.FilterLocalField}\" -- " +
                    "an encrypted column cannot be compared in SQL");
            foreach (var filter in readModel.Filters.Where(fl => !fl.IsMatch && piiColumns.Contains(fl.Field)))
                _report.Error($"read model \"{id}\" filter on param \"{filter.Param}\" ranges over pii field \"{filter.Field}\" -- " +
                    "an encrypted column cannot be compared in SQL");
            CheckReadAccess(id, readModel, piiColumns);
            if (rm.RowKeyField is not null)
                CheckRowKeyField(id, rm, seedEventIds.Concat(rm.RemovedByEventIds ?? []).Distinct(), readModel);
            CheckRowsPerListItem(id, rm, seedEventIds, readModel);
            if (readModel.RemovedOn.Count > 0 && Generation.GenerationSupport.IndexedMatchFilters(readModel).Any())
                _report.Error($"read model \"{id}\" declares removedByEventIds and a search-indexed pii match filter -- " +
                    "removing a row does not yet remove its search-index entries, so this is refused rather than left stale");
            GetOrCreateDomain(chosenOwner).ReadModels.Add(readModel);
        }
    }

    /// <summary>Schema 3.2.0/3.8.0 access declarations that could not be applied as written. Each
    /// is an error rather than a warning: a rule about who may read what that silently does
    /// something else is worse than no generated code at all.</summary>
    private void CheckReadAccess(string id, Domain.ReadModel readModel, HashSet<string> piiColumns)
    {
        var columns = readModel.Fields.Select(f => f.Name).ToHashSet(StringComparer.Ordinal);
        var filterParams = readModel.Filters.Select(f => f.Param).ToHashSet(StringComparer.Ordinal);
        if (readModel.SelfAccess is { } selfAccess)
        {
            if (!columns.Contains(selfAccess.SubjectField))
                _report.Error($"read model \"{id}\" selfAccess.subjectField \"{selfAccess.SubjectField}\" is not one of its fields");
            else if (piiColumns.Contains(selfAccess.SubjectField))
                _report.Error($"read model \"{id}\" selfAccess.subjectField \"{selfAccess.SubjectField}\" is pii -- " +
                    "an encrypted column cannot be compared in SQL");
            if (selfAccess.Param is { } param && (filterParams.Contains(param) || readModel.Scopes.Any(s => s.Param == param)))
                _report.Error($"read model \"{id}\" selfAccess.param \"{param}\" is also a filter or scope param -- " +
                    "one param cannot both name the caller and take a value from the request");
        }
        foreach (var grant in readModel.Scopes.Where(s => s.GrantsAccess))
            if (filterParams.Contains(grant.Param))
                _report.Error($"read model \"{id}\" granting scope param \"{grant.Param}\" is also a filter param");
    }

    private static readonly HashSet<string> MatchModes = ["exact", "prefix", "contains"];
    private static readonly HashSet<string> MatchNormalizers = ["none", "caseFold", "email", "phone", "personName"];

    /// <summary>A schema 3.1.0 <c>match</c> filter. The schema can't resolve that the field
    /// exists or check its type (its own design notes leave those to generators), so they
    /// are checked here. For a pii field the technique follows data minimisation:
    /// <c>contains</c> needs a readable-at-rest index, so it is allowed but warned about.
    /// <c>exact</c>/<c>prefix</c> use keyed hashes from the key service; <c>prefix</c>
    /// must declare <c>minPrefixLength</c> and is warned about, because stored prefix hashes
    /// let anyone with <c>hmac</c> access enumerate a value.</summary>
    private Domain.ReadModelFilter? MapMatchFilter(string id, Domain.ReadModel readModel, ReadModelFilterDef def)
    {
        var owner = $"read model \"{id}\" match filter on param \"{def.Param}\"";
        var fieldName = Names.SanitizeName(def.Field);
        var field = readModel.Fields.FirstOrDefault(f => f.Name == fieldName);
        if (field is null)
        {
            _report.Error($"{owner} names field \"{def.Field}\", which the read model does not declare");
            return null;
        }
        if (def.Mode is null || !MatchModes.Contains(def.Mode))
        {
            _report.Error($"{owner} needs mode exact, prefix or contains (got \"{def.Mode}\")");
            return null;
        }
        var normalize = def.Normalize ?? "caseFold";
        if (!MatchNormalizers.Contains(normalize))
        {
            _report.Error($"{owner} declares unknown normalize \"{normalize}\"");
            return null;
        }
        if (def.MinPrefixLength is not null && def.Mode != "prefix")
        {
            _report.Error($"{owner} declares minPrefixLength, which only applies to mode prefix");
            return null;
        }
        if (field.Derivation is not null)
        {
            _report.Error($"{owner} targets derived field \"{field.Name}\"; only a plain copied field can be searched");
            return null;
        }
        if (field.Type != "text")
        {
            // The schema allows exact on any type; this generator supports text only so far.
            _report.Error($"{owner} targets \"{field.Name}\", a {field.Type} field; match is supported on text fields only");
            return null;
        }
        if (field.Pii && def.Mode == "prefix")
        {
            if (def.MinPrefixLength is null)
            {
                // The schema has no default, and a hashed prefix index stores one hash per
                // prefix length from here up: a short floor makes each value cheap to enumerate.
                _report.Error($"{owner}: prefix on pii field \"{field.Name}\" must declare minPrefixLength " +
                    "(the shortest prefix whose keyed hash is stored)");
                return null;
            }
            var sibling = readModel.Filters.FirstOrDefault(f => f.IsMatch && f.Field == field.Name && f.Mode == "prefix"
                && f.Normalize == normalize && f.MinPrefixLength != def.MinPrefixLength);
            if (sibling is not null)
            {
                _report.Error($"{owner}: another prefix filter (\"{sibling.Param}\") on pii field \"{field.Name}\" with normalize " +
                    $"\"{normalize}\" declares a different minPrefixLength; they share one hashed index, so they must agree");
                return null;
            }
            _report.Warn($"{owner}: prefix on pii field \"{field.Name}\" stores a keyed hash of every prefix of at least " +
                $"{def.MinPrefixLength} characters. Anyone who can call the key service's hmac endpoint can confirm a guessed " +
                "prefix and extend it one character at a time, so this is only as private as access to that endpoint.");
        }
        if (field.Pii && def.Mode == "contains")
            _report.Warn($"{owner}: contains on pii field \"{field.Name}\" keeps a normalized PLAINTEXT index at rest " +
                "(search.db). It is deleted from on erasure and must be excluded from backups.");
        return new Domain.ReadModelFilter(def.Param, field.Name, "match", [], def.Mode, normalize, def.MinPrefixLength);
    }

    /// <summary>A projection copies a plain column from any same-named field on a seed
    /// event's payload, and after the decider generator's PII work that payload carries a
    /// <c>{"$pii":…}</c> envelope for a pii field, not a scalar. So a read-model field's
    /// own <c>pii</c> flag must agree with every contributing event field it is copied
    /// from, in both directions -- an error, never inferred:
    /// the document has to say what the generated code does. The key column is exempt
    /// (written from <c>ev.AggregateId</c>, never the payload). A derived field is never
    /// copied, so it can't itself be pii, and the payload fields a derivation reads as
    /// plaintext (row key, amount, group key) can't be pii on the events it folds.</summary>
    /// <summary>Schema 3.14.0: a row named by a field of the event, so every event that seeds,
    /// updates or removes a row must carry that field, always, as plain text: an event without it
    /// would have no row to land on. A search index keys its entries by stream, so the two are
    /// refused together rather than left to disagree.</summary>
    private void CheckRowKeyField(string id, ReadModelDef rm, IEnumerable<string> eventIds, Domain.ReadModel readModel)
    {
        var owner = $"read model \"{id}\"";
        var ids = eventIds.OrderBy(e => e, StringComparer.Ordinal).ToList();
        foreach (var (name, eventId) in rm.RowKeyField!.SelectMany(name => ids.Select(eventId => (name, eventId))))
        {
            if (!TryGetEvent(eventId, out var ev)) continue;
            var field = ev.Fields?.FirstOrDefault(f => Names.SanitizeName(f.Name) == Names.SanitizeName(name));
            if (field is null)
                _report.Error($"{owner}: rowKeyField \"{name}\" is not carried by event \"{eventId}\", so it would name no row");
            else if (field.Optional == true)
                _report.Error($"{owner}: rowKeyField \"{name}\" is optional on event \"{eventId}\"; it must always name a row");
            else if (field.Pii == true || FieldTypeFolding.Fold(field) != "text")
                _report.Error($"{owner}: rowKeyField \"{name}\" on event \"{eventId}\" must be plain text, as a row key is");
        }
        if (rm.RowKeyField!.Count > 1) CheckJoinedRowKey(owner, rm, ids);
        CheckSharedRows(owner, rm, ids);
        if (Generation.GenerationSupport.IndexedMatchFilters(readModel).Any() || Generation.GenerationSupport.HashedMatchFilters(readModel).Any())
            _report.Error($"{owner} declares rowKeyField and a search-indexed pii match filter -- the search and hashed indexes key " +
                "their entries by stream, so this is refused rather than left to disagree");
    }

    /// <summary>Schema 6.10.0: a row named without the id of the stream an event is on can be written by two streams, so
    /// the document says why. One written before 6.10.0 was never asked, and is only warned.</summary>
    private void CheckSharedRows(string owner, ReadModelDef rm, IReadOnlyList<string> eventIds)
    {
        var events = eventIds.Select(id => (Id: id, Own: TryGetEvent(id, out var ev) ? IdField(ev.Fields) : null)).ToList();
        var shared = events
            .Where(e => e.Own is not null && !rm.RowKeyField!.Contains(e.Own))
            .Select(e => $"{e.Id} (recorded under \"{e.Own}\")").ToList();
        if (shared.Count > 0 && string.IsNullOrEmpty(rm.RowsSharedBecause))
        {
            var problem = $"{owner} names its rows by {string.Join(" and ", rm.RowKeyField!.Select(f => $"\"{f}\""))}, which leaves out the id " +
                $"of the record behind {string.Join(", ", shared)}: a second record carrying the same value writes over the first one's " +
                "row. Add that id to rowKeyField, or, if one row is meant for both, or no two can carry the same value, say why in rowsSharedBecause";
            if (WrittenFor(6, 10)) _report.Error(problem);
            else _report.Warn(problem);
        }
        else if (shared.Count == 0 && events.All(e => e.Own is not null) && !string.IsNullOrEmpty(rm.RowsSharedBecause))
            _report.Error($"{owner} says why its rows are shared, but rowKeyField holds the id of every event's own record, so none is: " +
                "take rowsSharedBecause out");
    }

    /// <summary>The document says it was written for this schema version or a later one. One that says nothing readable was not.</summary>
    private bool WrittenFor(int major, int minor) =>
        _document.EventModelingSchemaVersion?.Split('.') is [var a, var b, ..] && long.TryParse(a, out var x) && long.TryParse(b, out var y)
        && (x > major || (x == major && y >= minor));

    /// <summary>Schema 6.7.0: the joined key of several fields is made by the read model, so it needs a field of its own to
    /// hold it, and nothing that finds a row by one field of an event can find it.</summary>
    private void CheckJoinedRowKey(string owner, ReadModelDef rm, IReadOnlyList<string> eventIds)
    {
        var fields = rm.Fields ?? [];
        if (fields.FirstOrDefault(f => f.IdAttribute == true) is not { } key)
        {
            _report.Error($"{owner}: rowKeyField lists several fields, so mark the field that holds them joined with idAttribute: true");
            return;
        }
        if (FieldTypeFolding.Fold(key) != "text" || key.Pii == true)
            _report.Error($"{owner}: \"{key.Name}\" holds the joined row key, so it must be a single string");
        if (rm.RowKeyField!.Contains(key.Name))
            _report.Error($"{owner}: \"{key.Name}\" can't be both the joined row key and one of the fields joined");
        else
            foreach (var eventId in eventIds)
                if (TryGetEvent(eventId, out var ev) && ev.Fields?.Any(f => f.Name == key.Name) == true)
                    _report.Error($"{owner}: \"{key.Name}\" holds the joined row key, but event \"{eventId}\" carries a field of that name, which would be lost");
        foreach (var field in fields)
            if (field.Derivation is Model.CountDerivation or Model.SumDerivation or Model.GroupByDerivation)
                _report.Error($"{owner}: field \"{field.Name}\" is a {field.Derivation.Kind}, which finds its row by one field of an event: not with a rowKeyField of several");
    }

    /// <summary>Schema 3.16.0 <c>rowsPerListItem</c>: each row is a group of a stream's list items, so
    /// the list must be a list of items the read model declares and its events carry, and the group a
    /// plain-text subfield of the items that is also a field of the row. What the generated projection
    /// doesn't do with it is refused rather than half done: count/sum/groupBy rollups (they key rows by
    /// stream or event field), pii (its rows are copies the erasure path doesn't know), a search index
    /// (keyed by stream), and rowKeyField. <c>sumOfItems</c> needs it, and a numeric subfield.</summary>
    private void CheckRowsPerListItem(string id, ReadModelDef rm, IReadOnlyCollection<string> seedEventIds, Domain.ReadModel readModel)
    {
        var owner = $"read model \"{id}\"";
        var fields = rm.Fields ?? [];
        var perItem = rm.RowsPerListItem;
        if (perItem is null)
        {
            foreach (var field in fields.Where(f => f.Derivation is Model.SumOfItemsDerivation))
                _report.Error($"{owner}: field \"{field.Name}\" declares sumOfItems, which sums a row's items and needs readModel.rowsPerListItem");
            return;
        }

        if (rm.RowKeyField is not null)
            _report.Error($"{owner} declares rowsPerListItem and rowKeyField -- a row is either a group of a stream's items or named by an event field, not both");
        foreach (var field in fields)
        {
            if (field.Derivation is Model.CountDerivation or Model.SumDerivation or Model.GroupByDerivation)
                _report.Error($"{owner} declares rowsPerListItem, so field \"{field.Name}\"'s {field.Derivation.Kind} derivation is not supported -- its rows are groups of a stream's items, not rows a rollup can key");
            if (field.Pii == true || (field.Subfields ?? []).Any(sub => sub.Pii == true))
                _report.Error($"{owner} declares rowsPerListItem and pii field \"{field.Name}\" -- not supported yet: its rows are copies the erasure path doesn't know");
        }
        if (Generation.GenerationSupport.IndexedMatchFilters(readModel).Any() || Generation.GenerationSupport.HashedMatchFilters(readModel).Any())
            _report.Error($"{owner} declares rowsPerListItem and a search-indexed match filter -- the indexes key their entries by stream");

        var list = fields.FirstOrDefault(f => f.Name == perItem.ListField);
        if (list is null)
        {
            _report.Error($"{owner}: rowsPerListItem.listField \"{perItem.ListField}\" is not a field of the read model");
            return;
        }
        if (list.Cardinality != "list" || list.Subfields is not { Count: > 0 })
        {
            _report.Error($"{owner}: rowsPerListItem.listField \"{perItem.ListField}\" must be a list field with subfields, the items it groups");
            return;
        }
        if (!seedEventIds.Any(eventId => TryGetEvent(eventId, out var ev) && ev.Fields?.Any(f => f.Name == perItem.ListField && f.Cardinality == "list") == true))
            _report.Error($"{owner}: rowsPerListItem.listField \"{perItem.ListField}\" is carried as a list by no event it is built from, so it would have no rows");

        var groupSubfield = list.Subfields.FirstOrDefault(f => f.Name == perItem.GroupBy);
        if (groupSubfield is null)
            _report.Error($"{owner}: rowsPerListItem.groupBy \"{perItem.GroupBy}\" is not a subfield of \"{perItem.ListField}\"");
        else if (groupSubfield.Pii == true || FieldTypeFolding.Fold(groupSubfield) != "text")
            _report.Error($"{owner}: rowsPerListItem.groupBy \"{perItem.GroupBy}\" must be plain text, as a row's group is");
        var groupField = fields.FirstOrDefault(f => f.Name == perItem.GroupBy);
        if (groupField is null)
            _report.Error($"{owner}: rowsPerListItem.groupBy \"{perItem.GroupBy}\" must also be a field of the read model, to hold each row's group");
        else if (groupField.Derivation is not null || groupField.Cardinality == "list" || FieldTypeFolding.Fold(groupField) != "text")
            _report.Error($"{owner}: field \"{perItem.GroupBy}\" holds each row's group (rowsPerListItem.groupBy), so it must be plain, underived text");

        foreach (var field in fields)
        {
            if (field.Derivation is not Model.SumOfItemsDerivation sum) continue;
            var sub = list.Subfields.FirstOrDefault(f => f.Name == sum.Subfield);
            if (sub is null)
                _report.Error($"{owner}: field \"{field.Name}\" sumOfItems subfield \"{sum.Subfield}\" is not a subfield of \"{perItem.ListField}\"");
            else if (FieldTypeFolding.Fold(sub) is not ("number" or "decimal"))
                _report.Error($"{owner}: field \"{field.Name}\" sumOfItems subfield \"{sum.Subfield}\" must be a number to be summed");
            if (FieldTypeFolding.Fold(field) is not ("number" or "decimal"))
                _report.Error($"{owner}: field \"{field.Name}\" declares sumOfItems, so it must be a number");
        }
    }

    /// <summary><c>readModel.public</c> (schema 6.3.0), refusing what would open more than the document meant:
    /// a public read model that also narrows who may read it, or that holds personal data.</summary>
    private bool PublicOf(string id, ReadModelDef rm)
    {
        if (rm.Public != true) return false;
        if (rm.RequiredRole is { Count: > 0 } || rm.SelfAccess is not null)
        {
            _report.Error($"read model \"{id}\": public cannot be combined with requiredRole or selfAccess");
            return false;
        }
        if ((rm.Fields ?? []).FirstOrDefault(f => f.Pii == true) is { } personal)
        {
            _report.Error($"read model \"{id}\": public, but field \"{personal.Name}\" is personal data: a public read model may hold none");
            return false;
        }
        return true;
    }

    private void CheckReadModelPii(string id, ReadModelDef rm, IReadOnlyCollection<string> seedEventIds, string key)
    {
        var owner = $"read model \"{id}\"";

        bool? EventFieldPii(string eventId, string fieldName)
        {
            if (!TryGetEvent(eventId, out var ev)) return null;
            var match = ev.Fields?.FirstOrDefault(f => Names.SanitizeName(f.Name) == Names.SanitizeName(fieldName));
            return match is null ? null : match.Pii == true;
        }

        void RequirePlainRef(string field, string role, string refField, IEnumerable<string> eventIds)
        {
            foreach (var eventId in eventIds.Distinct().OrderBy(e => e, StringComparer.Ordinal))
                if (EventFieldPii(eventId, refField) == true)
                    _report.Error($"{owner}: field \"{field}\"'s {role} \"{refField}\" is pii on event \"{eventId}\" -- " +
                        "a derivation reads it as plaintext, which an encrypted value is not");
        }

        void CheckDerivationRefs(string field, Model.FieldDerivation derivation)
        {
            switch (derivation)
            {
                case Model.CountDerivation c:
                    RequirePlainRef(field, "rowKeyField", c.RowKeyField ?? key, c.IncrementOnEventIds.Concat(c.DecrementOnEventIds ?? []));
                    break;
                case Model.SumDerivation s:
                    var events = s.AddOnEventIds.Concat(s.SubtractOnEventIds ?? []).ToList();
                    RequirePlainRef(field, "rowKeyField", s.RowKeyField ?? key, events);
                    RequirePlainRef(field, "amountField", s.AmountField, events);
                    break;
            }
        }

        foreach (var field in rm.Fields ?? [])
        {
            if (field.Derivation is not null)
            {
                if (field.Pii == true)
                    _report.Error($"{owner}: field \"{field.Name}\" is pii but derived ({field.Derivation.Kind}) -- " +
                        "a derived value is computed, never copied from a payload, so there is nothing to encrypt; drop pii");
                CheckDerivationRefs(field.Name, field.Derivation);
                if (field.Derivation is Model.GroupByDerivation g)
                    foreach (var sub in field.Subfields ?? [])
                    {
                        if (sub.Derivation is null) continue;
                        CheckDerivationRefs($"{field.Name}.{sub.Name}", sub.Derivation);
                        var subEvents = sub.Derivation switch
                        {
                            Model.CountDerivation c => c.IncrementOnEventIds.Concat(c.DecrementOnEventIds ?? []),
                            Model.SumDerivation s => s.AddOnEventIds.Concat(s.SubtractOnEventIds ?? []),
                            _ => [],
                        };
                        RequirePlainRef(field.Name, "groupByField", g.GroupByField, subEvents);
                    }
                continue;
            }

            if (Names.SanitizeName(field.Name) == key) continue;

            var readModelPii = field.Pii == true;
            foreach (var eventId in seedEventIds.OrderBy(e => e, StringComparer.Ordinal))
            {
                var eventPii = EventFieldPii(eventId, field.Name);
                if (eventPii is null || eventPii == readModelPii) continue;
                _report.Error(readModelPii
                    ? $"{owner}: field \"{field.Name}\" is pii, but event \"{eventId}\" carries it as plaintext -- " +
                      "mark the event field pii too, or drop pii here"
                    : $"{owner}: field \"{field.Name}\" is not pii, but event \"{eventId}\" carries it as pii -- " +
                      "mark it pii (with a piiSubject) or drop the column");
            }
        }
    }

    /// <summary>Picks the row key. <c>idAttribute</c> names the field carrying identity
    /// — exactly what the projection keys on — falling back to the aggregate id.</summary>
    private static (string Key, string? Note) ReadModelKey(string id, ReadModelDef rm, string owner)
    {
        foreach (var field in rm.Fields ?? [])
            if (field.IdAttribute == true)
                return (Names.SanitizeName(field.Name), null);

        var fallback = owner + "Id";
        return (fallback, $"read model \"{id}\" marks no field with idAttribute; keying rows on \"{fallback}\" (the aggregate id)");
    }

    private static string CollectionName(string name, string id) => Names.LowerFirst(Names.TypeName(name, id));

    /// <summary>Recomputes the physical collection name a read model id would map onto
    /// -- deterministic from that id's own <c>name</c>, so this works for ANY read
    /// model id in the document regardless of whether it's been mapped yet.</summary>
    private string? ResolveReadModelCollection(string readModelId)
    {
        if (_document.ReadModels is null || !_document.ReadModels.TryGetValue(readModelId, out var rm)) return null;
        return Names.SanitizeName(CollectionName(rm.Name, readModelId));
    }

    /// <summary>Resolves a command's <c>fieldGatedRole</c> (schema 2.5.0): the payload
    /// field name is passed through unsanitized -- it is compared against the raw wire
    /// JSON's own property name at runtime, not turned into a code identifier or SQL
    /// column the way a read-model field is. <c>value</c>'s <see cref="JsonValueKind"/>
    /// is checked defensively even though the schema's own <c>oneOf</c> already restricts
    /// it to string/boolean/number -- same posture as <see cref="ResolveReadModelCollection"/>'s
    /// sibling <c>dateRange</c> filter guard, for a <see cref="Document"/> built directly
    /// in C# rather than parsed from JSON.</summary>
    private Domain.FieldGatedRolePolicy? BuildFieldGatedRole(string commandId, CommandFieldGatedRoleDef? def)
    {
        if (def is null) return null;

        Domain.FieldGatedRoleValue? value = def.Value.ValueKind switch
        {
            JsonValueKind.String => new Domain.StringFieldValue(def.Value.GetString()!),
            JsonValueKind.True or JsonValueKind.False => new Domain.BoolFieldValue(def.Value.GetBoolean()),
            JsonValueKind.Number => new Domain.NumberFieldValue(def.Value.GetDouble()),
            _ => null,
        };
        if (value is null)
        {
            _report.Error($"command \"{commandId}\"'s fieldGatedRole.value must be a string, boolean, or number, " +
                $"found {def.Value.ValueKind}");
            return null;
        }
        return new Domain.FieldGatedRolePolicy(def.Field, value, def.RequiredRole);
    }

    /// <summary>Resolves a command's <c>requiredOwnership</c> (schema 2.5.0), same
    /// via-resolution posture as <see cref="ResolveReadModelCollection"/>'s existing
    /// <c>readModel.scopes</c> mapping.</summary>
    private Domain.OwnershipPolicy? BuildOwnership(string commandId, CommandOwnershipDef? def)
    {
        if (def?.Via is null) return null;

        var viaCollection = ResolveReadModelCollection(def.Via.ReadModelId);
        if (viaCollection is null)
        {
            _report.Error($"command \"{commandId}\"'s requiredOwnership references read model " +
                $"\"{def.Via.ReadModelId}\", which does not exist");
            return null;
        }
        return new Domain.OwnershipPolicy(
            def.BypassRoles ?? [], viaCollection,
            Names.SanitizeName(def.Via.KeyField), Names.SanitizeName(def.Via.OwnerField));
    }

    /// <summary>Resolves the document's <c>dataSubjects.erasure</c> (schema 3.2.0, 3.7.1): who may request a subject's
    /// erasure. Its <c>via</c> is the same lookup as <see cref="BuildOwnership"/>'s, resolved the same way.</summary>
    private Domain.ErasureRequestPolicy? BuildErasureRequest(IReadOnlyList<Domain.Domain> domains)
    {
        if (_document.DataSubjects?.Erasure is not { } def) return null;

        Domain.OwnershipPolicy? via = null;
        if (def.Via is { } v)
        {
            var viaCollection = ResolveReadModelCollection(v.ReadModelId);
            if (viaCollection is null)
            {
                _report.Error($"dataSubjects.erasure.via references read model \"{v.ReadModelId}\", which does not exist");
                return null;
            }
            via = new Domain.OwnershipPolicy([], viaCollection, Names.SanitizeName(v.KeyField), Names.SanitizeName(v.OwnerField));
        }

        // The dataSubject aggregate is registered only for a document holding personal data.
        var hasPii = domains.Any(d => Generation.GenerationSupport.CollectEventFields(d).Item1.Any(f => f.Pii)
            || d.ReadModels.Any(rm => rm.Fields.Any(f => f.Pii)));
        if (!hasPii)
            _report.Warn("dataSubjects.erasure is declared but no field is marked pii, so there is no data subject to erase");

        return new Domain.ErasureRequestPolicy(def.Self == true, def.Roles ?? [], via);
    }

    /// <summary>Schema 3.15.0: ownership the aggregate decides from its own state. The field is checked
    /// against the aggregate's state with the refusals (<see cref="CheckRefusals"/>).</summary>
    private static Domain.StateOwnership? BuildStateOwnership(string aggregate, string commandName, CommandOwnershipDef? def) =>
        def?.StateField is not { } field ? null
            : new Domain.StateOwnership(Names.SanitizeName(field), def.Message ?? $"only this {Names.Words(aggregate)}'s own {field} may {commandName}");

    /// <summary>Resolves a command's <c>scope</c> (schema 2.5.0) -- two independent
    /// via-resolutions, same posture as <see cref="BuildOwnership"/>.</summary>
    private Domain.ScopePolicy? BuildScope(string commandId, CommandScopeDef? def)
    {
        if (def is null) return null;

        var resolveCollection = ResolveReadModelCollection(def.ResolveVia.ReadModelId);
        if (resolveCollection is null)
        {
            _report.Error($"command \"{commandId}\"'s scope.resolveVia references read model " +
                $"\"{def.ResolveVia.ReadModelId}\", which does not exist");
            return null;
        }
        var memberOfCollection = ResolveReadModelCollection(def.MemberOfVia.ReadModelId);
        if (memberOfCollection is null)
        {
            _report.Error($"command \"{commandId}\"'s scope.memberOfVia references read model " +
                $"\"{def.MemberOfVia.ReadModelId}\", which does not exist");
            return null;
        }
        return new Domain.ScopePolicy(
            def.BypassRoles ?? [],
            resolveCollection, Names.SanitizeName(def.ResolveVia.KeyField), Names.SanitizeName(def.ResolveVia.SelectField),
            memberOfCollection, Names.SanitizeName(def.MemberOfVia.MatchField), Names.SanitizeName(def.MemberOfVia.ActorField),
            def.Message);
    }

    // ---- helpers ----

    private bool TryGetCommand(string id, out CommandDef cmd)
    {
        cmd = null!;
        if (_document.Commands is null || !_document.Commands.TryGetValue(id, out var found)) return false;
        cmd = found;
        return true;
    }

    private bool TryGetEvent(string id, out EventDef ev)
    {
        ev = null!;
        if (_document.Events is null || !_document.Events.TryGetValue(id, out var found)) return false;
        ev = found;
        return true;
    }

    private string EventTypeName(string id) =>
        TryGetEvent(id, out var ev) ? Names.TypeName(ev.Name, id) : Names.TypeName(null, id);

    private string CommandName(string id) =>
        TryGetCommand(id, out var cmd) ? Names.TypeName(cmd.Name, id) : Names.TypeName(null, id);

    /// <summary>Folds one scenario's `given` sequence IN ORDER, tracking the
    /// aggregate's synthesized `Exists` exactly as the generated decider's `Evolve`
    /// will: a `given` event on THIS slice's own aggregate stream sets `Exists` to
    /// `false` when it's marked <c>endsStream</c>, `true` otherwise; a foreign-aggregate
    /// `given` event is not evidence either way and leaves `Exists` untouched. The
    /// scenario's own history nets to whichever value the LAST own-stream event left
    /// behind -- an empty `given`, or one made entirely of foreign events, nets to the
    /// initial `false`.
    ///
    /// This replaces the earlier "any own-stream event disqualifies create" scan: a
    /// re-assign-after-unassign scenario's `given` legitimately contains an own-stream
    /// event (the original assign) yet nets back to "doesn't exist," and must count as
    /// create evidence, not update evidence.</summary>
    private bool ScenarioNetExists(Scenario scenario, string aggregate)
    {
        var exists = false;
        foreach (var given in scenario.Given)
        {
            if (!_eventOwners.TryGetValue(given.EventId, out var owner) || owner != aggregate) continue;
            if (given.Stream is not null) continue; // on another stream (schema 6.6.0)
            exists = !_endsStreamEvents.Contains(given.EventId);
        }
        return exists;
    }

    /// <summary>A scenario is evidence this command opens a fresh stream when its
    /// `given` sequence nets to `Exists == false` (see <see cref="ScenarioNetExists"/>).
    /// Where no scenario qualifies, there's no create evidence. Shared by both a
    /// directly-invoked command (<see cref="MapStateChange"/>) and an automation's
    /// dispatched command (<see cref="MapAutomation"/>) -- both slice kinds carry the
    /// same `given`-bearing scenarios.</summary>
    private bool HasCreateEvidence(Slice slice, string aggregate) =>
        slice.Scenarios.OfType<StateChangeScenario>().Any(s => !ScenarioNetExists(s, aggregate));

    /// <summary>The mirror of <see cref="HasCreateEvidence"/>: a scenario is evidence
    /// this command can run against an ALREADY-existing stream when its `given`
    /// sequence nets to `Exists == true`. A command with BOTH kinds of evidence is a
    /// genuine upsert (see <see cref="MapStateChange"/>) -- it isn't strictly
    /// create-only or strictly update-only, so neither guard applies.</summary>
    private bool HasUpdateEvidence(Slice slice, string aggregate) =>
        slice.Scenarios.OfType<StateChangeScenario>().Any(s => ScenarioNetExists(s, aggregate));

    /// <summary>A create may begin its stream again after an <c>endsStream</c> event only
    /// when one of its slice's scenarios does exactly that: its `given` ends the stream
    /// (an own-stream endsStream event, netting to not-exists) and the command still
    /// succeeds -- a re-assign after an unassign. Error scenarios are not evidence. With no
    /// such scenario the end is final: the generated create refuses an ended stream, so a
    /// deleted item's id can never be used again.</summary>
    private bool HasBeginAgainEvidence(Slice slice, string aggregate) =>
        slice.Scenarios.OfType<StateChangeScenario>().Any(s =>
            !ScenarioNetExists(s, aggregate)
            && s.Given.Any(g => _endsStreamEvents.Contains(g.EventId)
                && _eventOwners.TryGetValue(g.EventId, out var owner) && owner == aggregate));

    // ---- lossy notes ----

    private void NotePii()
    {
        var flagged = new List<string>();
        void Walk(string owner, IReadOnlyList<Model.Field>? fields)
        {
            void Recurse(string prefix, IReadOnlyList<Model.Field>? fs)
            {
                if (fs is null) return;
                foreach (var f in fs)
                {
                    if (f.Pii == true) flagged.Add($"{owner}.{prefix}{f.Name}");
                    Recurse($"{prefix}{f.Name}.", f.Subfields);
                }
            }
            Recurse("", fields);
        }

        // Event fields are no longer lossy: the decider generator types them Pii<T> and
        // emits a PiiProtector, so they are encrypted before append. Command fields never
        // persist (they arrive as plaintext and become event fields). What is still only
        // partially handled is the read side: a projection stores the ciphertext envelope's
        // raw JSON in the column (safe at rest; CheckReadModelPii keeps the pii flags in
        // agreement), but no generated query route reveals it yet.
        if (_document.ReadModels is not null)
            foreach (var (id, rm) in _document.ReadModels) Walk($"read model {id}", rm.Fields);

        if (flagged.Count > 0)
        {
            flagged.Sort(StringComparer.Ordinal);
            _report.Note($"{flagged.Count} read-model field(s) are marked pii: {string.Join(", ", flagged)}. " +
                "Their columns hold the ciphertext envelope's raw JSON; generated query routes return it as-is and do not reveal it yet");
        }
    }

    private void NoteLossy()
    {
        if (_document.Chapters is { Count: > 0 })
            _report.Note($"{_document.Chapters.Count} chapter(s) are design-time grouping with no runtime concept here");
        if (_document.ActorLanes is { Count: > 0 })
            _report.Note($"{_document.ActorLanes.Count} actor lane(s) are design-time notation with no runtime concept here");
        if (_document.Hotspots is { Count: > 0 })
            _report.Note($"{_document.Hotspots.Count} hotspot(s) are notes about the model; not carried into generated code");
        if (_document.Screens is { Count: > 0 })
            _report.Note($"{_document.Screens.Count} screen(s) have no runtime concept here");
        foreach (var (id, output) in (_document.Outputs ?? new Dictionary<string, OutputDef>()).OrderBy(o => o.Key, StringComparer.Ordinal))
            _report.Warn($"output \"{id}\" leaves after {string.Join(", ", output.TriggerEventIds)}: nothing is generated; " +
                "its carrier is surface tooling's");

        var statuses = _document.Slices.GroupBy(s => s.Status).ToDictionary(g => g.Key, g => g.Count());
        if (statuses.Count > 0)
        {
            var parts = statuses.OrderBy(kv => kv.Key, StringComparer.Ordinal).Select(kv => $"{kv.Key}×{kv.Value}");
            _report.Note($"slice status is board state and is not preserved ({string.Join(", ", parts)})");
        }

        var optional = _document.Events?.Values.Sum(e => e.Fields?.Count(f => f.Optional == true) ?? 0) ?? 0;
        if (optional > 0)
            _report.Note($"{optional} field(s) are marked optional; not yet expressed in generated code, so they become ordinary columns");
    }
}
