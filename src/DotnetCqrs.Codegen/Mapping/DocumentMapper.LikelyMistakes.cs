using DotnetCqrs.Codegen.Model;

namespace DotnetCqrs.Codegen.Mapping;

/// <summary>Two mistakes a document can hold while every scenario in it passes. Each is visible in the
/// document alone, and each is only a warning: the same shape is sometimes meant, and a scenario showing
/// the case settles it. pocketcqrs reports the same two.</summary>
public sealed partial class DocumentMapper
{
    /// <summary>A read model with no rowKeyField keeps each row under the id of the stream the event is on.
    /// An event that carries the read model's id as an ordinary field, beside a different id of its own, is
    /// about that row and lands on another: the next such event takes the same row over.</summary>
    private void WarnRowsUnderAnothersId()
    {
        foreach (var (id, rm) in (_document.ReadModels ?? new Dictionary<string, ReadModelDef>()).OrderBy(r => r.Key, StringComparer.Ordinal))
        {
            if (rm.RowKeyField is not null || rm.RowsPerListItem is not null || rm.Projection == "hand") continue;
            if (IdField(rm.Fields) is not { } key) continue;
            var rollups = RollupEvents(rm.Fields ?? []).ToHashSet(StringComparer.Ordinal);
            var wrong = new List<string>();
            var own = "";
            foreach (var eventId in rm.BuiltFromEventIds ?? [])
            {
                if (rollups.Contains(eventId) || !TryGetEvent(eventId, out var ev)) continue;
                if (IdField(ev.Fields) is not { } eventKey || eventKey == key || !ev.Fields!.Any(f => f.Name == key)) continue;
                wrong.Add(eventId);
                own = eventKey;
            }
            if (wrong.Count > 0)
                _report.Warn($"read model \"{id}\" has a row per \"{key}\", but {string.Join(", ", wrong)} carries \"{key}\" as a field and is " +
                    $"recorded under \"{own}\": its row is kept under \"{own}\", and the next such event there takes it over. If each " +
                    $"\"{key}\" is to have its own row, name it by both: \"rowKeyField\": [\"{own}\",\"{key}\"], and mark a new field of the " +
                    $"read model's own with idAttribute to hold the key. Name it by \"{key}\" alone only if no two streams can carry the " +
                    "same one: otherwise one takes over the other's row");
        }
    }

    /// <summary>An automation whose command only starts a stream, sent to a stream its event names but does
    /// not itself belong to, when another command starts the same kind of stream. If that one came first,
    /// this command is refused as "already exists" and nobody sees it.</summary>
    private void WarnAutomationOnlyStarts()
    {
        // an answer to a call out is guarded on purpose: a call has one outcome
        foreach (var slice in _document.Slices.OfType<AutomationSlice>().Where(s => s.Effect is null && s.ForEach is null))
        {
            var name = CommandName(slice.CommandId);
            var (aggregate, domain) = _byAggregate.FirstOrDefault(d => d.Value.Commands.Any(c => c.Name == name));
            if (domain is null) continue;
            // the target id is the trigger's own id: one target for each trigger's stream, and starting it is ordinary
            if (slice.TriggerEventIds.All(e => TryGetEvent(e, out var ev) && IdField(ev.Fields) == slice.TargetIdField)) continue;
            if (domain.Commands.First(c => c.Name == name) is not { Once: true, CanBeginAgain: false }) continue;
            var others = domain.Commands.Where(c => c.Name != name && !c.RequiresExisting).Select(c => c.Name).ToList();
            // a scenario showing the refusal says it is meant
            if (slice.Scenarios.OfType<ErrorScenario>().Any(s => ScenarioNetExists(s, aggregate))) continue;
            if (others.Count > 0)
                _report.Warn($"automation \"{slice.Id}\" sends \"{slice.CommandId}\", which only starts a {aggregate}, to the one its event " +
                    $"names in \"{slice.TargetIdField}\"; {string.Join(", ", others)} can start it first, and then this is refused as already " +
                    "there and nothing shows it. If it can be there already, add a scenario that begins with it: what it records, or that it is refused");
        }
    }

    private static string? IdField(IReadOnlyList<Field>? fields) => fields?.FirstOrDefault(f => f.IdAttribute == true)?.Name;

    /// <summary>The events a count, sum or groupBy reads: they name their row by a field of their own, and
    /// are never merged into the row of their stream.</summary>
    private static IEnumerable<string> RollupEvents(IEnumerable<Field> fields) => fields.SelectMany(f => (f.Derivation switch
    {
        CountDerivation c => c.IncrementOnEventIds.Concat(c.DecrementOnEventIds ?? []),
        SumDerivation s => s.AddOnEventIds.Concat(s.SubtractOnEventIds ?? []),
        _ => [],
    }).Concat(RollupEvents(f.Subfields ?? [])));
}
