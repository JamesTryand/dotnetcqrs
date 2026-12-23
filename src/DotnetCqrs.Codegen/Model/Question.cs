namespace DotnetCqrs.Codegen.Model;

/// <summary>Schema 6.5.0: a message not worked out yet. It holds a place in the flow until events replace it: what
/// starts an automation, and what a read model is built from, may name it where they would name an event.
/// <see cref="Note"/> is read by people; nothing here acts on what it says.</summary>
public sealed record Question(string Name, string Note, IReadOnlyList<string>? After = null,
    IReadOnlyList<string>? ReplacedBy = null, string? Decided = null)
{
    /// <summary>Whether it still waits for its answer.</summary>
    public bool Open => ReplacedBy is not { Count: > 0 };
}

/// <summary>What reading a document did about its questions, for the mapping to report: the document it maps no longer
/// holds what was left out.</summary>
public sealed record QuestionsAside(IReadOnlyList<string> Errors, IReadOnlyList<string> Warnings)
{
    /// <summary>Leaves out what cannot be generated while a question is open, so that nothing after the load has to
    /// know about questions: each automation one starts (even one that other events start too: half a step is not the
    /// step), and the question's place in each read model.</summary>
    public static Document Apply(Document document)
    {
        if (document.Questions is not { Count: > 0 } questions) return document;
        List<string> errors = [], warnings = [];
        var events = document.Events ?? new Dictionary<string, EventDef>();
        var ordered = questions.OrderBy(q => q.Key, StringComparer.Ordinal).ToList();
        foreach (var (id, question) in ordered)
        {
            if (events.ContainsKey(id)) errors.Add($"\"{id}\" is both an event and a question");
            foreach (var (key, ids) in new[] { ("after", question.After), ("replacedBy", question.ReplacedBy) })
                foreach (var ev in ids ?? [])
                    if (!events.ContainsKey(ev))
                        errors.Add($"question \"{id}\": {key} names event \"{ev}\", which does not exist");
        }

        // the events of a list, and the open questions in it
        (List<string> Events, List<string> Open) Split(string where, IReadOnlyList<string> list)
        {
            List<string> kept = [], open = [];
            foreach (var id in list)
                if (!questions.TryGetValue(id, out var question)) kept.Add(id);
                else if (question.Open) open.Add(id);
                else
                    errors.Add($"{where} names question \"{id}\", which is answered: name the event that took its place " +
                        $"({string.Join(", ", question.ReplacedBy!)})");
            return (kept, open);
        }

        var held = questions.Keys.ToDictionary(id => id, _ => new List<string>());
        var slices = new List<Slice>();
        var left = new HashSet<string>();
        foreach (var slice in document.Slices)
        {
            if (slice is not AutomationSlice automation)
            {
                slices.Add(slice);
                continue;
            }
            var (kept, open) = Split($"slice \"{slice.Id}\"", automation.TriggerEventIds);
            if (open.Count == 0)
            {
                slices.Add(automation with { TriggerEventIds = kept });
                continue;
            }
            left.Add(automation.CommandId);
            foreach (var q in open) held[q].Add($"slice \"{slice.Id}\" is left out");
        }
        foreach (var slice in slices)
            if (slice is AutomationSlice a) left.Remove(a.CommandId);
            else if (slice is StateChangeSlice c) left.Remove(c.CommandId);

        var readModels = document.ReadModels?.ToDictionary(rm => rm.Key, rm => rm.Value);
        foreach (var id in (readModels?.Keys ?? Enumerable.Empty<string>()).Order(StringComparer.Ordinal).ToList())
        {
            var readModel = readModels![id];
            if (readModel.BuiltFromEventIds is not { } from) continue;
            var (kept, open) = Split($"read model \"{id}\"", from);
            if (open.Count == 0) continue;
            readModels[id] = readModel with { BuiltFromEventIds = kept };
            foreach (var q in open) held[q].Add($"read model \"{id}\" is built without it");
        }

        foreach (var (id, question) in ordered)
            if (question.Open)
                warnings.Add($"question \"{id}\" is open ({question.Name}): " +
                    (held[id].Count == 0 ? "nothing waits for it" : string.Join("; ", held[id])));

        return document with
        {
            Slices = slices,
            Commands = document.Commands?.Where(c => !left.Contains(c.Key)).ToDictionary(c => c.Key, c => c.Value),
            ReadModels = readModels,
            Aside = new QuestionsAside(errors, warnings),
        };
    }
}
