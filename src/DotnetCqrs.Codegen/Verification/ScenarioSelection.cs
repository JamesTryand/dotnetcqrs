using DotnetCqrs.Codegen.Model;

namespace DotnetCqrs.Codegen.Verification;

/// <summary>
/// Which of a document's scenarios to verify: those of <see cref="Slice"/>, or <see cref="Scenario"/>, or that scenario
/// of that slice. Each is named by its id or its exact name; null means any. After a small change, verify runs only what
/// the change affects. Mirrors pocketcqrs's <c>emschema.SelectScenarios</c>.
/// </summary>
public sealed record ScenarioSelection(string? Slice = null, string? Scenario = null)
{
    /// <summary>A generated host's <c>--verify</c> arguments: <c>[--slice &lt;id&gt;] [--scenario &lt;id&gt;]</c>.</summary>
    /// <exception cref="ArgumentException">An argument that is neither, or one with no value.</exception>
    public static ScenarioSelection Parse(IReadOnlyList<string> args)
    {
        var selection = new ScenarioSelection();
        for (var i = 0; i < args.Count; i++)
        {
            var name = args[i];
            if (name is not ("--slice" or "--scenario")) throw new ArgumentException($"unrecognized argument: {name}");
            if (i + 1 >= args.Count) throw new ArgumentException($"{name} requires a value");
            var value = args[++i];
            selection = name == "--slice" ? selection with { Slice = value } : selection with { Scenario = value };
        }
        return selection;
    }

    /// <summary>The document with only the named scenarios left. Every slice stays, so the rest of the document means
    /// what it did: map the whole document first, then select.</summary>
    /// <exception cref="ArgumentException">The names match no scenario: a check that ran nothing must not look like one
    /// that passed.</exception>
    public Document Apply(Document document)
    {
        if (Slice is null && Scenario is null) return document;

        var slices = document.Slices.Where(s => Slice is null || s.Id == Slice || s.Name == Slice).ToList();
        if (slices.Count == 0) throw new ArgumentException($"the document has no slice \"{Slice}\"");

        var selected = document with
        {
            Slices = document.Slices.Select(s => s with
            {
                Scenarios = slices.Contains(s)
                    ? s.Scenarios.Where(c => Scenario is null || c.Id == Scenario || c.Name == Scenario).ToList()
                    : [],
            }).ToList(),
        };
        if (selected.Slices.Any(s => s.Scenarios.Count > 0)) return selected;

        throw new ArgumentException(
            Scenario is null ? $"slice \"{Slice}\" has no scenarios"
            : Slice is null ? $"the document has no scenario \"{Scenario}\""
            : $"slice \"{Slice}\" has no scenario \"{Scenario}\"; it has: {string.Join(", ", slices.SelectMany(s => s.Scenarios).Select(c => c.Id))}");
    }
}
