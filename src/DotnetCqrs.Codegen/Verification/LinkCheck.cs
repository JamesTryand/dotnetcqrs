using System.Text.Json;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Codegen.Model;
using DotnetCqrs.Edges;
using DotnetCqrs.EventStore;
using Names = DotnetCqrs.Codegen.Domain.Names;

namespace DotnetCqrs.Codegen.Verification;

/// <summary>One check of one edge. <c>Name</c> is the message checked (its id: the sender's scenario and event).
/// <c>ByHand</c>: the outcome is a hand-written condition's, which only the host's own deciders settle.
/// <c>Dropped</c>: the message names no target, so a carrier drops it. Neither is a pass or a failure.</summary>
public sealed record LinkResult(string Edge, string Name, bool Passed, string Detail, bool ByHand = false, bool Dropped = false)
{
    public bool Failed => !Passed && !ByHand && !Dropped;
}

/// <summary>
/// Tests a link between two systems in code only: no server, carrier or container. <see cref="SendAsync"/> runs the
/// sender's own scenarios and returns the messages its code really publishes; <see cref="ReceiveAsync"/> gives those
/// messages to the receiver's code, starting from the receiver's own scenarios. Between them is only
/// <see cref="EdgeMessage"/> JSON, the contract both runtimes read, so the other end may be a pocketcqrs system: this is
/// its <c>emschema.LinkSend</c> and <c>LinkReceive</c>, and one set of test documents and messages holds both to one meaning.
/// <para>Each takes how to verify a document, so a host checks its own deciders:
/// <c>d => ScenarioVerifier.VerifyAsync(d, mapped)</c> for the generated code,
/// <c>d => ScenarioVerifier.VerifyAsync(d, mapped, hostDeciders)</c> for a host's.</para>
/// </summary>
public static class LinkCheck
{
    /// <summary>Runs the scenarios that record an event an edge out of this system starts from (only the edges named,
    /// when any are) and returns each such event as the message it is published as. An edge whose event no scenario
    /// records is a failure: nothing tests it.</summary>
    public static async Task<(IReadOnlyList<EdgeMessage> Messages, IReadOnlyList<LinkResult> Results)> SendAsync(
        Document document, SystemEdges edges, Func<Document, Task<IReadOnlyList<ScenarioResult>>> verify,
        IReadOnlyList<string>? only = null)
    {
        only ??= [];
        KnownEdges(only, edges.From.Select(f => f.Id).ToList(), "out of", edges.System);
        var from = edges.From.Where(f => only.Count == 0 || only.Contains(f.Id)).ToList();

        var selected = document with
        {
            Slices = document.Slices.Select(s => s with
            {
                Scenarios = s.Scenarios.OfType<StateChangeScenario>()
                    .Where(c => c.Then.Events.Any(e => from.Any(f => f.Event == e.EventId))).ToList<Scenario>(),
            }).ToList(),
        };
        var results = await verify(selected);

        // a scenario that fails does not say what the system sends
        var messages = results.Where(r => r.Passed)
            .SelectMany(r => (r.Produced ?? []).Select((p, i) => Edges.Edges.Publish(edges.Out, new Event(
                p.Sequence, $"{r.ScenarioId}-{i + 1}", "", "", p.Sequence, p.Type, p.Data, "{}", "1970-01-01T00:00:00.000Z"))))
            .OfType<EdgeMessage>()
            .Where(m => from.Any(f => f.Event == m.Event && f.Version == m.Version))
            .ToList();

        var checks = new List<LinkResult>();
        foreach (var f in from)
        {
            var count = messages.Count(m => m.Event == f.Event && m.Version == f.Version);
            if (count > 0)
            {
                checks.Add(new LinkResult(f.Id, f.Event, true, $"{count} message(s)"));
                continue;
            }
            var tried = selected.Slices
                .SelectMany(s => s.Scenarios.OfType<StateChangeScenario>().Select(c => (Slice: s.Id, Scenario: c)))
                .Where(x => x.Scenario.Then.Events.Any(e => e.EventId == f.Event))
                .SelectMany(x => results.Where(r => r.SliceId == x.Slice && r.ScenarioId == x.Scenario.Id)).ToList();
            checks.Add(new LinkResult(f.Id, f.Event, false,
                tried.Count == 0
                    ? $"no scenario records \"{f.Event}\", so nothing shows what is sent"
                    : "no scenario recording it passes: " + string.Join("; ", tried.Select(r => $"{r.ScenarioId}: {r.Detail}")),
                ByHand: tried.Any(r => r.ByHand)));
        }
        return (messages, checks);
    }

    private sealed record Attempt(string ScenarioId, StateChangeScenario Scenario, IReadOnlyList<string> Want);

    /// <summary>Gives each message to the edges into this system it starts (only the edges named, when any are), as a
    /// host's carrier would: translated into the edge's command, then decided.
    /// <para>A message says nothing about what the receiver already holds, so the receiver's own scenarios say it: the
    /// command runs from the given events of each <c>stateChange</c> scenario of that command, on the stream the
    /// message names, as that scenario's actor and role. The message is accepted when one of them ends as its scenario
    /// says, in the kinds of event recorded. A value that is not the type the command declares, or a required one that
    /// is missing, fails before that.</para></summary>
    public static async Task<IReadOnlyList<LinkResult>> ReceiveAsync(
        Document document, SystemEdges edges, IReadOnlyList<EdgeMessage> messages,
        Func<Document, Task<IReadOnlyList<ScenarioResult>>> verify, IReadOnlyList<string>? only = null)
    {
        only ??= [];
        KnownEdges(only, edges.In.Select(e => e.Id).ToList(), "into", edges.System);

        var checks = new List<LinkResult>();
        var asked = new List<(int Check, List<Attempt> Attempts)>();
        foreach (var edge in edges.In.Where(e => only.Count == 0 || only.Contains(e.Id)))
        {
            var (commandId, command) = (document.Commands ?? new Dictionary<string, CommandDef>())
                .First(c => c.Value.Public is not null && Names.TypeName(c.Value.Name, c.Key) == edge.Command);
            var (matched, dropped) = (0, 0);
            foreach (var m in messages.Where(m => m.System == edge.FromSystem && m.Event == edge.FromEvent))
            {
                matched++;
                if (m.Version != edge.FromVersion)
                {
                    checks.Add(new LinkResult(edge.Id, m.Id, false, $"the message is {m.Event} v{m.Version}, but the edge reads v{edge.FromVersion}"));
                    continue;
                }
                EdgeCommand? sent;
                try { sent = edge.Translate(m); }
                catch (EdgeSequenceMissingException ex)
                {
                    checks.Add(new LinkResult(edge.Id, m.Id, false, ex.Message));
                    continue;
                }
                if (sent is null)
                {
                    // what a carrier does too: the command has nowhere to go
                    dropped++;
                    checks.Add(new LinkResult(edge.Id, m.Id, false, "dropped: it names no target", Dropped: true));
                    continue;
                }
                using var payload = JsonDocument.Parse(sent.Command.Payload);
                var problems = FieldProblems("", command.Fields ?? [], payload.RootElement).ToList();
                if (problems.Count > 0)
                {
                    checks.Add(new LinkResult(edge.Id, m.Id, false, string.Join("; ", problems)));
                    continue;
                }

                var data = payload.RootElement.Clone();
                var attempts = document.Slices
                    .SelectMany(s => s.Scenarios.OfType<StateChangeScenario>().Select(c => (Slice: s, Scenario: c)))
                    .Where(x => x.Scenario.When.CommandId == commandId)
                    .Select(x => new Attempt(x.Scenario.Id,
                        // the kinds of event, not the example's data: the values are the message's
                        new StateChangeScenario($"{edge.Id}/{m.Id}/{x.Slice.Id}/{x.Scenario.Id}", x.Scenario.Name, x.Scenario.Given,
                            x.Scenario.When with { Data = data },
                            new EventsThen(x.Scenario.Then.Events.Select(e => new EventRef(e.EventId, null)).ToList())) { Stream = sent.Id },
                        x.Scenario.Then.Events.Select(e => Names.TypeName(document.Events![e.EventId].Name, e.EventId)).ToList()))
                    .ToList();
                asked.Add((checks.Count, attempts));
                checks.Add(new LinkResult(edge.Id, m.Id, false,
                    $"this system has no scenario in which \"{commandId}\" is accepted, so nothing says what it should do"));
            }
            if (matched == 0 && only.Count > 0)
                checks.Add(new LinkResult(edge.Id, edge.FromEvent, false, "no message for it"));
            else if (matched > 0 && matched == dropped)
                checks.Add(new LinkResult(edge.Id, edge.FromEvent, false, "every message was dropped, so nothing was accepted"));
        }
        if (checks.Count == 0)
            throw new InvalidOperationException($"none of the {messages.Count} message(s) is for an edge into \"{edges.System}\"");

        // the document with these scenarios instead of its own
        var link = new StateChangeSlice("link", "link", document.Swimlanes[0].Id, null, null, "created",
            asked.SelectMany(a => a.Attempts).Select(a => (Scenario)a.Scenario).ToList(), null, "link", []);
        var results = (await verify(document with { Slices = [.. document.Slices.Select(s => s with { Scenarios = [] }), link] }))
            .ToDictionary(r => r.ScenarioId);
        foreach (var (index, attempts) in asked)
        {
            var why = new List<string>();
            var byHand = false;
            foreach (var a in attempts)
            {
                var r = results[a.Scenario.Id];
                var got = r.Produced is null ? null : Runs(r.Produced.Select(p => p.Type));
                if (got is not null && got.SequenceEqual(Runs(a.Want)))
                {
                    checks[index] = checks[index] with { Passed = true, Detail = $"accepted, as its scenario \"{a.ScenarioId}\": {Recorded(got)}" };
                    break;
                }
                byHand |= r.ByHand;
                why.Add($"from \"{a.ScenarioId}\": " + (got is null ? r.Detail : $"accepted, but {Recorded(got)} where the scenario has {Recorded(a.Want)}"));
            }
            if (!checks[index].Passed && why.Count > 0)
                checks[index] = checks[index] with { ByHand = byHand, Detail = "not accepted from any of its scenarios: " + string.Join("; ", why) };
        }
        return checks;
    }

    /// <summary>The messages as the file both runtimes read: a JSON array of <c>edgeMessage</c>.</summary>
    public static string Write(IReadOnlyList<EdgeMessage> messages) =>
        JsonSerializer.Serialize(messages, new JsonSerializerOptions { WriteIndented = true }) + "\n";

    public static IReadOnlyList<EdgeMessage> Read(string json) =>
        JsonSerializer.Deserialize<List<EdgeMessage>>(json) ?? throw new InvalidOperationException("the messages are not a JSON array");

    /// <summary>One line per check, and a process exit code: 1 when one failed.</summary>
    public static int Print(IReadOnlyList<LinkResult> results, TextWriter writer)
    {
        foreach (var r in results)
            writer.WriteLine($"{(r.Passed ? "PASS" : r.Dropped ? "DROP" : r.ByHand ? "HAND" : "FAIL")} {r.Edge} [{r.Name}] {r.Detail}");
        var failed = results.Count(r => r.Failed);
        writer.WriteLine($"{results.Count} check(s), {failed} failed");
        return failed > 0 ? 1 : 0;
    }

    // a run of one type said once: how many an event repeats for is the message's, not the scenario's
    private static List<string> Runs(IEnumerable<string> types)
    {
        var runs = new List<string>();
        foreach (var t in types)
            if (runs.Count == 0 || runs[^1] != t) runs.Add(t);
        return runs;
    }

    private static string Recorded(IReadOnlyList<string> types) =>
        types.Count == 0 ? "nothing recorded" : "records " + string.Join(", ", types);

    private static void KnownEdges(IReadOnlyList<string> only, IReadOnlyList<string> have, string way, string system)
    {
        foreach (var id in only)
            if (!have.Contains(id))
                throw new InvalidOperationException($"no edge \"{id}\" {way} \"{system}\"; there is: {string.Join(", ", have)}");
        if (have.Count == 0)
            throw new InvalidOperationException($"the coordinating document has no internal edge {way} \"{system}\"");
    }

    private static IEnumerable<string> FieldProblems(string at, IReadOnlyList<Field> fields, JsonElement data)
    {
        foreach (var f in fields)
        {
            var name = at + f.Name;
            if (!data.TryGetProperty(f.Name, out var v) || v.ValueKind == JsonValueKind.Null)
            {
                if (f.Optional != true) yield return $"{name} is required, and the message gives none";
            }
            else if (f.Cardinality != "list")
            {
                foreach (var p in ValueProblems(name, f, v)) yield return p;
            }
            else if (v.ValueKind != JsonValueKind.Array)
                yield return $"{name} is a list of {f.Type}, not {Kind(v)}";
            else
            {
                var i = 0;
                foreach (var item in v.EnumerateArray())
                    foreach (var p in ValueProblems($"{name}[{i++}]", f, item)) yield return p;
            }
        }
    }

    private static IEnumerable<string> ValueProblems(string name, Field f, JsonElement v)
    {
        // an object, whatever the field's own type says
        if (f.Subfields is { Count: > 0 } subfields)
            return v.ValueKind == JsonValueKind.Object ? FieldProblems(name + ".", subfields, v) : [$"{name} is an object, not {Kind(v)}"];
        var ok = f.Type switch
        {
            "string" or "uuid" or "date" or "dateTime" => v.ValueKind == JsonValueKind.String,
            "boolean" => v.ValueKind is JsonValueKind.True or JsonValueKind.False,
            "integer" or "long" => v.ValueKind == JsonValueKind.Number && v.GetDouble() is var n && n == Math.Truncate(n),
            "decimal" or "double" => v.ValueKind == JsonValueKind.Number,
            _ => true,
        };
        return ok ? [] : [$"{name} is a {f.Type}, not {Kind(v)}"];
    }

    private static string Kind(JsonElement v) => v.ValueKind switch
    {
        JsonValueKind.String => "a string",
        JsonValueKind.True or JsonValueKind.False => "a boolean",
        JsonValueKind.Number => $"the number {v.GetRawText()}",
        JsonValueKind.Array => "a list",
        JsonValueKind.Null => "null",
        _ => "an object",
    };
}
