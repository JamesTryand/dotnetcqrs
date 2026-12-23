using System.Text.Json;
using System.Text.Json.Nodes;
using DotnetCqrs.Codegen.Domain;
using DotnetCqrs.Codegen.Model;
using DotnetCqrs.Edges;

namespace DotnetCqrs.Codegen.Mapping;

/// <summary>One edge example's outcome.</summary>
public sealed record EdgeExampleResult(string Edge, string Name, bool Passed, string Detail);

/// <summary>What one system's generation gets from a coordinating document: the edges into it, the events it
/// publishes for edges out of it, and how the edges' examples went.</summary>
public sealed record SystemEdges(
    string Architecture, string System, IReadOnlyList<EdgeIn> In, IReadOnlyList<EdgeOut> Out,
    IReadOnlyList<EdgeExampleResult> Examples)
{
    /// <summary>Each internal edge that starts in this system: which published event each needs
    /// (<see cref="Verification.LinkCheck.SendAsync"/>).</summary>
    public IReadOnlyList<EdgeFrom> From { get; init; } = [];
}

/// <summary>One internal edge out of a system: the public event it starts from.</summary>
public sealed record EdgeFrom(string Id, string Event, int Version);

/// <summary>
/// Reads a coordinating document (eventmodelschema's architecture.schema.json, 0.2.0) for one system, as pocketcqrs's
/// <c>emschema.EdgesFor</c> does: its full check is eventmodelschema's architecture-check.js; this reads only what the
/// system's edges need, refuses what it cannot carry, and runs each edge's examples against
/// <see cref="EdgeIn.Translate"/>, the code a host runs.
/// </summary>
public static class ArchitectureEdges
{
    public static SystemEdges For(string architecturePath, string system, Document document, string documentPath,
        IReadOnlyDictionary<string, string>? aggregateOverrides = null)
    {
        var arch = JsonNode.Parse(File.ReadAllText(architecturePath)) as JsonObject
            ?? throw new InvalidOperationException($"{architecturePath} is not a JSON object");
        if (arch["architectureSchemaVersion"] is null || arch["systems"] is not JsonObject systems)
            throw new InvalidOperationException($"{architecturePath} is not a coordinating document (no architectureSchemaVersion or systems)");
        var archId = (string?)arch["id"] ?? "";
        var report = new MappingReport();
        if (systems[system] is not JsonObject sys)
            throw new InvalidOperationException($"the coordinating document \"{archId}\" has no system \"{system}\"");
        var dir = Path.GetDirectoryName(Path.GetFullPath(architecturePath))!;
        if (sys["release"]?["system"] is JsonValue releaseValue)
        {
            // named by release: the document is the one whose id the release names; where its repository is stays
            // out of the view
            if ((string)releaseValue! != document.Id)
                throw new InvalidOperationException(
                    $"system \"{system}\" in \"{archId}\" is the release of \"{(string)releaseValue!}\", not this document (\"{document.Id}\")");
        }
        else if (sys["document"]?["path"] is JsonValue pathValue)
        {
            var want = Path.GetFullPath(Path.Combine(dir, (string)pathValue!));
            var got = Path.GetFullPath(documentPath);
            if (!string.Equals(want, got, StringComparison.OrdinalIgnoreCase))
                throw new InvalidOperationException($"system \"{system}\"'s document in \"{archId}\" is {want}, not {got}");
        }
        else
            throw new InvalidOperationException($"system \"{system}\" is a placeholder in \"{archId}\", so it has no document to generate");

        // A message names the system that sent it by that system's document id, never by the name a view gives it:
        // the sender knows its id from its own document, and every view naming it agrees on it.
        var senders = new Dictionary<string, string>(StringComparer.Ordinal);
        string? SenderId(string key, string edgeId)
        {
            if (senders.TryGetValue(key, out var known)) return known;
            string? id = null;
            if (systems[key] is not JsonObject s)
                Refuse(edgeId, $"the coordinating document \"{archId}\" has no system \"{key}\"");
            else if (s["release"]?["system"] is JsonValue r)
                id = (string)r!;
            else if (s["document"]?["path"] is JsonValue p)
            {
                try { id = DocumentLoader.LoadFromFile(Path.Combine(dir, (string)p!)).Id; }
                catch (Exception ex) { Refuse(edgeId, $"the sender \"{key}\"'s document: {ex.Message}"); }
            }
            else
                Refuse(edgeId, $"the sender \"{key}\" is a placeholder: a message names its sender by the sender's document id, and a placeholder has none yet");
            if (id is not null) senders[key] = id;
            return id;
        }

        var edges = (arch["edges"] as JsonArray ?? []).OfType<JsonObject>()
            .Where(e => (string?)e["kind"] == "internal" && e["from"] is JsonObject && e["to"] is JsonObject).ToList();
        void Refuse(string edge, string message) => report.Error($"edge \"{edge}\": {message}");

        // the events this system publishes: each public event an edge starts from. When its marker lists the fields it
        // publishes (schema 6.2.0), those, and an edge may read only those: the system's own document says what leaves
        // it, so a link in another document can rely on them. Otherwise only the fields some edge from it here maps.
        var outs = new SortedDictionary<(string Event, int Version), SortedSet<string>>();
        var starts = new List<EdgeFrom>();
        void Publish(string edgeId, string evId, EventDef ev, string f, SortedSet<string> set)
        {
            var field = ev.Fields?.FirstOrDefault(x => x.Name == f);
            if (field is null) { Refuse(edgeId, $"event \"{evId}\" has no field \"{f}\""); return; }
            if (field.Pii == true) { Refuse(edgeId, $"\"{f}\" is personal data: carrying a personal field over an edge is not built"); return; }
            set.Add(f);
        }
        foreach (var e in edges.Where(e => (string?)e["from"]!["system"] == system))
        {
            var id = (string)e["id"]!;
            var evId = (string)e["from"]!["event"]!;
            var version = (int)e["from"]!["version"]!;
            if (document.Events?.TryGetValue(evId, out var ev) != true)
            {
                Refuse(id, $"this system has no event \"{evId}\"");
                continue;
            }
            if (ev!.Public?.Version != version)
            {
                Refuse(id, $"event \"{evId}\" is not public at version {version} here");
                continue;
            }
            starts.Add(new EdgeFrom(id, evId, version));
            var listed = ev.Public.Fields;
            if (!outs.TryGetValue((evId, version), out var set))
            {
                set = outs[(evId, version)] = new SortedSet<string>(StringComparer.Ordinal);
                foreach (var f in listed ?? [])
                    Publish(id, evId, ev, f, set);
            }
            foreach (var f in PublishedBy(e))
            {
                if (listed is null) Publish(id, evId, ev, f, set);
                else if (!listed.Contains(f))
                    Refuse(id, $"event \"{evId}\" does not publish \"{f}\": its public marker lists only {string.Join(", ", listed)}");
            }
        }
        // a public event whose marker lists its fields is published whether or not an edge here starts from it: a link
        // in another view may read it, and the system's own document says what leaves it
        foreach (var (evId, ev) in document.Events ?? new Dictionary<string, EventDef>())
        {
            if (ev.Public?.Fields is not { } listed || outs.ContainsKey((evId, ev.Public.Version))) continue;
            var set = outs[(evId, ev.Public.Version)] = new SortedSet<string>(StringComparer.Ordinal);
            foreach (var f in listed)
            {
                var field = ev.Fields?.FirstOrDefault(x => x.Name == f);
                if (field is null) report.Error($"event \"{evId}\" publishes \"{f}\", which is not one of its fields");
                else if (field.Pii == true)
                    report.Error($"event \"{evId}\": \"{f}\" is personal data: carrying a personal field over an edge is not built");
                else set.Add(f);
            }
        }
        var outList = outs.Select(kv => new EdgeOut(Names.TypeName(document.Events![kv.Key.Event].Name, kv.Key.Event),
            document.Id, kv.Key.Event, kv.Key.Version, kv.Value.ToList())).ToList();

        // the edges into this system, and their examples
        var ins = new List<EdgeIn>();
        var examples = new List<EdgeExampleResult>();
        foreach (var e in edges.Where(e => (string?)e["to"]!["system"] == system).OrderBy(e => (string?)e["id"], StringComparer.Ordinal))
        {
            var id = (string)e["id"]!;
            var cmdId = (string)e["to"]!["command"]!;
            if (document.Commands?.TryGetValue(cmdId, out var cmd) != true)
            {
                Refuse(id, $"this system has no command \"{cmdId}\"");
                continue;
            }
            if (cmd!.Public is null) { Refuse(id, $"command \"{cmdId}\" is not public here"); continue; }
            var targets = TargetFields(e["targetId"]);
            if (targets is null) { Refuse(id, "the target id names no field of the source event"); continue; }
            var aggregate = !string.IsNullOrEmpty(cmd.Aggregate) ? cmd.Aggregate
                : aggregateOverrides?.GetValueOrDefault(cmdId);
            if (string.IsNullOrEmpty(aggregate))
            {
                Refuse(id, $"command \"{cmdId}\" has no aggregate (tag it, or --aggregate-override {cmdId}=<name>)");
                continue;
            }
            var fields = (e["fields"] as JsonObject ?? []).ToDictionary(kv => kv.Key, kv => (string)kv.Value!);
            foreach (var cf in fields.Keys)
                if (cmd.Fields?.Any(f => f.Name == cf) != true)
                    Refuse(id, $"command \"{cmdId}\" has no field \"{cf}\"");
            // (0.4.0) the fields the edge derives: the target id it makes (a string), the source event's position in its
            // stream (an integer)
            var derived = (e["derived"] as JsonObject ?? []).ToDictionary(kv => kv.Key, kv => (string?)kv.Value ?? "");
            var derivesSequence = false;
            foreach (var (cf, what) in derived.OrderBy(kv => kv.Key, StringComparer.Ordinal))
            {
                var f = cmd.Fields?.FirstOrDefault(x => x.Name == cf);
                if (f is null) { Refuse(id, $"command \"{cmdId}\" has no field \"{cf}\""); continue; }
                if (fields.TryGetValue(cf, out var mappedFrom))
                    Refuse(id, $"\"{cf}\" is both mapped from \"{mappedFrom}\" and derived from the {what}");
                string want;
                if (what == DotnetCqrs.Edges.Edges.DerivedTargetId) want = "string";
                else if (what == DotnetCqrs.Edges.Edges.DerivedSequence) { want = "integer"; derivesSequence = true; }
                else
                {
                    Refuse(id, $"\"{cf}\" is derived from \"{what}\", which is neither \"targetId\" nor \"sequence\"");
                    continue;
                }
                if (f.Type != want || (f.Cardinality is { } card && card != "single"))
                    Refuse(id, $"\"{cf}\" is {f.Type}, but the {what} is one {want}");
            }
            var from = e["from"]!;
            var fromKey = (string)from["system"]!;
            if (SenderId(fromKey, id) is not { } fromId) continue;
            var edge = new EdgeIn(id, fromId, (string)from["event"]!, (int)from["version"]!,
                Names.LowerFirst(Names.SanitizeName(aggregate)), Names.TypeName(cmd.Name, cmdId),
                targets.Count == 1 ? targets[0] : "", fields,
                targets.Count > 1 ? targets : null, derived.Count > 0 ? derived : null);
            ins.Add(edge);

            var sent = PublishedFields(edges, fromKey, edge.FromEvent, edge.FromVersion);
            foreach (var ex in (e["examples"] as JsonArray ?? []).OfType<JsonObject>())
            {
                var name = (string?)ex["name"] ?? "";
                var given = ex["given"] as JsonObject ?? [];
                var then = ex["then"] as JsonObject ?? [];
                long? sequence = ex["sequence"] is JsonValue sv && sv.TryGetValue<long>(out var s) ? s : null;
                var message = new EdgeMessage("example", edge.FromSystem, edge.FromEvent, edge.FromVersion,
                    DotnetCqrs.Edges.Edges.Only(given, sent), null, sequence);
                EdgeCommand? translated = null;
                string? detail = null;
                if (sequence is not null && !derivesSequence)
                    detail = "it gives a sequence, which the edge does not derive";
                else
                {
                    try { translated = edge.Translate(message); }
                    catch (EdgeSequenceMissingException missing) { detail = missing.Message; }
                }
                if (detail is not null) { }
                else if (translated is null)
                    detail = targets.Count == 1
                        ? $"\"{targets[0]}\" is empty, so the command has no target and is dropped"
                        : $"a value of {string.Join(", ", targets.Select(t => $"\"{t}\""))} is empty, so the command has no target and is dropped";
                else if (translated.Id != (string?)then["targetId"])
                    detail = $"the target id is \"{translated.Id}\", not \"{(string?)then["targetId"]}\"";
                else
                {
                    var gotFields = JsonNode.Parse(translated.Command.Payload)!;
                    var wantFields = then["fields"] ?? new JsonObject();
                    if (!JsonNode.DeepEquals(Sorted(gotFields), Sorted(wantFields)))
                        detail = $"the command's fields are {Sorted(gotFields).ToJsonString()}, not {Sorted(wantFields).ToJsonString()}";
                }
                if (detail is not null) Refuse(id, $"example \"{name}\": {detail}");
                examples.Add(new EdgeExampleResult(id, name, detail is null,
                    detail ?? $"{edge.Command} to {edge.Aggregate} {translated!.Id}"));
            }
        }
        if (report.Errors.Count > 0) throw new DocumentMappingException(report);
        return new SystemEdges(archId, document.Id, ins, outList, examples) { From = starts };
    }

    /// <summary>
    /// Reads one system's edges from several coordinating documents (views) at once, as pocketcqrs's
    /// <c>emschema.EdgesForViews</c> does: a system may be linked in more than one, each held by whoever owns those
    /// links. In each view the system is the one <paramref name="systems"/> names (one name for every view, or one per
    /// view), else the one that is this document (named by its release's id, or by its path). Each view is read as
    /// <see cref="For"/> reads it and the results are joined: the edges in, the events published (their fields
    /// together) and the examples. Views may overlap but not contradict: an edge id is one link in every view that
    /// holds it, the same ends and the same translation, as eventmodelschema's checker requires.
    /// </summary>
    public static SystemEdges ForViews(IReadOnlyList<string> architecturePaths, IReadOnlyList<string> systems,
        Document document, string documentPath, IReadOnlyDictionary<string, string>? aggregateOverrides = null)
    {
        if (architecturePaths.Count == 0) throw new InvalidOperationException("no coordinating document given");
        if (systems.Count > 1 && systems.Count != architecturePaths.Count)
            throw new InvalidOperationException(
                $"{systems.Count} system names for {architecturePaths.Count} coordinating documents: give one for all, or one per document");
        var ids = new List<string>();
        var ins = new List<EdgeIn>();
        var inFrom = new Dictionary<string, (EdgeIn Edge, string View)>(StringComparer.Ordinal);
        var outs = new SortedDictionary<(string Event, int Version), (string EventType, SortedSet<string> Fields)>();
        var examples = new List<EdgeExampleResult>();
        var starts = new List<EdgeFrom>();
        var report = new MappingReport();
        for (var i = 0; i < architecturePaths.Count; i++)
        {
            var path = architecturePaths[i];
            var system = systems.Count == 1 ? systems[0] : systems.Count > 1 ? systems[i] : SystemOf(path, document, documentPath);
            var se = For(path, system, document, documentPath, aggregateOverrides);
            ids.Add(se.Architecture);
            foreach (var e in se.In)
            {
                if (inFrom.TryGetValue(e.Id, out var prev))
                {
                    if (!SameEdge(prev.Edge, e))
                        report.Error($"edge \"{e.Id}\" is one link in \"{prev.View}\" and another in \"{se.Architecture}\": an edge id is the same link in every view");
                    continue;
                }
                inFrom[e.Id] = (e, se.Architecture);
                ins.Add(e);
            }
            foreach (var o in se.Out)
            {
                if (!outs.TryGetValue((o.Event, o.Version), out var known))
                    known = outs[(o.Event, o.Version)] = (o.EventType, new SortedSet<string>(StringComparer.Ordinal));
                known.Fields.UnionWith(o.Fields);
            }
            examples.AddRange(se.Examples);
            starts.AddRange(se.From.Except(starts));
        }
        if (report.Errors.Count > 0) throw new DocumentMappingException(report);
        var outList = outs.Select(kv => new EdgeOut(kv.Value.EventType, document.Id, kv.Key.Event, kv.Key.Version,
            kv.Value.Fields.ToList())).ToList();
        return new SystemEdges(string.Join(", ", ids), document.Id,
            ins.OrderBy(e => e.Id, StringComparer.Ordinal).ToList(), outList, examples) { From = starts };
    }

    static bool SameEdge(EdgeIn a, EdgeIn b) =>
        a.Id == b.Id && a.FromSystem == b.FromSystem && a.FromEvent == b.FromEvent && a.FromVersion == b.FromVersion
        && a.Aggregate == b.Aggregate && a.Command == b.Command && a.TargetField == b.TargetField
        && a.Fields.Count == b.Fields.Count && a.Fields.All(kv => b.Fields.TryGetValue(kv.Key, out var v) && v == kv.Value)
        && (a.TargetFields ?? []).SequenceEqual(b.TargetFields ?? [])
        && (a.Derived?.Count ?? 0) == (b.Derived?.Count ?? 0)
        && (a.Derived ?? new Dictionary<string, string>()).All(kv => b.Derived != null && b.Derived.TryGetValue(kv.Key, out var v) && v == kv.Value);

    /// <summary>The key a coordinating document names this document by: the system whose release names its id, or
    /// whose document is the file at <paramref name="documentPath"/>. Exactly one.</summary>
    static string SystemOf(string architecturePath, Document document, string documentPath)
    {
        var arch = JsonNode.Parse(File.ReadAllText(architecturePath)) as JsonObject
            ?? throw new InvalidOperationException($"{architecturePath} is not a JSON object");
        var archId = (string?)arch["id"] ?? "";
        var dir = Path.GetDirectoryName(Path.GetFullPath(architecturePath))!;
        var got = Path.GetFullPath(documentPath);
        var found = new List<string>();
        foreach (var (key, node) in arch["systems"] as JsonObject ?? [])
        {
            if (node is not JsonObject sys) continue;
            if (sys["release"]?["system"] is JsonValue r && (string)r! == document.Id) found.Add(key);
            else if (sys["document"]?["path"] is JsonValue p
                     && string.Equals(Path.GetFullPath(Path.Combine(dir, (string)p!)), got, StringComparison.OrdinalIgnoreCase))
                found.Add(key);
        }
        found.Sort(StringComparer.Ordinal);
        return found.Count switch
        {
            1 => found[0],
            0 => throw new InvalidOperationException(
                $"the coordinating document \"{archId}\" names no system that is this document (\"{document.Id}\", {documentPath}): name it with --system"),
            _ => throw new InvalidOperationException(
                $"the coordinating document \"{archId}\" names this document as more than one system ({string.Join(", ", found)}): name one with --system"),
        };
    }

    /// <summary>
    /// What a sender publishes from its own document alone, with no coordinating document: each public event whose
    /// marker lists its fields (schema 6.2.0), with exactly those, under the document's id. An event whose marker
    /// lists nothing publishes the fields some edge maps, and with no coordinating document there is none, so it
    /// publishes nothing. Null when nothing is published.
    /// </summary>
    public static SystemEdges? Published(Document document)
    {
        var report = new MappingReport();
        var outs = new List<EdgeOut>();
        foreach (var (evId, ev) in (document.Events ?? new Dictionary<string, EventDef>()).OrderBy(kv => kv.Key, StringComparer.Ordinal))
        {
            if (ev.Public?.Fields is not { } listed) continue;
            var fields = new SortedSet<string>(StringComparer.Ordinal);
            foreach (var f in listed)
            {
                var field = ev.Fields?.FirstOrDefault(x => x.Name == f);
                if (field is null) report.Error($"event \"{evId}\" publishes \"{f}\", which is not one of its fields");
                else if (field.Pii == true)
                    report.Error($"event \"{evId}\": \"{f}\" is personal data: carrying a personal field over an edge is not built");
                else fields.Add(f);
            }
            outs.Add(new EdgeOut(Names.TypeName(ev.Name, evId), document.Id, evId, ev.Public.Version, fields.ToList()));
        }
        if (report.Errors.Count > 0) throw new DocumentMappingException(report);
        return outs.Count == 0 ? null : new SystemEdges("", document.Id, [], outs, []);
    }

    private static IEnumerable<string> PublishedBy(JsonObject e)
    {
        foreach (var kv in e["fields"] as JsonObject ?? [])
            yield return (string)kv.Value!;
        foreach (var t in TargetFields(e["targetId"]) ?? []) yield return t;
    }

    private static List<string> PublishedFields(List<JsonObject> edges, string system, string ev, int version) =>
        edges.Where(e => (string?)e["from"]!["system"] == system && (string?)e["from"]!["event"] == ev && (int?)e["from"]!["version"] == version)
            .SelectMany(PublishedBy).Distinct().OrderBy(f => f, StringComparer.Ordinal).ToList();

    // the source event's field(s) an edge's target id is made of, in order: one, or (0.4.0) several, joined by
    // Edges.JoinTarget
    private static List<string>? TargetFields(JsonNode? node) => node switch
    {
        JsonValue v when v.TryGetValue<string>(out var s) && s.Length > 0 => [s],
        JsonArray { Count: > 0 } a when a.All(x => x is JsonValue xv && xv.TryGetValue<string>(out var xs) && xs.Length > 0)
            => a.Select(x => (string)x!).ToList(),
        _ => null,
    };

    private static JsonNode Sorted(JsonNode node) => node is JsonObject o
        ? new JsonObject(o.OrderBy(kv => kv.Key, StringComparer.Ordinal).Select(kv => KeyValuePair.Create(kv.Key, kv.Value?.DeepClone())))
        : node.DeepClone();
}
