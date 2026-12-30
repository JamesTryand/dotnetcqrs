using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Domain;
using DotnetCqrs.Codegen.Generation;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Codegen.Verification;

// Hand-rolled, not System.CommandLine: two subcommands, a few flags (some repeatable,
// three host-only) is still small enough that a dependency buys nothing
// here, a call rechecked when --host/--project-name were added.
if (args.Length == 0 || (args[0] != "generate" && args[0] != "verify" && !(args[0] == "link" && args.Length > 1 && args[1] is "send" or "receive")))
{
    Console.Error.WriteLine("usage: dotnetcqrs-codegen generate --input <path> --output <dir> [--host [--project-name <name>] [--dotnetcqrs-version <v> | --dotnetcqrs-project <path>]] [--aggregate-override <id>=<aggregate>]... [--architecture <coordinating document>]... [--system <id>]...");
    Console.Error.WriteLine("       dotnetcqrs-codegen verify --input <path> [--slice <id>] [--scenario <id>] [--release] [--aggregate-override <id>=<aggregate>]... [--architecture <coordinating document>]... [--system <id>]...");
    Console.Error.WriteLine("       dotnetcqrs-codegen link send --input <sender> --architecture <coordinating document>... --out <messages.json> [--edge <id>]... [--system <id>]... [--aggregate-override <id>=<aggregate>]...");
    Console.Error.WriteLine("       dotnetcqrs-codegen link receive --input <receiver> --architecture <coordinating document>... --in <messages.json> [--edge <id>]... [--system <id>]... [--aggregate-override <id>=<aggregate>]...");
    return 1;
}

var command = args[0];
var sending = command == "link" && args[1] == "send";
string? input = null;
string? output = null;
string? dotnetCqrsProject = null;
string? dotnetCqrsVersion = null;
string? projectName = null;
var architectures = new List<string>();
var systemNames = new List<string>();
string? slice = null;
string? scenario = null;
var release = false;
string? messagesPath = null;
var onlyEdges = new List<string>();
var host = false;
var overrides = new Dictionary<string, string>();

for (var i = command == "link" ? 2 : 1; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--input":
            if (i + 1 >= args.Length) { Console.Error.WriteLine("--input requires a value"); return 1; }
            input = args[++i];
            break;
        case "--output":
            if (i + 1 >= args.Length) { Console.Error.WriteLine("--output requires a value"); return 1; }
            output = args[++i];
            break;
        case "--dotnetcqrs-project":
            if (i + 1 >= args.Length) { Console.Error.WriteLine("--dotnetcqrs-project requires a value"); return 1; }
            dotnetCqrsProject = args[++i];
            break;
        case "--dotnetcqrs-version":
            if (i + 1 >= args.Length) { Console.Error.WriteLine("--dotnetcqrs-version requires a value"); return 1; }
            dotnetCqrsVersion = args[++i];
            break;
        case "--edge" when command == "link":
            if (i + 1 >= args.Length) { Console.Error.WriteLine("--edge requires a value"); return 1; }
            onlyEdges.Add(args[++i]);
            break;
        case "--out" when sending:
        case "--in" when command == "link" && !sending:
            if (i + 1 >= args.Length) { Console.Error.WriteLine($"{args[i]} requires a value"); return 1; }
            messagesPath = args[++i];
            break;
        case "--slice":
            if (i + 1 >= args.Length) { Console.Error.WriteLine("--slice requires a value"); return 1; }
            slice = args[++i];
            break;
        case "--scenario":
            if (i + 1 >= args.Length) { Console.Error.WriteLine("--scenario requires a value"); return 1; }
            scenario = args[++i];
            break;
        case "--host":
            host = true;
            break;
        case "--release":
            release = true;
            break;
        case "--architecture":
            if (i + 1 >= args.Length) { Console.Error.WriteLine("--architecture requires a value"); return 1; }
            architectures.Add(args[++i]);
            break;
        case "--system":
            if (i + 1 >= args.Length) { Console.Error.WriteLine("--system requires a value"); return 1; }
            systemNames.Add(args[++i]);
            break;
        case "--project-name":
            if (i + 1 >= args.Length) { Console.Error.WriteLine("--project-name requires a value"); return 1; }
            projectName = args[++i];
            break;
        case "--aggregate-override":
            if (i + 1 >= args.Length) { Console.Error.WriteLine("--aggregate-override requires a value"); return 1; }
            var raw = args[++i];
            var parts = raw.Split('=', 2);
            if (parts.Length != 2 || parts[0].Length == 0 || parts[1].Length == 0)
            {
                Console.Error.WriteLine($"--aggregate-override must be <id>=<aggregate>, got \"{raw}\"");
                return 1;
            }
            overrides[parts[0]] = parts[1];
            break;
        default:
            Console.Error.WriteLine($"unrecognized argument: {args[i]}");
            return 1;
    }
}

if (command == "generate" && (input is null || output is null))
{
    Console.Error.WriteLine("--input and --output are required");
    return 1;
}
// --host references the dotnetcqrs packages at this tool's own version (or --dotnetcqrs-version) and pins this
// tool at that version in a tool manifest; --dotnetcqrs-project <checkout's DotnetCqrs.csproj> references a
// checkout's projects instead, for trying an unreleased version only.
if (command == "generate" && dotnetCqrsProject is not null && dotnetCqrsVersion is not null)
{
    Console.Error.WriteLine("--dotnetcqrs-version and --dotnetcqrs-project cannot be used together");
    return 1;
}
// verify runs against the dotnetcqrs this tool ships with; --dotnetcqrs-project is accepted
// and ignored, so existing scripts keep working.
if (command == "verify" && input is null)
{
    Console.Error.WriteLine("--input is required");
    return 1;
}
if (command == "link" && (input is null || messagesPath is null || architectures.Count == 0))
{
    Console.Error.WriteLine($"--input, --architecture and {(sending ? "--out" : "--in")} are required");
    return 1;
}
if (command != "verify" && (slice is not null || scenario is not null))
{
    Console.Error.WriteLine("--slice and --scenario are for verify");
    return 1;
}
if (command != "verify" && release)
{
    Console.Error.WriteLine("--release is for verify");
    return 1;
}
if (architectures.Count == 0 && systemNames.Count > 0)
{
    // --architecture is repeatable (a system linked in several coordinating documents); --system names this
    // document's system in them (once for all, or once per document), and omitted is found in each by this document
    Console.Error.WriteLine("--system names a system in --architecture, which is not given");
    return 1;
}

try
{
    var document = DocumentLoader.LoadFromFile(input!);
    var result = DocumentMapper.Map(document, new MappingOptions { AggregateOverrides = overrides });

    if (command == "link")
    {
        var links = ArchitectureEdges.ForViews(architectures, systemNames, document, input!, overrides);
        if (!sending)
            return LinkCheck.Print(await LinkCheck.ReceiveAsync(document, links, LinkCheck.Read(File.ReadAllText(messagesPath!)),
                d => ScenarioVerifier.VerifyAsync(d, result), onlyEdges), Console.Out);
        var (messages, sent) = await LinkCheck.SendAsync(document, links, d => ScenarioVerifier.VerifyAsync(d, result), onlyEdges);
        File.WriteAllText(messagesPath!, LinkCheck.Write(messages));
        return LinkCheck.Print(sent, Console.Out);
    }

    // Warnings are decisions taken on the document's behalf, not failures -- the
    // CLI prints and continues, never refuses, on a warning alone.
    foreach (var warning in result.Report.Warnings)
        Console.WriteLine($"warning: {warning}");

    // a coordinating document's edges for this system (architecture 0.2.0): the edges into it, the events it
    // publishes, and their examples run against DotnetCqrs.Edges
    SystemEdges? systemEdges = null;
    if (architectures.Count > 0)
    {
        systemEdges = ArchitectureEdges.ForViews(architectures, systemNames, document, input!, overrides);
        Console.WriteLine($"edges of \"{systemEdges.System}\" in \"{systemEdges.Architecture}\": {systemEdges.In.Count} in, {systemEdges.Out.Count} published event(s)");
        foreach (var e in systemEdges.In)
        {
            Console.WriteLine($"  in  {e.Id}: {e.FromSystem} {e.FromEvent} v{e.FromVersion} -> {e.Command} on {e.Aggregate}, its id from {(e.TargetFields is { Count: > 0 } several ? string.Join(" + ", several) : e.TargetField)}");
            foreach (var (k, v) in (e.Derived ?? new Dictionary<string, string>()).OrderBy(kv => kv.Key, StringComparer.Ordinal))
                Console.WriteLine($"      {k} takes the {v}");
        }
        foreach (var o in systemEdges.Out)
            Console.WriteLine($"  out {o.Event} v{o.Version} ({o.EventType}): only {string.Join(", ", o.Fields)}");
        foreach (var r in systemEdges.Examples)
            Console.WriteLine($"  {(r.Passed ? "ok" : "FAIL")} example {r.Edge} / {r.Name}: {r.Detail}");
    }
    else if (command == "generate")
    {
        // with no coordinating document, a sender's build needs only its own document: the public events whose
        // markers list their fields (schema 6.2.0) are published with exactly those
        systemEdges = ArchitectureEdges.Published(document);
        if (systemEdges is not null)
        {
            Console.WriteLine($"published by \"{systemEdges.System}\" from its own document: {systemEdges.Out.Count} event(s)");
            foreach (var o in systemEdges.Out)
                Console.WriteLine($"  out {o.Event} v{o.Version} ({o.EventType}): only {string.Join(", ", o.Fields)}");
        }
    }

    if (command == "generate")
    {
        Directory.CreateDirectory(output!);
        var written = 0;

        if (host)
        {
            var name = projectName ?? Names.TypeName(document.Name, document.Id);
            string? manifestWritten = null;
            foreach (var file in HostProjectGenerator.Generate(document, result, name, dotnetCqrsProject, overrides, dotnetCqrsVersion))
            {
                var path = Path.Combine(output!, file.Name);
                var source = file.Source;
                if (file.Name == HostProjectGenerator.ToolManifestPath)
                {
                    // the manifest `dotnet tool` itself would find keeps its other tools: only this tool's entry
                    // changes; with none at or above the project, the project gets its own
                    var existing = HostProjectGenerator.FindToolManifest(output!);
                    if (existing is not null)
                    {
                        path = existing;
                        source = HostProjectGenerator.ToolManifest(File.ReadAllText(existing), dotnetCqrsVersion ?? HostProjectGenerator.GeneratorVersion);
                    }
                    manifestWritten = path;
                }
                Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(path))!);
                File.WriteAllText(path, source);
                written++;
            }
            File.Copy(input!, Path.Combine(output!, "document.json"), overwrite: true);
            written++;
            if (systemEdges is not null)
            {
                WriteEdges(output!, systemEdges);
                written++;
            }

            Console.WriteLine($"generated {written} file(s) to {output}");
            Console.WriteLine(dotnetCqrsProject is null
                ? $"dotnetcqrs {dotnetCqrsVersion ?? HostProjectGenerator.GeneratorVersion}: package references, and this tool pinned at that version in {manifestWritten}"
                : $"dotnetcqrs from the checkout at {dotnetCqrsProject} (project references; for an unreleased version only)");
            return 0;
        }

        foreach (var domain in result.Domains)
            foreach (var file in CSharpGenerator.Generate(domain))
            {
                File.WriteAllText(Path.Combine(output!, file.Name), file.Source);
                written++;
            }
        if (systemEdges is not null)
        {
            WriteEdges(output!, systemEdges);
            written++;
        }

        Console.WriteLine($"generated {written} file(s) to {output}");
        return 0;
    }

    // the check a release makes: no question in the document is still open (schema 6.5.0)
    if (release && document.OpenQuestions is { Count: > 0 } open)
    {
        Console.Error.WriteLine($"not ready for a release: {open.Count} question(s) still open: {string.Join(", ", open)}");
        return 1;
    }

    var selected = new ScenarioSelection(slice, scenario).Apply(document);
    var scenarioResults = await ScenarioVerifier.VerifyAsync(selected, result);
    return ScenarioReport.Print(scenarioResults, Console.Out);
}
catch (DocumentValidationException ex)
{
    foreach (var error in ex.Errors)
        Console.Error.WriteLine($"{error.InstanceLocation}: {error.Message}");
    return 1;
}
catch (DocumentMappingException ex)
{
    foreach (var error in ex.Report.Errors)
        Console.Error.WriteLine(error);
    return 1;
}
catch (Exception ex)
{
    Console.Error.WriteLine(ex.Message);
    return 1;
}

static void WriteEdges(string output, SystemEdges edges)
{
    var path = Path.Combine(output, EdgesGenerator.FileName);
    var was = File.Exists(path) ? File.ReadAllText(path) : "";
    foreach (var says in EdgesGenerator.NewlyPublished(was, edges).Concat(EdgesGenerator.NewlyHeard(was, edges)))
        Console.WriteLine($"warning: {says}");
    File.WriteAllText(path, EdgesGenerator.Generate(edges).Source);
}
