using System.Reflection;
using System.Text;
using System.Text.Json.Nodes;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Codegen.Model;

namespace DotnetCqrs.Codegen.Generation;

/// <summary>
/// Emits a complete standalone runnable project from a WHOLE document's mapping —
/// unlike <see cref="CSharpGenerator"/> (one <see cref="Domain.Domain"/>'s library
/// code), this wires every aggregate's generated code into one process: a
/// <c>.csproj</c>, and a <c>Program.cs</c> that builds a <c>DeciderRegistry</c> (one
/// decider per aggregate), one projection per read model, a combined
/// <c>IReadModelStore.InstallWriteGuardAsync</c>, a <c>ConsumerEngine</c> (every projection plus one
/// <c>ReactorConsumer</c> per reactor), and <c>MapCqrsGateway()</c> — the exact pattern
/// <c>samples/OrderFulfillment/Program.cs</c> hand-wires. Its design: SQLite files, no file
/// storage, a baked-in <c>--verify</c> mode.
///
/// <para><b>The command gateway's callers</b> (the gateway HTTP contract v0.1, G2): a writer's
/// gateway requires a service token (<c>ServiceTokenStore</c>, DotnetCqrs.Host) the host issues
/// itself with <c>--issue-token &lt;name&gt; --role &lt;role&gt;</c> (also <c>--revoke-token</c>,
/// <c>--list-tokens</c>), kept as hashes in <c>DOTNETCQRS_TOKENS_PATH</c> (default
/// <c>data/service-tokens.json</c>). The role is issued under <c>Cqrs:RoleClaim</c>, which the
/// command permissions read. A reader forwards the header to its writer. Answers a retry may
/// replay (<c>Idempotency-Key</c>, G7) are kept <c>DOTNETCQRS_IDEMPOTENCY_RETENTION_DAYS</c>
/// (default 7, never less) beside the event log.</para>
///
/// <para><b>SQLite or Postgres, chosen at startup:</b> with <c>DOTNETCQRS_POSTGRES</c> set to a
/// connection string, the host keeps its event log (the database's default schema), read models
/// (schema <c>read_models</c>) and any search index (schema <c>search</c>, unlogged) in that one
/// database; unset, it uses SQLite files under <c>data/</c> as before. The generated projections,
/// routes and index consumers are the same code either way.</para>
///
/// The generated <c>--verify</c> mode re-runs <see cref="DocumentMapper.Map"/> against
/// a copy of the source document (written alongside this project by the caller) using
/// the SAME aggregate overrides supplied at generation time, baked in here as a literal
/// — there is nowhere else for them to come from at verify time, since the document
/// itself may leave some elements untagged. It then calls
/// <see cref="Verification.ScenarioVerifier.VerifyAsync"/> and
/// <see cref="Verification.ScenarioReport.Print"/> exactly as the CLI's own <c>verify</c>
/// command does — reusing that print/exit-code helper is the entire reason it lives in
/// this project rather than DotnetCqrs.Codegen.Cli (which a generated host cannot reference).
///
/// <para><b>PII:</b> when any event carries <c>field.pii</c>, the generated
/// host reads <c>KMS_FACADE_URL</c> and refuses to start without it (exit 1, before
/// opening anything; <c>--verify</c> is unaffected). It registers one <c>KmsClient</c> and
/// one <c>PiiRevealCache</c> in DI for the query routes, and registers each PII aggregate's
/// <c>PiiProtector</c> with the erased-subject guard and the cache. It also registers the
/// built-in data-subject aggregate, so erasure is <c>POST
/// /api/cqrs/dataSubject/{id}/EraseSubject</c>, plus <c>SubjectKeyDestroyer</c> and the
/// per-process <c>PiiCacheEvictor</c>.</para>
///
/// <para><b>Hashed search:</b> when a read model has pii <c>exact</c>/<c>prefix</c> match
/// filters, the host ensures the application's HMAC index key at startup (named by
/// <c>KMS_INDEX_KEY</c>, default the project name), reads its latest version, registers one
/// <c>HashedIndexKey</c> in DI for the routes, and registers each <c>{Collection}HashedIndex</c>
/// through <c>RegisterHashedSearchIndexAsync</c>, which rebuilds after a key rotation.
/// Startup therefore needs the facade reachable.</para>
///
/// <para><b>Node identity:</b> the host resolves its <c>NodeIdentity</c> (the cross-stack
/// node-identity contract) before opening anything, logs it once and registers it in DI. The
/// project name is its <c>instance</c>; its role is always <c>writer</c>. Set
/// <c>CQRS_STATE_DIR</c> to a node-local directory to keep the id across restarts, or
/// <c>CQRS_NODE_ID</c> to assign one; an invalid <c>CQRS_NODE_ID</c> exits 1.</para>
///
/// <para><b>Readiness:</b> the ops port serves <c>/readyz</c> (the health/telemetry contract):
/// <c>starting</c> until the traffic port listens, then <c>catching_up</c> until every read model
/// is within <c>DOTNETCQRS_LAG_THRESHOLD_SECONDS</c> (default 5) or, since this host is the
/// writer, <c>DOTNETCQRS_CATCHUP_DEADLINE_SECONDS</c> (default 60) passes. An invalid value
/// exits 1.</para>
///
/// <para><b>Writer heartbeat:</b> the host upserts the contract's heartbeat row beside the event
/// log every <c>DOTNETCQRS_HEARTBEAT_INTERVAL_SECONDS</c> (default 1), carrying its node id and
/// <c>CQRS_OPS_URL</c> (default <c>http://&lt;host&gt;:&lt;ops port&gt;</c>), so readers can
/// measure their replication lag and find this writer's <c>/healthz</c>. An invalid
/// <c>CQRS_OPS_URL</c> exits 1.</para>
///
/// <para><b>Required dependencies:</b> <c>/readyz</c> reports the event store and, when the domain
/// has PII, the key-management facade, each checked every <c>DOTNETCQRS_DEPENDENCY_CHECK_SECONDS</c>
/// (default 5) and down after <c>DOTNETCQRS_DEPENDENCY_FAILURES</c> (default 3) failures in a row.</para>
/// </summary>
public static class HostProjectGenerator
{
    /// <summary>The dotnetcqrs packages a generated host references (the codegen one for its <c>--verify</c>).</summary>
    public static readonly IReadOnlyList<string> PackageIds =
    [
        "JamesTryand.DotnetCqrs", "JamesTryand.DotnetCqrs.Host", "JamesTryand.DotnetCqrs.Codegen",
        "JamesTryand.DotnetCqrs.Crypto", "JamesTryand.DotnetCqrs.Postgres", "JamesTryand.DotnetCqrs.Telemetry.Nats",
    ];

    /// <summary>The package id of this generator as a <c>dotnet tool</c>, as a tool manifest names it.</summary>
    public const string ToolPackageId = "jamestryand.dotnetcqrs.codegen.cli";

    /// <summary>Where a generated host's tool manifest goes, relative to the project folder.</summary>
    public const string ToolManifestPath = ".config/dotnet-tools.json";

    /// <summary>
    /// The version this generator was built as (its informational version without the source hash the SDK
    /// appends): the version a generated host's package references and tool manifest name by default, so
    /// one version pins both the generator and the libraries the generated code is written against.
    /// </summary>
    public static string GeneratorVersion { get; } = ReadGeneratorVersion();

    private static string ReadGeneratorVersion()
    {
        var assembly = typeof(HostProjectGenerator).Assembly;
        var info = assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
            ?? assembly.GetName().Version?.ToString(3) ?? "0.0.0";
        var plus = info.IndexOf('+');
        return plus < 0 ? info : info[..plus];
    }

    /// <summary>
    /// Generates the host project. With <paramref name="dotnetCqrsProjectPath"/> null (the supported way) the
    /// project references the dotnetcqrs packages at <paramref name="version"/> (default
    /// <see cref="GeneratorVersion"/>) and a tool manifest (<see cref="ToolManifestPath"/>) pins this generator
    /// at the same version: the project lives in its own repository and depends on dotnetcqrs as packages, never
    /// its source. Given a path to a checkout's <c>DotnetCqrs.csproj</c>, it references that checkout's projects
    /// instead and writes no manifest: for trying an unreleased version, and for this repository's own tests.
    /// </summary>
    public static IReadOnlyList<GeneratedFile> Generate(
        Document document, MappingResult mapped, string projectName, string? dotnetCqrsProjectPath,
        IReadOnlyDictionary<string, string> aggregateOverrides, string? version = null)
    {
        var files = new List<GeneratedFile>();
        foreach (var domain in mapped.Domains)
        {
            files.AddRange(CSharpGenerator.Generate(domain));
            foreach (var readModel in domain.ReadModels)
                files.Add(ReadModelQueryGenerator.Generate(domain, readModel));
        }
        // Cross-cutting, one file for the whole document -- see
        // CommandAuthorizationGenerator's own doc comment for why this can't be emitted
        // per-aggregate/per-command the way everything else above is.
        files.Add(CommandAuthorizationGenerator.Generate(mapped.Domains, mapped.ErasureRequest));

        var pinned = version ?? GeneratorVersion;
        files.Add(dotnetCqrsProjectPath is null
            ? GenerateCsproj(projectName, PackageReferences(pinned))
            : GenerateCsproj(projectName, ProjectReferences(dotnetCqrsProjectPath)));
        if (dotnetCqrsProjectPath is null)
            files.Add(new GeneratedFile(ToolManifestPath, ToolManifest(null, pinned)));
        files.Add(GenerateProgram(mapped, projectName, aggregateOverrides));
        return files;
    }

    /// <summary>
    /// A tool manifest pinning this generator at <paramref name="version"/>. Given an existing manifest's
    /// text, only this generator's entry is added or changed; its other tools are kept as they are.
    /// </summary>
    public static string ToolManifest(string? existingJson, string version)
    {
        var root = existingJson is null ? null : JsonNode.Parse(existingJson) as JsonObject;
        root ??= new JsonObject { ["version"] = 1, ["isRoot"] = true };
        if (root["tools"] is not JsonObject tools)
        {
            tools = new JsonObject();
            root["tools"] = tools;
        }
        tools[ToolPackageId] = new JsonObject
        {
            ["version"] = version,
            ["commands"] = new JsonArray("dotnetcqrs-codegen"),
            ["rollForward"] = false,
        };
        return root.ToJsonString(new System.Text.Json.JsonSerializerOptions { WriteIndented = true }) + "\n";
    }

    /// <summary>
    /// The tool manifest <c>dotnet tool</c> would use for <paramref name="directory"/>: the nearest
    /// <c>.config/dotnet-tools.json</c> or <c>dotnet-tools.json</c> at or above it, or null when there is none.
    /// </summary>
    public static string? FindToolManifest(string directory)
    {
        for (var dir = new DirectoryInfo(Path.GetFullPath(directory)); dir is not null; dir = dir.Parent)
        {
            foreach (var candidate in new[] { Path.Combine(dir.FullName, ".config", "dotnet-tools.json"), Path.Combine(dir.FullName, "dotnet-tools.json") })
                if (File.Exists(candidate))
                    return candidate;
        }
        return null;
    }

    private static string PackageReferences(string version) =>
        string.Join("\n", PackageIds.Select(id => $"    <PackageReference Include=\"{id}\" Version=\"{version}\" />"));

    private static string ProjectReferences(string dotnetCqrsProjectPath)
    {
        // DotnetCqrs.Host and DotnetCqrs.Codegen are siblings of DotnetCqrs under the
        // same src/ directory in every environment this generator has been used against
        // (see README's "Repo structure") -- derived rather than asked for separately,
        // since asking the operator for three paths to name one repo would be needless.
        var srcDir = Path.GetDirectoryName(Path.GetDirectoryName(dotnetCqrsProjectPath))!;
        var hostProjectPath = Path.Combine(srcDir, "DotnetCqrs.Host", "DotnetCqrs.Host.csproj");
        var codegenProjectPath = Path.Combine(srcDir, "DotnetCqrs.Codegen", "DotnetCqrs.Codegen.csproj");
        var cryptoProjectPath = Path.Combine(srcDir, "DotnetCqrs.Crypto", "DotnetCqrs.Crypto.csproj");
        var postgresProjectPath = Path.Combine(srcDir, "DotnetCqrs.Postgres", "DotnetCqrs.Postgres.csproj");
        var natsTelemetryProjectPath = Path.Combine(srcDir, "DotnetCqrs.Telemetry.Nats", "DotnetCqrs.Telemetry.Nats.csproj");
        return string.Join("\n", new[]
        {
            dotnetCqrsProjectPath, hostProjectPath, codegenProjectPath, cryptoProjectPath, postgresProjectPath,
            natsTelemetryProjectPath,
        }.Select(path => $"    <ProjectReference Include=\"{path}\" />"));
    }

    private static GeneratedFile GenerateCsproj(string projectName, string references)
    {
        var source = $"""
            <Project Sdk="Microsoft.NET.Sdk.Web">

              <PropertyGroup>
                <TargetFramework>net10.0</TargetFramework>
                <Nullable>enable</Nullable>
                <ImplicitUsings>enable</ImplicitUsings>
                <RootNamespace>{projectName}</RootNamespace>
              </PropertyGroup>

              <ItemGroup>
            {references}
              </ItemGroup>

              <ItemGroup>
                <None Include="document.json" CopyToOutputDirectory="PreserveNewest" />
              </ItemGroup>

            </Project>
            """;
        return new GeneratedFile($"{projectName}.csproj", source);
    }

    private static GeneratedFile GenerateProgram(
        MappingResult mapped, string projectName, IReadOnlyDictionary<string, string> aggregateOverrides)
    {
        // A domain whose events carry field.pii gets a generated PiiProtector; only those
        // aggregates register one. Any PII at all switches on the key-service wiring.
        var piiAggregates = mapped.Domains
            .Where(d => GenerationSupport.CollectEventFields(d).Item1.Any(f => f.Pii))
            .Select(d => d.Aggregate).ToHashSet(StringComparer.Ordinal);
        var hasPii = piiAggregates.Count > 0 || mapped.Domains.Any(d => d.ReadModels.Any(rm => rm.Fields.Any(f => f.Pii)));
        // A document that says who may send any command gets that enforced at the gateway; one that
        // says nothing generates the gateway exactly as before (no authorize hook at all).
        var hasCommandPolicies = mapped.Domains.SelectMany(d => d.Commands).Any(CommandAuthorizationGenerator.Declares);
        // requiredOwnership.stateField is decided by the aggregate, from the command's actor.
        var hasStateOwners = mapped.Domains.SelectMany(d => d.Commands).Any(c => c.OwnedBy is not null);

        var b = new StringBuilder();
        b.AppendLine("using DotnetCqrs.Codegen;");
        b.AppendLine("using DotnetCqrs.Codegen.Mapping;");
        b.AppendLine("using DotnetCqrs.Codegen.Verification;");
        b.AppendLine("using DotnetCqrs.Consumers;");
        if (hasPii) b.AppendLine("using DotnetCqrs.Crypto;");
        b.AppendLine("using DotnetCqrs.Deciders;");
        b.AppendLine("using DotnetCqrs.EventStore;");
        b.AppendLine("using DotnetCqrs.Host;");
        b.AppendLine("using DotnetCqrs.Host.Telemetry;");
        b.AppendLine("using DotnetCqrs.Host.Telemetry.Nats;");
        b.AppendLine("using DotnetCqrs.Idempotency;");
        b.AppendLine("using DotnetCqrs.Postgres;");
        b.AppendLine("using DotnetCqrs.ReadModels;");
        b.AppendLine("using DotnetCqrs.Reactors;");
        foreach (var ns in mapped.Domains.Select(d => GenerationSupport.ExportName(d.Aggregate)).Distinct())
            b.AppendLine($"using Generated.{ns};");
        b.AppendLine();

        // A baked-in self-test: `dotnet run -- --verify` re-maps the copied source
        // document (never the running host's own live state) and reports the document's
        // declared scenarios against the code this same generation run just wrote. --slice <id> and
        // --scenario <id> after it run only what they name.
        b.AppendLine("if (args.Length > 0 && args[0] == \"--verify\")");
        b.AppendLine("{");
        b.AppendLine("    var verifyDocument = DocumentLoader.LoadFromFile(Path.Combine(AppContext.BaseDirectory, \"document.json\"));");
        b.AppendLine("    var verifyOptions = new MappingOptions");
        b.AppendLine("    {");
        b.AppendLine("        AggregateOverrides = new Dictionary<string, string>");
        b.AppendLine("        {");
        foreach (var (id, aggregate) in aggregateOverrides)
            b.AppendLine($"            [\"{id}\"] = \"{aggregate}\",");
        b.AppendLine("        },");
        b.AppendLine("    };");
        b.AppendLine("    var verifyMapped = DocumentMapper.Map(verifyDocument, verifyOptions);");
        b.AppendLine("    DotnetCqrs.Codegen.Model.Document verifySelected;");
        b.AppendLine("    try { verifySelected = ScenarioSelection.Parse(args[1..]).Apply(verifyDocument); }");
        b.AppendLine("    catch (ArgumentException ex) { Console.Error.WriteLine(ex.Message); return 1; }");
        b.AppendLine("    var verifyResults = await ScenarioVerifier.VerifyAsync(verifySelected, verifyMapped);");
        b.AppendLine("    return ScenarioReport.Print(verifyResults, Console.Out);");
        b.AppendLine("}");
        b.AppendLine();
        // Gateway contract G2: the service accounts an outside caller is issued, with no outside identity provider.
        // Handled before anything binds or opens, so they run beside a live node (which sees the change at once) and
        // need no other setting, not even a PII model's KMS_FACADE_URL.
        b.AppendLine("// Service accounts, the command gateway's callers: --issue-token <name> --role <role> prints a new token");
        b.AppendLine("// once (only its hash is kept), --revoke-token <name>, --list-tokens. The token file is DOTNETCQRS_TOKENS_PATH,");
        b.AppendLine("// default data/service-tokens.json; these touch nothing else, so they run beside a live host.");
        b.AppendLine("var tokensPath = ServiceTokenStore.PathFromEnvironment(Path.Combine(AppContext.BaseDirectory, \"data\", \"service-tokens.json\"));");
        b.AppendLine("if (ServiceTokenCommand.Handles(args))");
        b.AppendLine("    return ServiceTokenCommand.Run(args, tokensPath, Console.Out, Console.Error);");
        b.AppendLine();
        // QUESTIONS GM1 (the venture hub, 2026-12-22): a reaction that keeps failing is kept as a dead letter, and a
        // person replays it once its cause is mended. Before anything binds, so they run beside a live writer.
        b.AppendLine("// Dead letters, reactions the engine kept after its retries: --dead-letters [--all] lists them,");
        b.AppendLine("// --retry-dead-letter <id|all> asks the running writer over HTTP to replay them through their reactor (by");
        b.AppendLine("// event position), with the operator's token from DOTNETCQRS_OPERATOR_TOKEN, and prints the outcome;");
        b.AppendLine("// --dismiss-dead-letter <id> marks one handled without a replay. The list and the dismissal touch only the");
        b.AppendLine("// writer's event log, found as the node finds it below, so they run beside a live writer.");
        b.AppendLine("if (DeadLetterCommand.Handles(args))");
        b.AppendLine("    return await DeadLetterCommand.RunAsync(args, AppContext.BaseDirectory,");
        b.AppendLine("        async path => await SqliteEventStore.OpenAsync(path), async connection => await PostgresEventStore.OpenAsync(connection),");
        b.AppendLine("        Console.Out, Console.Error);");
        b.AppendLine();

        // Health/telemetry contract section 2: the ops port binds first, before configuration is
        // read or anything opens, so a booting node answers /healthz instead of refusing
        // connections. A node that cannot bind it (bad CQRS_OPS_PORT, port taken) does not start.
        b.AppendLine("// Health/telemetry: the ops port (CQRS_OPS_PORT, default 10056) binds before anything else, so");
        b.AppendLine("// /healthz answers while the node boots. Several nodes on one machine must each set their own.");
        b.AppendLine("var health = NodeHealth.ForThisProcess(Console.Error.WriteLine);");
        b.AppendLine("OpsServer startedOps;");
        b.AppendLine("try");
        b.AppendLine("{");
        b.AppendLine("    startedOps = await OpsServer.StartAsync(health);");
        b.AppendLine("}");
        b.AppendLine("catch (Exception ex) when (ex is InvalidOpsPortException or IOException)");
        b.AppendLine("{");
        b.AppendLine("    Console.Error.WriteLine($\"ops port: {ex.Message}\");");
        b.AppendLine("    return 1;");
        b.AppendLine("}");
        b.AppendLine("await using var opsServer = startedOps;");
        b.AppendLine("Console.WriteLine($\"ops port listening on {opsServer.Address}\");");
        b.AppendLine();
        b.AppendLine("// DOTNETCQRS_POSTGRES: a Postgres connection string. Set, the event log, read models (schema");
        b.AppendLine("// read_models) and search indexes (schema search) all live in that database; unset, in SQLite");
        b.AppendLine("// files under data/. The generated code is the same either way.");
        b.AppendLine("var postgres = Environment.GetEnvironmentVariable(\"DOTNETCQRS_POSTGRES\") is { Length: > 0 } configuredPostgres ? configuredPostgres : null;");
        b.AppendLine("var dataDir = Path.Combine(AppContext.BaseDirectory, \"data\");");
        b.AppendLine();
        // The single-writer/multi-reader topology (the health/telemetry
        // contract's writer and reader roles). One generated host runs as either: a reader reads
        // the writer's event log read-only, keeps everything else node-local, runs no side
        // effects, and forwards or refuses commands.
        b.AppendLine("// DOTNETCQRS_ROLE: writer (the default) or reader. A reader serves reads from the writer's event");
        b.AppendLine("// log: on SQLite, the file at DOTNETCQRS_EVENTS_PATH as replicated to this host (e.g. inside a");
        b.AppendLine("// LiteFS mount), opened read-only; on Postgres, DOTNETCQRS_POSTGRES. Its read models, search");
        b.AppendLine("// indexes and consumer checkpoints are its own, in SQLite under data/, whichever backend the log");
        b.AppendLine("// is on. It runs projections but no reactors or key destruction (those happen once, on the");
        b.AppendLine("// writer), and it forwards commands to DOTNETCQRS_WRITER_URL, or refuses them (503) when unset.");
        b.AppendLine("var role = Environment.GetEnvironmentVariable(\"DOTNETCQRS_ROLE\") is { Length: > 0 } configuredRole ? configuredRole : \"writer\";");
        b.AppendLine("if (role is not (\"writer\" or \"reader\"))");
        b.AppendLine("{");
        b.AppendLine("    Console.Error.WriteLine($\"DOTNETCQRS_ROLE must be writer or reader, not '{role}'.\");");
        b.AppendLine("    return 1;");
        b.AppendLine("}");
        b.AppendLine("var isReader = role == \"reader\";");
        b.AppendLine("// The event log, read models and search indexes share Postgres only on the writer.");
        b.AppendLine("var sharedStores = postgres is not null && !isReader;");
        b.AppendLine("if (!sharedStores) Directory.CreateDirectory(dataDir);");
        b.AppendLine("// DOTNETCQRS_EVENTS_PATH (SQLite only): where events.db is, default data/events.db.");
        b.AppendLine("var eventsPath = Environment.GetEnvironmentVariable(\"DOTNETCQRS_EVENTS_PATH\") is { Length: > 0 } configuredEventsPath");
        b.AppendLine("    ? configuredEventsPath : Path.Combine(dataDir, \"events.db\");");
        b.AppendLine("if (isReader && postgres is null && !File.Exists(eventsPath))");
        b.AppendLine("{");
        b.AppendLine("    Console.Error.WriteLine($\"A reader reads the writer's event log, and there is none at {eventsPath} (DOTNETCQRS_EVENTS_PATH).\");");
        b.AppendLine("    return 1;");
        b.AppendLine("}");
        b.AppendLine("Uri? writerUrl = null;");
        b.AppendLine("if (Environment.GetEnvironmentVariable(\"DOTNETCQRS_WRITER_URL\") is { Length: > 0 } configuredWriterUrl)");
        b.AppendLine("{");
        b.AppendLine("    if (!isReader || !Uri.TryCreate(configuredWriterUrl.TrimEnd('/') + \"/\", UriKind.Absolute, out writerUrl)");
        b.AppendLine("        || writerUrl.Scheme is not (\"http\" or \"https\"))");
        b.AppendLine("    {");
        b.AppendLine("        Console.Error.WriteLine(isReader");
        b.AppendLine("            ? $\"DOTNETCQRS_WRITER_URL '{configuredWriterUrl}' is not an http or https base URL (the writer's traffic port).\"");
        b.AppendLine("            : \"DOTNETCQRS_WRITER_URL is only for a reader (DOTNETCQRS_ROLE=reader).\");");
        b.AppendLine("        return 1;");
        b.AppendLine("    }");
        b.AppendLine("}");
        b.AppendLine();
        if (hasPii)
        {
            // Fail fast, before anything opens: a domain with PII cannot write it (the
            // protector would have no key service) or read it (every route would 500), so
            // starting up without one would only defer the failure to the first request.
            // There is deliberately no fallback to InMemoryKmsClient, which is not encryption.
            b.AppendLine("// This domain stores field.pii values encrypted under per-subject keys held by the");
            b.AppendLine("// key-management facade (crypto-shredding). The host refuses to start without one.");
            b.AppendLine("var kmsFacadeUrl = Environment.GetEnvironmentVariable(\"KMS_FACADE_URL\");");
            b.AppendLine("if (string.IsNullOrWhiteSpace(kmsFacadeUrl) || !Uri.TryCreate(kmsFacadeUrl.TrimEnd('/') + \"/\", UriKind.Absolute, out var kmsBaseAddress))");
            b.AppendLine("{");
            b.AppendLine("    Console.Error.WriteLine(\"KMS_FACADE_URL must be set to the key-management facade's base URL: this domain has field.pii data.\");");
            b.AppendLine("    return 1;");
            b.AppendLine("}");
            b.AppendLine();
        }
        // Node identity (the cross-stack node-identity contract), resolved before anything opens
        // so an invalid CQRS_NODE_ID fails like any other bad setting. The project name is the
        // instance; the role is DOTNETCQRS_ROLE's.
        b.AppendLine("// Node identity: CQRS_NODE_ID if set, else the node-id file in CQRS_STATE_DIR (node-local, never");
        b.AppendLine("// data/ or anything replicated), else a new id -- ephemeral, with a warning, if there is nowhere");
        b.AppendLine("// to keep it. An invalid CQRS_NODE_ID refuses to start.");
        b.AppendLine("NodeIdentity nodeIdentity;");
        b.AppendLine("try");
        b.AppendLine("{");
        b.AppendLine($"    nodeIdentity = NodeIdentity.FromEnvironment(\"{projectName}\", role, Console.WriteLine, Console.Error.WriteLine);");
        b.AppendLine("}");
        b.AppendLine("catch (InvalidIdentitySettingException ex)");
        b.AppendLine("{");
        b.AppendLine("    Console.Error.WriteLine(ex.Message);");
        b.AppendLine("    return 1;");
        b.AppendLine("}");
        b.AppendLine();
        b.AppendLine("health.SetIdentity(nodeIdentity);");
        b.AppendLine();
        b.AppendLine("// Readiness thresholds, in seconds: DOTNETCQRS_LAG_THRESHOLD_SECONDS (how far behind a read model");
        b.AppendLine("// may be and still count as current, default 5) and DOTNETCQRS_CATCHUP_DEADLINE_SECONDS (how");
        b.AppendLine("// long the initial catch-up may take before a writer serves anyway, default 60; a reader keeps");
        b.AppendLine("// catching up), and DOTNETCQRS_HEARTBEAT_INTERVAL_SECONDS / DOTNETCQRS_STALE_THRESHOLD_SECONDS for");
        b.AppendLine("// the writer heartbeat a reader measures its replication by (1 and 5).");
        b.AppendLine("ReadinessSettings readiness;");
        b.AppendLine("try");
        b.AppendLine("{");
        b.AppendLine("    readiness = ReadinessSettings.FromEnvironment();");
        b.AppendLine("}");
        b.AppendLine("catch (InvalidReadinessSettingException ex)");
        b.AppendLine("{");
        b.AppendLine("    Console.Error.WriteLine(ex.Message);");
        b.AppendLine("    return 1;");
        b.AppendLine("}");
        b.AppendLine();
        // Health/telemetry section 8: the optional push. Configuration is checked now, so a bad value
        // fails the boot like any other; an unreachable bus never does.
        b.AppendLine("// The optional telemetry push (health/telemetry section 8): CQRS_TELEMETRY_URL names the bus (the scheme");
        b.AppendLine("// selects the transport; unset, no push) and CQRS_TELEMETRY_INTERVAL the seconds between snapshots (15).");
        b.AppendLine("// A bad setting refuses to start; an unreachable bus never affects /healthz or /readyz.");
        b.AppendLine("TelemetryPublisher? telemetry = null;");
        b.AppendLine("try");
        b.AppendLine("{");
        b.AppendLine("    var telemetrySettings = TelemetrySettings.FromEnvironment();");
        b.AppendLine("    if (telemetrySettings.Url is { } telemetryUrl)");
        b.AppendLine("    {");
        b.AppendLine("        var transport = NatsTelemetryTransport.Register(new TelemetryTransports()).Create(telemetryUrl, Console.WriteLine);");
        b.AppendLine("        telemetry = new TelemetryPublisher(health, transport, telemetrySettings.Interval, Console.WriteLine);");
        b.AppendLine("    }");
        b.AppendLine("}");
        b.AppendLine("catch (InvalidTelemetrySettingException ex)");
        b.AppendLine("{");
        b.AppendLine("    Console.Error.WriteLine(ex.Message);");
        b.AppendLine("    return 1;");
        b.AppendLine("}");
        b.AppendLine();
        b.AppendLine("// DOTNETCQRS_IDEMPOTENCY_RETENTION_DAYS: how long the gateway keeps an answer an Idempotency-Key may replay");
        b.AppendLine("// (default 7, the least the gateway contract allows; anything else refuses to start).");
        b.AppendLine("TimeSpan idempotencyRetention;");
        b.AppendLine("try");
        b.AppendLine("{");
        b.AppendLine("    idempotencyRetention = IdempotencyRetention.FromEnvironment();");
        b.AppendLine("}");
        b.AppendLine("catch (InvalidIdempotencySettingException ex)");
        b.AppendLine("{");
        b.AppendLine("    Console.Error.WriteLine(ex.Message);");
        b.AppendLine("    return 1;");
        b.AppendLine("}");
        b.AppendLine();
        b.AppendLine("// CQRS_OPS_URL: this node's ops port as readers reach it, carried in the writer heartbeat so a");
        b.AppendLine("// stale reader can ask whether this writer is up. Default http://<host>:<ops port>.");
        b.AppendLine("string opsUrl;");
        b.AppendLine("try");
        b.AppendLine("{");
        b.AppendLine("    opsUrl = OpsServer.AdvertisedUrl(Environment.GetEnvironmentVariable(OpsServer.UrlVariable),");
        b.AppendLine("        Environment.GetEnvironmentVariable(OpsServer.BindVariable), health.Host, opsServer.Address.Port);");
        b.AppendLine("}");
        b.AppendLine("catch (InvalidOpsUrlException ex)");
        b.AppendLine("{");
        b.AppendLine("    Console.Error.WriteLine(ex.Message);");
        b.AppendLine("    return 1;");
        b.AppendLine("}");
        b.AppendLine();
        b.AppendLine("var builder = WebApplication.CreateBuilder(args);");
        b.AppendLine("builder.Services.AddSingleton(nodeIdentity);");
        b.AppendLine("builder.Services.AddSingleton(health);");
        // The gateway records command outcomes into this (contract section 7).
        b.AppendLine("builder.Services.AddSingleton(health.Metrics);");
        b.AppendLine();
        b.AppendLine("IEventStore eventStore = postgres is not null");
        b.AppendLine("    ? await PostgresEventStore.OpenAsync(postgres)");
        b.AppendLine("    : isReader ? await SqliteEventStore.OpenReadOnlyAsync(eventsPath) : await SqliteEventStore.OpenAsync(eventsPath);");
        // A read-only replica can't hold checkpoints, and a shared Postgres log would mix a
        // reader's checkpoints with the writer's under the same consumer names.
        b.AppendLine("// Where the consumers keep their checkpoints and dead letters: beside the log on a writer; on a");
        b.AppendLine("// reader, whose log is the writer's, a node-local data/checkpoints.db.");
        b.AppendLine("IEventStore consumerState = isReader ? await SqliteEventStore.OpenAsync(Path.Combine(dataDir, \"checkpoints.db\")) : eventStore;");
        // /metrics: every committed event counts toward cqrs_events_appended_total, and the
        // dead-letter depth is read on each scrape (reads only; the ops port never writes).
        b.AppendLine("eventStore.Subscribe(_ => health.Metrics.EventAppended());");
        b.AppendLine("if (consumerState is IDeadLetterStore deadLetters)");
        b.AppendLine("    health.Metrics.SetDeadLetterDepth(async ct => (await deadLetters.ListDeadLettersAsync(ct: ct)).Count);");
        b.AppendLine("IReadModelStore readModelDb = sharedStores");
        b.AppendLine("    ? await PostgresReadModelStore.OpenInSchemaAsync(postgres!, \"read_models\")");
        b.AppendLine("    : await SqliteReadModelStore.OpenAsync(Path.Combine(dataDir, \"readmodel.db\"));");
        // Registered as a service so minimal API's parameter-source inference recognises
        // an IReadModelStore parameter (every ReadModelQueryGenerator-emitted route takes
        // one) as DI-resolved rather than an inferred request body -- unregistered, that
        // misinference throws at first-request endpoint-construction time and takes down
        // EVERY route on the app, not just the query ones (confirmed directly: a bare
        // MapCqrsGateway command POST 500s too, since CompositeEndpointDataSource builds
        // all endpoints together and one bad inference poisons the whole data source).
        b.AppendLine("builder.Services.AddSingleton<IReadModelStore>(readModelDb);");
        b.AppendLine();
        // Gateway contract G7: a writer's recorded answers outlive a restart, beside the event log.
        b.AppendLine("// Idempotency-Key: the answers a retry may replay, beside the event log (Postgres on a Postgres writer, else");
        b.AppendLine("// data/idempotency.db). A reader keeps none: it forwards the key to the writer, which decides.");
        b.AppendLine("if (!isReader)");
        b.AppendLine("{");
        b.AppendLine("    IIdempotencyStore idempotency = sharedStores");
        b.AppendLine("        ? await PostgresIdempotencyStore.OpenAsync(postgres!, idempotencyRetention)");
        b.AppendLine("        : await SqliteIdempotencyStore.OpenAsync(Path.Combine(dataDir, \"idempotency.db\"), idempotencyRetention);");
        b.AppendLine("    builder.Services.AddSingleton(idempotency);");
        b.AppendLine("}");
        b.AppendLine();
        // Gateway contract G2: who the caller is.
        b.AppendLine("// Who sends a command: a service account, by the token --issue-token printed, as Authorization: Bearer <token>.");
        b.AppendLine("// The account's name is the actor on its events; its role is issued under the claim named by Cqrs:RoleClaim");
        b.AppendLine("// (default \"role\"), which the command permissions read. No token, or one unknown or revoked: 401.");
        b.AppendLine("var roleClaim = builder.Configuration[\"Cqrs:RoleClaim\"] ?? \"role\";");
        b.AppendLine("builder.Services.AddAuthentication(ServiceTokenDefaults.Scheme).AddServiceTokens(new ServiceTokenStore(tokensPath), roleClaim);");
        b.AppendLine("builder.Services.AddAuthorization();");
        b.AppendLine();
        if (hasPii)
        {
            // One client and one reveal cache for the process. The cache is per-process by
            // design (never shared or persisted) and is emptied by the evictor below.
            b.AppendLine("var kms = new KmsClient(new HttpClient { BaseAddress = kmsBaseAddress });");
            b.AppendLine("var piiCache = new PiiRevealCache();");
            b.AppendLine("var subjects = new SubjectStatus(eventStore);");
            b.AppendLine("builder.Services.AddSingleton<IKmsClient>(kms);");
            b.AppendLine("builder.Services.AddSingleton(piiCache);");
            b.AppendLine();
        }
        b.AppendLine("var registry = new DeciderRegistry(eventStore);");
        foreach (var domain in mapped.Domains)
        {
            var aggregate = GenerationSupport.ExportName(domain.Aggregate);
            b.AppendLine(piiAggregates.Contains(domain.Aggregate)
                ? $"registry.Register({aggregate}Decider.Aggregate, {aggregate}Decider.Create(), new {aggregate}Decider.PiiProtector(kms, subjects, piiCache));"
                : $"registry.Register({aggregate}Decider.Aggregate, {aggregate}Decider.Create());");
        }
        if (hasPii)
        {
            // Erasure: POST /api/cqrs/dataSubject/{subjectId}/<command> through the gateway
            // below. Who may call it is the operator's auth decision, but unlike every other
            // command here it fails CLOSED: the gateway refuses the whole dataSubject aggregate
            // while no `authorize` policy is wired (see the MapCqrsGateway call below).
            b.AppendLine("registry.RegisterDataSubjects();");
        }
        b.AppendLine("builder.Services.AddSingleton(registry);");
        b.AppendLine();

        var projectionVars = new List<string>();
        foreach (var domain in mapped.Domains)
        {
            foreach (var readModel in domain.ReadModels)
            {
                var typeName = GenerationSupport.ExportName(readModel.Collection) + "Projection";
                var varName = readModel.Collection + "Projection";
                b.AppendLine($"var {varName} = new {typeName}(readModelDb);");
                b.AppendLine($"await {varName}.InitAsync();");
                projectionVars.Add(varName);
            }
        }
        b.AppendLine();

        // The tables must exist before the guard's triggers can be created on them, so
        // every projection's InitAsync runs first -- see samples/OrderFulfillment/
        // Program.cs:39-41's identical ordering comment.
        var tablesExpr = projectionVars.Count == 0
            ? "[]"
            : "[" + string.Join(", ", projectionVars.Select(v => $".. {v}.Tables")) + "]";
        b.AppendLine($"await readModelDb.InstallWriteGuardAsync({tablesExpr});");
        b.AppendLine();

        // A failing consumer blocks at that event and retries every pass, forever; the
        // engine's default logger discards that, so a stuck projection or reactor would be
        // invisible. The app's ILogger doesn't exist until builder.Build() below, so stderr.
        // Each line names the consumer and the event position it is stuck on.
        b.AppendLine("var engine = new ConsumerEngine(eventStore, consumerState, logger: Console.Error.WriteLine)");
        b.AppendLine("{");
        b.AppendLine("    LagThreshold = readiness.LagThreshold,");
        // A reaction that keeps failing is kept as a dead letter after this long, and its reactor goes on (v0.57.0).
        b.AppendLine("    // A reaction that keeps failing is kept as a dead letter after DOTNETCQRS_REACTION_RETRY_SECONDS (default");
        b.AppendLine("    // 3600), and its reactor goes on; replay it with --retry-dead-letter. Reactors run on the writer only.");
        b.AppendLine("    DeadLetters = isReader ? null : consumerState as IDeadLetterStore,");
        b.AppendLine("    RetryFor = readiness.ReactionRetryFor,");
        b.AppendLine("};");
        foreach (var v in projectionVars)
            b.AppendLine($"engine.Register({v});");
        var reactors = mapped.Domains.SelectMany(d => d.Reactors).ToList();
        if (reactors.Count > 0)
        {
            // A reaction dispatches a command: once, on the writer. On a reader it could only be
            // forwarded back there, so each reaction would run once per node.
            b.AppendLine("// Reactors dispatch commands, so they run on the writer only.");
            b.AppendLine("if (!isReader)");
            b.AppendLine("{");
            foreach (var reactor in reactors)
            {
                var typeName = GenerationSupport.ExportName(reactor.Name) + "Reactor";
                // Dispatched and dropped reactions go to stdout, so a rejected reaction is
                // visible rather than silently discarded.
                b.AppendLine($"    engine.Register(new ReactorConsumer(new {typeName}(), registry, Console.WriteLine));");
            }
            b.AppendLine("}");
        }
        // Live views: the live routes subscribe to the engine's read-model change feed.
        b.AppendLine("builder.Services.AddSingleton<IReadModelChangeFeed>(engine);");
        var searchIndexed = mapped.Domains
            .SelectMany(d => d.ReadModels.Where(rm => GenerationSupport.IndexedMatchFilters(rm).Any()).Select(rm => (Domain: d, ReadModel: rm)))
            .ToList();
        var hashIndexed = mapped.Domains
            .SelectMany(d => d.ReadModels.Where(rm => GenerationSupport.HashedMatchFilters(rm).Any()))
            .ToList();
        if (searchIndexed.Count > 0 || hashIndexed.Count > 0)
        {
            // pii contains filters keep a normalized PLAINTEXT index. It lives in its own file
            // so it can be left out of backups whole (rebuilt from the log), with its
            // consumers' checkpoints inside it, so losing the file means a rebuild rather than
            // a silently partial index. Attached to the read-model connection as "search" so
            // the query routes can select row keys from it.
            b.AppendLine("// The search store holds PLAINTEXT search indexes over personal data: exclude it from");
            b.AppendLine("// backups (search.db on SQLite; on Postgres the search schema, whose tables are unlogged, so");
            b.AppendLine("// only a pg_dump needs --exclude-schema=search). It is rebuilt from the event log whenever");
            b.AppendLine("// it is missing.");
            b.AppendLine("ISearchIndexStore searchStore;");
            b.AppendLine("if (sharedStores)");
            b.AppendLine("{");
            b.AppendLine("    searchStore = await PostgresSearchIndexStore.OpenAsync(postgres!);");
            b.AppendLine("}");
            b.AppendLine("else");
            b.AppendLine("{");
            b.AppendLine("    var searchPath = Path.Combine(dataDir, \"search.db\");");
            b.AppendLine("    searchStore = await SqliteSearchIndexStore.OpenAsync(searchPath);");
            b.AppendLine("    await SqliteSearchIndexStore.AttachAsync(readModelDb.Connection, searchPath);");
            b.AppendLine("}");
            b.AppendLine();
            // Fail closed: an index restored from a backup can hold people erased since, and only
            // the key service's ledger still knows who (SearchIndexErasurePurge's doc comment).
            b.AppendLine("// Before the index is read or served: drop anyone the key service has erased since this");
            b.AppendLine("// index last checked, which matters when it was restored from a backup older than an");
            b.AppendLine("// erasure. Refuses to start if the key service can't say.");
            b.AppendLine("try");
            b.AppendLine("{");
            b.AppendLine("    var purged = await searchStore.PurgeErasedSubjectsAsync(kms);");
            b.AppendLine("    if (purged > 0) Console.WriteLine($\"search index: removed {purged} row(s) of erased subjects\");");
            b.AppendLine("}");
            b.AppendLine("catch (Exception ex) when (ex is HttpRequestException or KmsProtocolException)");
            b.AppendLine("{");
            b.AppendLine("    Console.Error.WriteLine($\"Could not read the key service's erasure ledger, so the search index can't be checked for erased people: {ex.Message}\");");
            b.AppendLine("    return 1;");
            b.AppendLine("}");
            foreach (var (_, readModel) in searchIndexed)
            {
                var typeName = GenerationSupport.ExportName(readModel.Collection) + "SearchIndex";
                var varName = readModel.Collection + "SearchIndex";
                b.AppendLine($"var {varName} = new {typeName}(searchStore, kms, piiCache);");
                b.AppendLine($"await {varName}.InitAsync();");
                b.AppendLine($"engine.Register({varName}, searchStore);");
            }
        }
        if (hashIndexed.Count > 0)
        {
            // pii exact/prefix filters keep keyed hashes, in the same search.db. The
            // application has one HMAC index key at the facade, named by KMS_INDEX_KEY or, by
            // default, this project's name. Its version is read once, here: if ops has rotated
            // it, RegisterHashedSearchIndexAsync rebuilds each index at the new version while
            // searches stay on the old one, then switches over.
            b.AppendLine("var indexKeyName = Environment.GetEnvironmentVariable(\"KMS_INDEX_KEY\") is { Length: > 0 } configuredIndexKey");
            b.AppendLine($"    ? configuredIndexKey : \"{projectName}\";");
            b.AppendLine("if (!System.Text.RegularExpressions.Regex.IsMatch(indexKeyName, \"^[A-Za-z0-9][A-Za-z0-9._-]*$\"))");
            b.AppendLine("{");
            b.AppendLine("    Console.Error.WriteLine($\"KMS_INDEX_KEY '{indexKeyName}' is not a valid index key name (letters, digits, '.', '_', '-').\");");
            b.AppendLine("    return 1;");
            b.AppendLine("}");
            b.AppendLine("await kms.EnsureIndexKeyAsync(indexKeyName);");
            b.AppendLine("var indexKeyVersion = await kms.GetIndexKeyVersionAsync(indexKeyName);");
            b.AppendLine("var hashedIndexKey = new HashedIndexKey(indexKeyName);");
            b.AppendLine("builder.Services.AddSingleton(hashedIndexKey);");
            foreach (var readModel in hashIndexed)
            {
                var typeName = GenerationSupport.ExportName(readModel.Collection) + "HashedIndex";
                b.AppendLine($"await engine.RegisterHashedSearchIndexAsync(searchStore, hashedIndexKey, indexKeyVersion,");
                b.AppendLine($"    version => new {typeName}(searchStore, kms, indexKeyName, version, piiCache), Console.WriteLine);");
            }
        }
        if (hasPii)
        {
            // SubjectErased destroys the key (durable checkpoint) and empties this process's
            // cache (in-memory checkpoint, seeded from the destroyer's; see
            // RegisterPiiCacheEvictorAsync). The seed is read once, here, before the engine
            // starts; any position at or behind the destroyer's is safe.
            // Destroying a key is the writer's; every node empties its own reveal cache.
            b.AppendLine("if (!isReader) engine.Register(new SubjectKeyDestroyer(kms));");
            // Live views: the read models holding personal data, so their live viewers are pushed the redacted result.
            var piiTables = mapped.Domains.SelectMany(d => d.ReadModels).Where(rm => rm.Fields.Any(f => f.Pii))
                .Select(rm => rm.Collection).Distinct().ToList();
            b.AppendLine($"await engine.RegisterPiiCacheEvictorAsync(piiCache, consumerState, viewTables: {GenerationSupport.QuotedArray(piiTables)});");
        }
        b.AppendLine();

        // Health/telemetry section 4.6: the required dependencies, checked once before boot
        // completes (so none is unknown once the node serves) and then on a loop.
        b.AppendLine("// Required dependencies (/readyz): the event store, and the key service when the domain has");
        b.AppendLine("// personal data. Checked once now, then every DOTNETCQRS_DEPENDENCY_CHECK_SECONDS (default 5);");
        b.AppendLine("// down after DOTNETCQRS_DEPENDENCY_FAILURES (default 3) failures in a row.");
        b.AppendLine("var dependencies = new DependencyMonitor(readiness.DependencyFailures, Console.Error.WriteLine);");
        b.AppendLine("dependencies.Add(DependencyMonitor.EventStore, async ct => await eventStore.HeadPositionAsync(ct));");
        if (hasPii)
            b.AppendLine("dependencies.Add(DependencyMonitor.Kms, async ct => await kms.ListErasuresAsync(0, 1, ct));");
        // Health/telemetry section 5 and machine 4: a reader measures its replication by the age
        // of the writer's heartbeat row, and the writer (found through that row) is a required
        // dependency of every reader.
        b.AppendLine("// A reader: replication freshness from the writer heartbeat's age (stale past");
        b.AppendLine("// DOTNETCQRS_STALE_THRESHOLD_SECONDS, then split by whether the writer's /healthz answers), and");
        b.AppendLine("// the writer as a required dependency.");
        b.AppendLine("ReplicationMonitor? replication = null;");
        b.AppendLine("if (isReader && eventStore is IHeartbeatStore replicatedHeartbeat)");
        b.AppendLine("{");
        b.AppendLine("    replication = new ReplicationMonitor(replicatedHeartbeat, new HttpClient { Timeout = TimeSpan.FromSeconds(2) }, readiness.StaleThreshold);");
        b.AppendLine("    health.SetReplication(() => replication.Current);");
        b.AppendLine("    dependencies.Add(DependencyMonitor.Writer, replication.CheckWriterAsync);");
        b.AppendLine("    await replication.MeasureAsync();");
        b.AppendLine("}");
        b.AppendLine("health.SetDependencies(dependencies);");
        b.AppendLine("await dependencies.CheckAllAsync();");
        b.AppendLine();
        // Health/telemetry section 4.7: on SIGTERM readiness closes first (below), the host then
        // finishes its in-flight requests, and the consumers finish the event in hand. One drain
        // deadline covers all of it: Kestrel waits for requests that long, the consumers get what is left.
        b.AppendLine("// Shutdown (SIGTERM) drains: /readyz closes first, in-flight requests finish (up to");
        b.AppendLine("// DOTNETCQRS_DRAIN_DEADLINE_SECONDS, default 30), then each consumer finishes the event in hand.");
        b.AppendLine("builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = readiness.DrainDeadline);");
        b.AppendLine("var app = builder.Build();");
        b.AppendLine("app.UseAuthentication();");
        b.AppendLine("app.UseAuthorization();");
        b.AppendLine("var drainStartedAt = 0L;");
        b.AppendLine("app.Lifetime.ApplicationStopping.Register(() =>");
        b.AppendLine("{");
        b.AppendLine("    drainStartedAt = System.Diagnostics.Stopwatch.GetTimestamp();");
        b.AppendLine("    health.BeginDraining(Console.WriteLine);");
        b.AppendLine("    telemetry?.NotifyDraining();");
        b.AppendLine("});");
        b.AppendLine("_ = dependencies.RunAsync(readiness.DependencyCheckInterval, app.Lifetime.ApplicationStopping);");
        b.AppendLine("_ = engine.StartAsync(CancellationToken.None);");
        b.AppendLine("telemetry?.Start();");
        // Health/telemetry section 5: the writer heartbeats for readers; a reader measures it.
        b.AppendLine("// The writer heartbeat (a row beside the event log, never an event): readers measure their");
        b.AppendLine("// replication lag from its age.");
        b.AppendLine("_ = replication?.RunAsync(readiness.HeartbeatInterval, app.Lifetime.ApplicationStopping);");
        b.AppendLine("if (!isReader && eventStore is IHeartbeatStore heartbeatStore)");
        b.AppendLine("    _ = WriterHeartbeatLoop.RunAsync(heartbeatStore, nodeIdentity.NodeId, opsUrl, readiness.HeartbeatInterval,");
        b.AppendLine("        Console.Error.WriteLine, ct: app.Lifetime.ApplicationStopping);");
        // Machine 1's BootCompleted: the traffic port is listening and the consumers run, so
        // /readyz moves from starting to catching_up, then to ready once the read models are.
        b.AppendLine("// Boot is complete once the traffic port listens: /readyz moves from starting to catching_up,");
        b.AppendLine("// and opens when every read model is within threshold (or the catch-up deadline passes).");
        b.AppendLine("app.Lifetime.ApplicationStarted.Register(() => health.BeginCatchUp(engine.Status, readiness.CatchUpDeadline, Console.WriteLine));");
        // Generated.CommandAuthorization.AuthorizeAsync (Generated/CommandAuthorization.cs) is
        // wired whenever the document declares a command permission, so what the model says holds
        // with nothing to add. The role and own subject id come from claims named in configuration
        // (Cqrs:RoleClaim, Cqrs:SubjectClaim), so no claim type is baked into this generator or the
        // runtime (CommandAuthorizationGenerator's doc comment says why); the host can replace the
        // line. A document that declares none generates the gateway exactly as before.
        if (hasCommandPolicies)
        {
            b.AppendLine("// Who may send a command, as the document declares it (Generated/CommandAuthorization.cs), is enforced");
            b.AppendLine("// at the gateway below; a command that declares nothing is allowed to any service account. The caller's role");
            b.AppendLine("// and own subject id are claims of its token, named by Cqrs:RoleClaim (default \"role\") and");
            b.AppendLine("// Cqrs:SubjectClaim (default the name-identifier claim, the account's name). A token whose role may not");
            b.AppendLine("// send the command is refused (403).");
            b.AppendLine("string ResolveOwnRole(System.Security.Claims.ClaimsPrincipal user) => user.FindFirst(roleClaim)?.Value ?? \"\";");
        }
        if (hasCommandPolicies || hasStateOwners)
        {
            b.AppendLine("// An event's actor is the caller's own subject id too: an aggregate that knows its owner compares the two, and a");
            b.AppendLine("// read model's row is compared with the subject id, so one person has to be the same one to both. The id is kept");
            b.AppendLine("// in events for good: settle Cqrs:SubjectClaim before real people sign in.");
            b.AppendLine("var subjectClaim = builder.Configuration[\"Cqrs:SubjectClaim\"] ?? System.Security.Claims.ClaimTypes.NameIdentifier;");
            b.AppendLine("string ResolveOwnSubjectId(System.Security.Claims.ClaimsPrincipal user) => user.FindFirst(subjectClaim)?.Value ?? \"\";");
            b.AppendLine("string ResolveActor(System.Security.Claims.ClaimsPrincipal user) => ResolveOwnSubjectId(user) is { Length: > 0 } own ? own : CqrsGatewayEndpoints.DefaultResolveActor(user);");
        }
        if (hasPii)
        {
            b.AppendLine("// Erasure is permanent, so the gateway refuses every dataSubject command (RequestErasure, EraseSubject)");
            b.AppendLine("// while no `authorize` policy is wired, and this scaffold wires none of its own: erasure is closed by");
            b.AppendLine("// default, whatever the caller's token. Wire a policy saying who may send them. Generated.CommandAuthorization.AuthorizeAsync");
            b.AppendLine("// admits RequestErasure as the document's dataSubjects.erasure says (no one, without it) and refuses every");
            b.AppendLine("// other dataSubject command: allow erasing directly, holds or approvals in your own delegate around it.");
            b.AppendLine("// A request is recorded and nothing acts on it until something decides it: wire DotnetCqrs.Retention");
            b.AppendLine("// (RegisterErasureRetention) to govern requests.");
            b.AppendLine("// For a THROWAWAY LOCAL RUN ONLY, DOTNETCQRS_ALLOW_UNAUTHORIZED_ERASURE=1 lets any caller use them.");
            b.AppendLine("var allowUnauthorizedErasure = Environment.GetEnvironmentVariable(\"DOTNETCQRS_ALLOW_UNAUTHORIZED_ERASURE\") == \"1\";");
            b.AppendLine("if (allowUnauthorizedErasure)");
            b.AppendLine("    Console.Error.WriteLine(\"WARNING: DOTNETCQRS_ALLOW_UNAUTHORIZED_ERASURE=1 -- anyone can erase any data subject. Never set this outside a throwaway local run.\");");
        }
        b.AppendLine("// A reader decides nothing: it forwards each command, with its Authorization and Idempotency-Key, to the writer,");
        b.AppendLine("// which authenticates it, or refuses it (503). A writer requires a service token for every command.");
        b.AppendLine("if (isReader)");
        b.AppendLine("    app.MapCqrsGateway(forward: writerUrl is not null");
        b.AppendLine("        ? CqrsGatewayEndpoints.ForwardTo(new HttpClient { BaseAddress = writerUrl })");
        b.AppendLine("        : CqrsGatewayEndpoints.RefuseReadOnly);");
        b.AppendLine("else");
        if (hasCommandPolicies)
        {
            // dataSubject keeps exactly the refusal (or the throwaway-run opening) it had with no
            // hook: who may erase whom stays the host's own decision, never this wiring's.
            var erasureOpen = hasPii ? "allowUnauthorizedErasure" : "false";
            b.AppendLine("    app.MapCqrsGateway(resolveActor: ResolveActor, authorize: (user, aggregate, command, aggregateId, payload, ct) =>");
            b.AppendLine("        string.Equals(aggregate, Generated.CommandAuthorization.DataSubjectAggregate, StringComparison.OrdinalIgnoreCase)");
            b.AppendLine($"            ? ({erasureOpen} ? Task.FromResult(true) : throw new CommandForbiddenException(");
            b.AppendLine("                \"erasure commands are refused until the host wires an authorize policy deciding who may send them; nothing was recorded\"))");
            b.AppendLine("            : Generated.CommandAuthorization.AuthorizeAsync(user, aggregate, command, aggregateId, payload,");
            b.AppendLine("                readModelDb, ResolveOwnRole, ResolveOwnSubjectId, ct)).RequireAuthorization();");
        }
        else
        {
            var actor = hasStateOwners ? "resolveActor: ResolveActor" : "";
            b.AppendLine(hasPii
                ? $"    app.MapCqrsGateway({(actor == "" ? "" : actor + ", ")}authorize: allowUnauthorizedErasure ? (_, _, _, _, _, _) => Task.FromResult(true) : null).RequireAuthorization();"
                : $"    app.MapCqrsGateway({actor}).RequireAuthorization();");
        }
        // QUESTIONS GM5 (b) (the venture hub, 2026-12-22): the writer replays dead letters when asked over HTTP.
        b.AppendLine("// Dead-letter replay, which --retry-dead-letter calls: on the writer only, open only to a service token whose");
        b.AppendLine("// account has the role cqrs-operator. Each replay starts at once, and its outcome is the answer.");
        b.AppendLine("if (!isReader && consumerState is IDeadLetterStore replayStore)");
        b.AppendLine("    app.MapDeadLetterReplay(engine, replayStore);");
        // Each Map{Model}Route() below (ReadModelQueryGenerator) takes its own optional
        // `resolveOwnRole` for a read model declaring `requiredRole` (schema 2.7.0) --
        // same "left unset here, wired by the operator" posture as authorize/resolveActor
        // above, e.g. `app.Map{Model}Route(resolveOwnRole: resolveOwnRole);` once the
        // operator has a real one. Unset (the default below), every route stays open
        // regardless of any declared requiredRole -- unchanged behavior from before this
        // capability existed, same "generated code is a scaffold" posture throughout.
        // A read model searchable by a personal field takes refusePersonalTermsInUrl (ReadModelQueryGenerator),
        // read from configuration and off by default: turn it on once every caller sends such a search as a POST.
        if (mapped.Domains.SelectMany(d => d.ReadModels).Any(rm => GenerationSupport.PersonalSearchParams(rm).Count > 0))
        {
            b.AppendLine("// A read-model query can be a POST with its terms in a JSON body, so a search by a personal field (an email");
            b.AppendLine("// address) need not be in a URL. Cqrs:RefusePersonalTermsInUrl=true refuses such a search sent as a GET (400,");
            b.AppendLine("// telling the caller to POST). Off by default: turn it on once every caller has moved to POST.");
            b.AppendLine("var refusePersonalTermsInUrl = builder.Configuration.GetValue<bool>(\"Cqrs:RefusePersonalTermsInUrl\");");
        }
        foreach (var domain in mapped.Domains)
        {
            foreach (var readModel in domain.ReadModels)
            {
                var typeName = GenerationSupport.ExportName(readModel.Collection);
                // Schema 3.8.0 access rules fail closed: unlike requiredRole alone, such a route
                // refuses every query until the operator wires both hooks.
                if (readModel.HasAccessRules)
                    b.AppendLine($"// {readModel.Collection}: declares who may read which rows (schema 3.8.0), so it refuses every query " +
                        "until resolveOwnRole and resolveSubjectId are both wired.");
                b.AppendLine(GenerationSupport.PersonalSearchParams(readModel).Count > 0
                    ? $"app.Map{typeName}Route(refusePersonalTermsInUrl: refusePersonalTermsInUrl);"
                    : $"app.Map{typeName}Route();");
                // The same query as a live view (SSE), wired with the same hooks.
                b.AppendLine($"app.Map{typeName}LiveRoute();");
            }
        }
        b.AppendLine();
        b.AppendLine("await app.RunAsync();");
        // RunAsync returns once Kestrel has finished its in-flight requests (or the deadline passed).
        b.AppendLine();
        b.AppendLine("// The traffic port has drained. Now the consumers stop, within what is left of the drain deadline;");
        b.AppendLine("// the ops port keeps answering (not_ready, draining) until the process ends.");
        b.AppendLine("var drainLeft = drainStartedAt == 0 ? readiness.DrainDeadline");
        b.AppendLine("    : readiness.DrainDeadline - System.Diagnostics.Stopwatch.GetElapsedTime(drainStartedAt);");
        b.AppendLine("if (!await engine.StopAsync(drainLeft))");
        b.AppendLine("    Console.Error.WriteLine(\"drain deadline reached: consumers were stopped mid-event and will redo it on restart\");");
        b.AppendLine("// The final telemetry snapshot (draining) goes out before the process ends, bounded by its one-second timeout.");
        b.AppendLine("if (telemetry is not null) await telemetry.DisposeAsync();");
        b.AppendLine("Console.WriteLine(\"drained; exiting\");");
        b.AppendLine("return 0;");

        return new GeneratedFile("Program.cs", b.ToString());
    }
}
