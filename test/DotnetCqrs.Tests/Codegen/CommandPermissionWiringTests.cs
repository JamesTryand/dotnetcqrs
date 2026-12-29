using System.Text.Json.Nodes;
using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Generation;
using DotnetCqrs.Codegen.Mapping;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>
/// A document that says who may send a command gets that enforced by the generated host with nothing to wire: its
/// Program.cs passes the generated CommandAuthorization to MapCqrsGateway, reading the caller's role and own subject
/// id from claims named in configuration. A document that says nothing generates the gateway exactly as before.
/// </summary>
public class CommandPermissionWiringTests
{
    private static string TestDataPath(string fileName) =>
        Path.Combine(AppContext.BaseDirectory, "Codegen", "TestData", fileName);

    private static string RepoRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "dotnetcqrs.slnx")))
            dir = dir.Parent;
        return dir?.FullName ?? throw new InvalidOperationException("could not locate repo root (dotnetcqrs.slnx)");
    }

    private static string ProgramFor(string fixture, IReadOnlyDictionary<string, string>? overrides = null)
    {
        overrides ??= new Dictionary<string, string>();
        var doc = DocumentLoader.LoadFromFile(TestDataPath(fixture));
        var mapped = DocumentMapper.Map(doc, new MappingOptions { AggregateOverrides = overrides });
        return HostProjectGenerator
            .Generate(doc, mapped, "Host", Path.Combine(RepoRoot(), "src", "DotnetCqrs", "DotnetCqrs.csproj"), overrides)
            .Single(f => f.Name == "Program.cs").Source;
    }

    [Fact]
    public void A_document_with_command_permissions_wires_them_into_the_gateway()
    {
        var program = ProgramFor("state-ownership.json");

        Assert.Contains("var roleClaim = builder.Configuration[\"Cqrs:RoleClaim\"] ?? \"role\";", program);
        Assert.Contains("authorize: (user, aggregate, command, aggregateId, payload, ct) =>", program);
        Assert.Contains("Generated.CommandAuthorization.AuthorizeAsync(user, aggregate, command, aggregateId, payload,", program);
        Assert.Contains("readModelDb, ResolveOwnRole, ResolveOwnSubjectId, ct), requests: Generated.CommandRequests.All).RequireAuthorization();", program);
        // dataSubject keeps the refusal it had with no hook (no personal data here, so no throwaway switch).
        Assert.Contains("? (false ? Task.FromResult(true) : throw new CommandForbiddenException(", program);
        Assert.DoesNotContain("app.MapCqrsGateway();", program);
    }

    /// <summary>
    /// An owner is compared with the caller in two places: a read model's row with the caller's own subject id
    /// (requiredOwnership.via), and an aggregate's own state with the command's actor (stateField). One function
    /// answers both, so nobody is one person to the first and another to the second.
    /// </summary>
    [Fact]
    public void A_generated_hosts_actor_is_the_callers_own_subject_id()
    {
        var program = ProgramFor("state-ownership.json");
        Assert.Contains("string ResolveOwnSubjectId(System.Security.Claims.ClaimsPrincipal user) => CqrsGatewayEndpoints.SubjectId(user, builder.Configuration[\"Cqrs:SubjectClaim\"]);", program);
        Assert.Contains("readModelDb, ResolveOwnRole, ResolveOwnSubjectId, ct), requests: Generated.CommandRequests.All).RequireAuthorization();", program);
        Assert.Contains("app.MapCqrsGateway(resolveActor: ResolveOwnSubjectId, authorize: (user, aggregate, command, aggregateId, payload, ct) =>", program);

        // an owner an aggregate decides is enough: nothing else need be declared
        var node = JsonNode.Parse(File.ReadAllText(TestDataPath("state-ownership.json")))!;
        foreach (var (_, command) in node["commands"]!.AsObject())
        {
            command!.AsObject().Remove("requiredRole");
            command.AsObject().Remove("fieldGatedRole");
            command.AsObject().Remove("scope");
            if (command["requiredOwnership"]?["via"] is not null) command.AsObject().Remove("requiredOwnership");
        }
        var doc = DocumentLoader.Parse(node.ToJsonString());
        var none = new Dictionary<string, string>();
        var alone = HostProjectGenerator.Generate(doc, DocumentMapper.Map(doc), "Host",
            Path.Combine(RepoRoot(), "src", "DotnetCqrs", "DotnetCqrs.csproj"), none).Single(f => f.Name == "Program.cs").Source;
        Assert.Contains("app.MapCqrsGateway(resolveActor: ResolveOwnSubjectId, requests: Generated.CommandRequests.All).RequireAuthorization();", alone);
    }

    [Fact]
    public void Every_generated_writer_requires_a_service_token_and_issues_the_role_under_the_configured_claim()
    {
        foreach (var program in new[] { ProgramFor("state-ownership.json"),
                     ProgramFor("order-fulfillment.json", new Dictionary<string, string> { ["notify-shipping-partner"] = "ShippingNotification" }) })
        {
            // The host's own commands for service accounts run before anything binds or opens.
            Assert.True(program.IndexOf("ServiceTokenCommand.Handles(args)", StringComparison.Ordinal)
                < program.IndexOf("OpsServer.StartAsync", StringComparison.Ordinal));
            Assert.Contains("var roleClaim = builder.Configuration[\"Cqrs:RoleClaim\"] ?? \"role\";", program);
            Assert.Contains("builder.Services.AddAuthentication(ServiceTokenDefaults.Scheme).AddServiceTokens(new ServiceTokenStore(tokensPath), roleClaim);", program);
            Assert.Contains("app.UseAuthentication();", program);
            Assert.Contains("IdempotencyRetention.FromEnvironment()", program);
            Assert.Contains("await SqliteIdempotencyStore.OpenAsync(Path.Combine(dataDir, \"idempotency.db\"), idempotencyRetention)", program);
            Assert.Contains("await PostgresIdempotencyStore.OpenAsync(postgres!, idempotencyRetention)", program);
            // a reader forwards, and its writer authenticates
            Assert.Contains("    app.MapCqrsGateway(forward: writerUrl is not null", program);
            Assert.Contains("        : CqrsGatewayEndpoints.RefuseReadOnly);", program);
        }
    }

    [Fact]
    public void A_document_without_command_permissions_generates_the_gateway_as_before()
    {
        var program = ProgramFor("order-fulfillment.json",
            new Dictionary<string, string> { ["notify-shipping-partner"] = "ShippingNotification" });

        Assert.DoesNotContain("ResolveOwnRole", program);
        Assert.DoesNotContain("Cqrs:SubjectClaim", program);
        // its personal data keeps the erasure switch exactly as it was; every command still needs a service token
        Assert.Contains("app.MapCqrsGateway(authorize: allowUnauthorizedErasure ? (_, _, _, _, _, _) => Task.FromResult(true) : null, requests: Generated.CommandRequests.All).RequireAuthorization();", program);
    }

    /// <summary>What each command must carry is what the document does not call optional, and the id it is sent to.</summary>
    [Fact]
    public void A_generated_host_checks_what_each_command_must_carry()
    {
        var node = JsonNode.Parse(File.ReadAllText(TestDataPath("state-ownership.json")))!;
        var fields = node["commands"]!.AsObject().First().Value!["fields"]!.AsArray();
        fields[0]!["idAttribute"] = true;
        fields.Add(JsonNode.Parse("""{"name":"reason","type":"string"}"""));
        fields.Add(JsonNode.Parse("""{"name":"remark","type":"string","optional":true}"""));
        var id = fields[0]!["name"]!.GetValue<string>();
        // its scenarios send it too: what one that is accepted leaves out would not be needed
        foreach (var scenario in node["slices"]!.AsArray().SelectMany(s => s!["scenarios"]!.AsArray()))
            if (scenario!["when"]?["commandId"]?.GetValue<string>() == node["commands"]!.AsObject().First().Key && scenario["when"]!["data"] is JsonObject sent)
                sent["reason"] = "x";
        var mapped = DocumentMapper.Map(DocumentLoader.Parse(node.ToJsonString()));

        var (aggregate, command) = mapped.Domains.SelectMany(d => d.Commands.Select(c => (d.Aggregate, c))).Single(x => x.c.Needs.Contains("reason"));
        Assert.Equal(id, command.IdField);
        Assert.Contains("branchId", command.Needs);
        Assert.DoesNotContain("remark", command.Needs);
        Assert.Contains($"{{ \"{aggregate}\", \"{command.Name}\", \"{id}\", [{string.Join(", ", command.Needs.Select(n => $"\"{n}\""))}] }},", CommandRequestsGenerator.Generate(mapped.Domains).Source);
    }

    private const string RoleProgram = """
        using System.Security.Claims;
        using System.Text.Json;

        ClaimsPrincipal As(string role) => new(new ClaimsIdentity(new[] { new Claim("role", role) }, "test"));
        string Role(ClaimsPrincipal u) => u.FindFirst("role")?.Value ?? "";
        var payload = JsonDocument.Parse("{}").RootElement;
        async Task Check(string label, ClaimsPrincipal user, string aggregate, string command) =>
            Console.WriteLine($"{label} {await Generated.CommandAuthorization.AuthorizeAsync(user, aggregate, command, "l1", payload, null!, Role, _ => "")}");

        await Check("coordinator", As("coordinator"), "loanRequest", "RequestLoan");
        await Check("member", As("member"), "loanRequest", "RequestLoan");
        await Check("member-lowercase", As("member"), "loanrequest", "requestloan");
        await Check("member-undeclared", As("member"), "branch", "JoinBranch");
        await Check("anonymous", new ClaimsPrincipal(new ClaimsIdentity()), "loanRequest", "RequestLoan");
        Console.WriteLine("DONE");
        """;

    [Fact(Timeout = 180000)]
    [Trait("Category", "Compiles")]
    public async Task The_generated_table_checks_the_role_whatever_the_spelling_and_leaves_undeclared_commands_open()
    {
        var node = JsonNode.Parse(File.ReadAllText(TestDataPath("state-ownership.json")))!;
        node["commands"]!["request-loan"]!["requiredRole"] = "coordinator";
        var mapped = DocumentMapper.Map(DocumentLoader.Parse(node.ToJsonString()));
        var files = mapped.Domains.SelectMany(CSharpGenerator.Generate).Append(CommandAuthorizationGenerator.Generate(mapped.Domains));

        var (success, output) = await InMemoryProgram.RunAsync(files, RoleProgram);

        Assert.True(success, output);
        Assert.Contains("coordinator True", output);
        Assert.Contains("member False", output);
        Assert.Contains("member-lowercase False", output);
        Assert.Contains("member-undeclared True", output);
        Assert.Contains("anonymous False", output);
        Assert.Contains("DONE", output);
    }
}
