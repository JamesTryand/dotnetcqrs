using System.Text.Json;
using System.Text.Json.Nodes;
using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Generation;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Edges;
using DotnetCqrs.EventStore;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>
/// Coordinating document 0.4.0: a target id of several fields is their values joined, each escaped, and an edge may
/// derive the id it makes and the source event's position in its stream into command fields. The example and its
/// values are eventmodelschema's architecture-check.test.js's and pocketcqrs's (architecture_derived_test.go,
/// edges_test.go), so the three implementations join alike.
/// </summary>
public class ArchitectureEdgesJoinedTests
{
    private const string LendingJoined = """
        {
          "eventModelingSchemaVersion": "6.1.0", "id": "lending", "name": "Lending",
          "swimlanes": [{ "id": "lending", "name": "Lending", "kind": "system" }],
          "events": {
            "borrower-registered": { "name": "Borrower Registered", "swimlaneId": "lending", "aggregate": "borrower",
              "fields": [{ "name": "borrowerId", "type": "string", "idAttribute": true }, { "name": "branchId", "type": "string" },
                         { "name": "joinedAt", "type": "integer", "optional": true }] }
          },
          "commands": {
            "register-borrower": { "name": "Register Borrower", "aggregate": "borrower", "public": { "version": 1 },
              "fields": [{ "name": "borrowerId", "type": "string", "idAttribute": true }, { "name": "branchId", "type": "string" },
                         { "name": "joinedAt", "type": "integer", "optional": true }] }
          },
          "slices": [{ "id": "register", "name": "Register a borrower", "pattern": "stateChange", "swimlaneId": "lending",
            "status": "created", "commandId": "register-borrower", "eventIds": ["borrower-registered"], "scenarios": [] }]
        }
        """;

    private const string JoinedEdge = """
        { "id": "member-becomes-borrower", "kind": "internal",
          "from": { "system": "members", "event": "member-joined", "version": 1 },
          "to": { "system": "lending", "command": "register-borrower" },
          "targetId": ["branchId", "memberId"], "fields": { "branchId": "branchId" },
          "derived": { "borrowerId": "targetId", "joinedAt": "sequence" },
          "examples": [{ "name": "the joined id and the position cross", "sequence": 4,
            "given": { "memberId": "m:1%", "branchId": "north", "email": "reader@example.org" },
            "then": { "targetId": "north:m%3A1%25", "fields": { "borrowerId": "north:m%3A1%25", "branchId": "north", "joinedAt": 4 } } }] }
        """;

    private static SystemEdges EdgesOf(string edge, string system)
    {
        var dir = Directory.CreateTempSubdirectory("architecture-edges-joined-").FullName;
        File.WriteAllText(Path.Combine(dir, "members.eventmodel.json"), ArchitectureEdgesTests.Members);
        File.WriteAllText(Path.Combine(dir, "lending.eventmodel.json"), LendingJoined);
        var arch = Path.Combine(dir, "library.architecture.json");
        File.WriteAllText(arch, $$"""
            { "architectureSchemaVersion": "0.4.0", "id": "library", "name": "Library",
              "systems": { "members": { "name": "Members", "document": { "path": "members.eventmodel.json" } },
                           "lending": { "name": "Lending", "document": { "path": "lending.eventmodel.json" } } },
              "edges": [{{edge}}] }
            """);
        var docPath = Path.Combine(dir, system + ".eventmodel.json");
        return ArchitectureEdges.For(arch, system, DocumentLoader.LoadFromFile(docPath), docPath);
    }

    [Fact]
    public void A_target_of_several_fields_and_the_derived_fields_are_read_and_the_example_holds()
    {
        var e = Assert.Single(EdgesOf(JoinedEdge, "lending").In);

        Assert.Equal("", e.TargetField);
        Assert.Equal(["branchId", "memberId"], e.TargetFields!);
        Assert.Equal("targetId", e.Derived!["borrowerId"]);
        Assert.Equal("sequence", e.Derived!["joinedAt"]);
        Assert.True(Assert.Single(EdgesOf(JoinedEdge, "lending").Examples).Passed);
        // the sender publishes both fields the id is made of
        Assert.Equal(["branchId", "memberId"], Assert.Single(EdgesOf(JoinedEdge, "members").Out).Fields);
    }

    [Fact]
    public void An_edge_without_the_additions_is_generated_as_before()
    {
        var plain = """
            { "id": "member-becomes-borrower", "kind": "internal",
              "from": { "system": "members", "event": "member-joined", "version": 1 },
              "to": { "system": "lending", "command": "register-borrower" },
              "targetId": "memberId", "fields": { "borrowerId": "memberId", "branchId": "branchId" } }
            """;

        var code = EdgesGenerator.Generate(EdgesOf(plain, "lending")).Source;

        Assert.DoesNotContain("TargetFields", code);
        Assert.DoesNotContain("Derived", code);
    }

    [Theory]
    [InlineData("\"joinedAt\": \"sequence\" }", "\"joinedAt\": \"sequence\", \"position\": \"sequence\" }", "command \"register-borrower\" has no field \"position\"")]
    [InlineData("\"fields\": { \"branchId\": \"branchId\" }", "\"fields\": { \"branchId\": \"branchId\", \"borrowerId\": \"memberId\" }", "\"borrowerId\" is both mapped from \"memberId\" and derived")]
    [InlineData("\"joinedAt\": \"sequence\" }", "\"joinedAt\": \"sequence\", \"branchId\": \"sequence\" }", "\"branchId\" is string, but the sequence is one integer")]
    [InlineData("\"joinedAt\": \"sequence\" }", "\"joinedAt\": \"targetId\" }", "\"joinedAt\" is integer, but the targetId is one string")]
    [InlineData("\"joinedAt\": \"sequence\" }", "\"joinedAt\": \"position\" }", "which is neither \"targetId\" nor \"sequence\"")]
    [InlineData("\"sequence\": 4,", "", "carries no sequence")]
    [InlineData("\"branchId\": \"north\", \"email\"", "\"branchId\": \"\", \"email\"", "is empty, so the command has no target")]
    public void What_a_derived_field_may_not_be_is_refused(string from, string to, string want)
    {
        var broken = JoinedEdge.Replace(from, to);
        Assert.NotEqual(JoinedEdge, broken);

        var ex = Assert.Throws<DocumentMappingException>(() => EdgesOf(broken, "lending"));

        Assert.Contains(ex.Report.Errors, e => e.Contains(want));
    }

    [Fact(Timeout = 120000)]
    public async Task The_generated_tables_compile_and_join_as_the_example_says()
    {
        var file = EdgesGenerator.Generate(EdgesOf(JoinedEdge, "lending"));
        const string program = """
            using System.Text.Json.Nodes;
            using DotnetCqrs.Edges;
            var m = new EdgeMessage("ev-1", "members", "member-joined", 1,
                (JsonObject)JsonNode.Parse("{\"memberId\":\"m:1%\",\"branchId\":\"north\"}")!, null, 4);
            var c = Edges.Find(Generated.SystemEdgeTables.In, m)[0].Translate(m)!;
            Console.Write($"{c.Aggregate} {c.Id} {c.Command.Name} {c.Command.Payload}");
            """;

        var (ok, output) = await InMemoryProgram.RunAsync([file], program);

        Assert.True(ok, output);
        Assert.Equal("""borrower north:m%3A1%25 RegisterBorrower {"borrowerId":"north:m%3A1%25","branchId":"north","joinedAt":4}""", output.Trim());
    }

    [Fact]
    public void Joined_values_never_make_one_id_and_a_number_is_written_plainly()
    {
        Assert.NotEqual(DotnetCqrs.Edges.Edges.JoinTarget(["a:b", "c"]), DotnetCqrs.Edges.Edges.JoinTarget(["a", "b:c"]));
        Assert.NotEqual(DotnetCqrs.Edges.Edges.JoinTarget(["a%3Ab", "c"]), DotnetCqrs.Edges.Edges.JoinTarget(["a:b", "c"]));
        var month = new EdgeIn("e", "s", "x", 1, "usage", "RecordUsage", "", new Dictionary<string, string>(), ["entitlementId", "period"]);
        var m = new EdgeMessage("ev", "s", "x", 1, (JsonObject)JsonNode.Parse("""{"entitlementId":"s1:cus_a","period":202612}""")!);
        Assert.Equal("s1%3Acus_a:202612", month.Translate(m)!.Id);
    }

    [Fact]
    public void A_message_without_a_sequence_is_not_translated_on_an_edge_deriving_one()
    {
        var e = Assert.Single(EdgesOf(JoinedEdge, "lending").In);
        var m = new EdgeMessage("ev-1", "members", "member-joined", 1, (JsonObject)JsonNode.Parse("""{"memberId":"m-1","branchId":"north"}""")!);

        Assert.Throws<EdgeSequenceMissingException>(() => e.Translate(m));
    }

    [Fact]
    public void Publish_carries_the_stream_position_never_the_stores_and_an_old_message_still_reads()
    {
        var o = new EdgeOut("MemberJoined", "members", "member-joined", 1, ["branchId", "memberId"]);
        var ev = new Event(90, "ev-1", "member", "m-1", 7, "MemberJoined", """{"memberId":"m-1","branchId":"north"}""", "{}", "2026-12-22T00:00:00Z");

        var m = DotnetCqrs.Edges.Edges.Publish([o], ev)!;

        Assert.Equal(7, m.Sequence);
        var back = JsonSerializer.Deserialize<EdgeMessage>(JsonSerializer.Serialize(m))!;
        Assert.Equal(7, back.Sequence);
        var old = JsonSerializer.Deserialize<EdgeMessage>("""{"id":"e","system":"s","event":"x","version":1,"data":{}}""")!;
        Assert.Null(old.Sequence);
        Assert.DoesNotContain("sequence", JsonSerializer.Serialize(old));
    }
}
