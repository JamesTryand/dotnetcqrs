using System.Text.Json.Nodes;
using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Generation;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Codegen.Verification;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>Schema 6.5.0 <c>forEach</c>, <c>automation</c> scenarios, and an automation that sends a command another slice
/// defines, on eventmodelschema's own example.</summary>
[Trait("Category", "Compiles")]
public class ForEachTests
{
    private static JsonNode Example() =>
        JsonNode.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Codegen", "TestData", "for-each-row.json")))!;

    private static JsonNode Automation(JsonNode doc) => doc["slices"]!.AsArray().Single(s => (string?)s!["pattern"] == "automation")!;

    [Fact(Timeout = 120000)]
    public async Task Verify_checks_every_command_the_automation_sends()
    {
        var node = Example();
        var wrong = Automation(node)["scenarios"]![0]!.DeepClone();
        wrong["id"] = "wrong";
        wrong["then"]!["commands"]!.AsArray().RemoveAt(1);
        Automation(node)["scenarios"]!.AsArray().Add(wrong);
        var doc = DocumentLoader.Parse(node.ToJsonString());

        var results = (await ScenarioVerifier.VerifyAsync(doc, DocumentMapper.Map(doc))).ToDictionary(r => r.ScenarioId);

        foreach (var id in new[] { "every-member", "no-members", "leaves" })
            Assert.True(results[id].Passed, results[id].Detail);
        Assert.False(results["wrong"].Passed);
        Assert.Contains("sent but not expected: EndMembership to \"m4\"", results["wrong"].Detail);
    }

    [Fact(Timeout = 120000)]
    public async Task A_value_an_event_sets_is_matched_too()
    {
        var node = Example();
        node["readModels"]!["memberships"]!["fields"]!.AsArray().Add(JsonNode.Parse(
            """{"name":"status","type":"string","derivation":{"kind":"byEvent","values":{"member-joined":"active"}}}"""));
        node["events"]!["club-closed"]!["fields"]!.AsArray().Add(JsonNode.Parse("""{"name":"ending","type":"string"}"""));
        Automation(node)["forEach"]!["match"]!["status"] = "ending";
        Automation(node)["scenarios"]![0]!["given"]!.AsArray()[^1]!["data"]!["ending"] = "active";
        var doc = DocumentLoader.Parse(node.ToJsonString());

        var results = (await ScenarioVerifier.VerifyAsync(doc, DocumentMapper.Map(doc))).ToDictionary(r => r.ScenarioId);

        Assert.True(results["every-member"].Passed, results["every-member"].Detail);
    }

    [Fact]
    public void The_command_is_generated_once_and_the_reactor_never_reads_the_read_model()
    {
        var domains = DocumentMapper.Map(DocumentLoader.Parse(Example().ToJsonString())).Domains;

        Assert.Single(domains.SelectMany(d => d.Commands), c => c.Name == "EndMembership");
        var reactor = domains.SelectMany(CSharpGenerator.Generate).Single(f => f.Name == "EndOnCloseReactor.cs").Source;
        Assert.Contains("IRowReactor", reactor);
        Assert.DoesNotContain("IReadModelStore", reactor);
    }

    [Theory]
    [InlineData("target", "needs its targetIdField \"nope\" to be a field of read model \"memberships\"")]
    [InlineData("match", "matches \"clubId\" to \"nope\", which is not a field of trigger event \"club-closed\"")]
    [InlineData("hand", "whose projection is hand-written")]
    [InlineData("toggle", "uses \"clubId\" of read model \"memberships\", which is worked out rather than copied")]
    [InlineData("results", "are not that slice's eventIds (membership-ended)")]
    [InlineData("trigger", "the last event an automation scenario gives must be one of its triggers")]
    public void The_mapper_refuses_a_for_each_it_cannot_make(string broken, string want)
    {
        var node = Example();
        var slice = Automation(node);
        var memberships = node["readModels"]!["memberships"]!;
        switch (broken)
        {
            case "target": slice["targetIdField"] = "nope"; break;
            case "match": slice["forEach"]!["match"]!["clubId"] = "nope"; break;
            case "hand": memberships["projection"] = "hand"; break;
            case "toggle":
                memberships["fields"]![1]!["type"] = "boolean";
                memberships["fields"]![1]!["derivation"] = JsonNode.Parse(
                    """{"kind":"toggle","onEventIds":["member-joined"],"offEventIds":["membership-ended"]}""");
                break;
            case "results": slice["resultEventIds"] = new JsonArray("member-joined"); break;
            case "trigger": slice["scenarios"]![0]!["given"]!.AsArray().RemoveAt(5); break;
        }
        var doc = DocumentLoader.Parse(node.ToJsonString());

        var ex = Assert.Throws<DocumentMappingException>(() => DocumentMapper.Map(doc));

        Assert.Contains(ex.Report.Errors, e => e.Contains(want));
    }
}
