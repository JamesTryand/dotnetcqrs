using System.Text.Json;
using System.Text.Json.Nodes;
using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Codegen.Verification;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>Schema 6.10.0: a row that two records may write says why, a scenario says whether a field was cleared or left out, and the
/// order of a document's slices means nothing. On eventmodelschema's own examples, as pocketcqrs tests them.</summary>
[Trait("Category", "Compiles")]
public class SharedRowsAndUnsetTests
{
    private static string Folder => Path.Combine(AppContext.BaseDirectory, "Codegen", "TestData");

    private static JsonNode Example(string name) => JsonNode.Parse(File.ReadAllText(Path.Combine(Folder, name + ".json")))!;

    private static MappingResult Map(JsonNode node) => DocumentMapper.Map(DocumentLoader.Parse(node.ToJsonString()));

    [Fact(Timeout = 120000)]
    public async Task An_automation_drawn_before_the_one_it_follows_still_begins_a_record()
    {
        var doc = DocumentLoader.Parse(Example("chained-automations").ToJsonString());
        var results = await ScenarioVerifier.VerifyAsync(doc, DocumentMapper.Map(doc));

        Assert.Equal(3, results.Count);
        Assert.All(results, r => Assert.True(r.Passed, $"{r.ScenarioId}: {r.Detail}"));
    }

    public static TheoryData<string> Examples() => new(Directory.GetFiles(Folder, "*.json")
        // but the one that uses a feature this generator refuses
        .Where(f => JsonNode.Parse(File.ReadAllText(f)) is JsonObject o && o["slices"] is JsonArray && o["partitioning"] is null)
        .Select(f => Path.GetFileNameWithoutExtension(f)));

    [Theory]
    [MemberData(nameof(Examples))]
    public void The_order_of_slices_changes_nothing(string name)
    {
        var turned = Example(name);
        turned["slices"] = new JsonArray(turned["slices"]!.AsArray().Reverse().Select(s => s!.DeepClone()).ToArray());

        Assert.Equal(Said(Example(name)), Said(turned));
    }

    // what is mapped, but for the order its commands and reactions are listed in
    private static string Said(JsonNode node)
    {
        try
        {
            return string.Join("\n", Map(node).Domains.Select(d => JsonSerializer.Serialize(new
            {
                d.Aggregate,
                Commands = d.Commands.OrderBy(c => c.Name, StringComparer.Ordinal).Select(c => JsonSerializer.Serialize(c)),
                Reactors = d.Reactors.OrderBy(r => r.Name, StringComparer.Ordinal).Select(r => JsonSerializer.Serialize(r)),
            })));
        }
        catch (DocumentMappingException)
        {
            return "refused";
        }
    }

    [Fact]
    public void A_shared_row_says_why()
    {
        Assert.DoesNotContain(Map(Example("repeated-outcomes")).Report.Warnings, w => w.Contains("leaves out the id"));

        var silent = Example("repeated-outcomes");
        silent["readModels"]!["awards"]!.AsObject().Remove("rowsSharedBecause");
        var refused = Assert.Throws<DocumentMappingException>(() => Map(silent));
        Assert.Contains("say why in rowsSharedBecause", refused.Message);

        // written before anybody was asked
        silent["eventModelingSchemaVersion"] = "6.9.0";
        Assert.Contains(Map(silent).Report.Warnings, w => w.Contains("say why in rowsSharedBecause"));
    }

    [Fact]
    public void A_reason_nothing_needs_is_refused()
    {
        var node = Example("several-key-fields");
        node["readModels"]!["listed-books"]!["rowsSharedBecause"] = "old";

        Assert.Contains("take rowsSharedBecause out", Assert.Throws<DocumentMappingException>(() => Map(node)).Message);
    }

    private static void Unset(JsonNode node, int scenario, string field, string how) =>
        node["slices"]![1]!["scenarios"]![scenario]!["then"]!["events"]![0]!["unset"] = new JsonObject { [field] = how };

    [Fact(Timeout = 120000)]
    public async Task A_scenario_that_says_the_other_one_fails()
    {
        var node = Example("left-out");
        Unset(node, 0, "left", "cleared");
        Unset(node, 1, "left", "leftOut");
        var doc = DocumentLoader.Parse(node.ToJsonString());

        var results = (await ScenarioVerifier.VerifyAsync(doc, DocumentMapper.Map(doc))).ToDictionary(r => r.ScenarioId);

        Assert.False(results["moved"].Passed);
        Assert.Contains("left expected cleared, got leftOut", results["moved"].Detail);
        Assert.False(results["count-cleared"].Passed);
        Assert.Contains("left expected leftOut, got cleared", results["count-cleared"].Detail);
    }

    // A field is generated under another name than the document's: what is said of it follows it there.
    [Theory(Timeout = 120000)]
    [InlineData("""{"itemId":"i1","shelfCode":"B"}""", "leftOut", false)]
    [InlineData("""{"itemId":"i1","shelfCode":null}""", "leftOut", false)]
    [InlineData("""{"itemId":"i1","shelfCode":null}""", "cleared", true)]
    [InlineData("""{"itemId":"i1"}""", "leftOut", true)]
    [InlineData("""{"itemId":"i1"}""", "cleared", false)]
    public async Task A_renamed_field_is_compared_too(string sent, string how, bool passes)
    {
        var node = JsonNode.Parse(Example("left-out").ToJsonString()
            .Replace("\"name\":\"shelf\"", "\"name\":\"shelf-code\"").Replace("\"shelf\":", "\"shelfCode\":"))!;
        var scenario = node["slices"]![1]!["scenarios"]![0]!;
        scenario["when"]!["data"] = JsonNode.Parse(sent);
        scenario["then"]!["events"]![0]!["data"] = new JsonObject { ["itemId"] = "i1" };
        node["slices"]![1]!["scenarios"]!.AsArray().RemoveAt(1);
        Unset(node, 0, "shelf-code", how);
        var doc = DocumentLoader.Parse(node.ToJsonString());

        var moved = (await ScenarioVerifier.VerifyAsync(doc, DocumentMapper.Map(doc))).Single(r => r.ScenarioId == "moved");

        Assert.True(moved.Passed == passes, moved.Detail);
    }

    [Fact]
    public void What_unset_travels_under_is_refused_in_data()
    {
        var node = Example("left-out");
        node["slices"]![1]!["scenarios"]![0]!["then"]!["events"]![0]!["data"]!["$unset"] = new JsonObject { ["left"] = "leftOut" };

        Assert.Contains("has no such field", Assert.Throws<DocumentMappingException>(() => Map(node)).Message);
    }

    // One event recorded by the commands of two aggregates: what reacts to it has one home, whichever is drawn last.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void An_event_of_two_aggregates_has_one_home(bool tagged)
    {
        var node = Example("chained-automations");
        if (!tagged) node["events"]!["order-placed"]!.AsObject().Remove("aggregate");
        var call = node["commands"]!["place-order"]!.DeepClone();
        call["aggregate"] = "call";
        node["commands"]!["take-call"] = call;
        var slice = node["slices"]![2]!.DeepClone().AsObject();
        slice["id"] = "take-call-slice";
        slice["commandId"] = "take-call";
        slice["scenarios"] = new JsonArray();
        node["slices"]!.AsArray().Add(slice);
        var turned = node.DeepClone();
        turned["slices"] = new JsonArray(turned["slices"]!.AsArray().Reverse().Select(s => s!.DeepClone()).ToArray());

        Assert.NotEqual("refused", Said(node));
        Assert.Equal(Said(node), Said(turned));
    }

    // A toggle's events write the row too, so they are asked about; and a reason stands where an event doesn't say which field is its
    // record's id.
    [Theory]
    [InlineData(true, null, "behind order-placed")]
    [InlineData(true, "One order sets aside one lot of goods.", null)]
    [InlineData(false, "Only one order can carry it.", null)]
    public void Every_event_that_writes_a_row_is_read(bool toggled, string? reason, string? refused)
    {
        var node = Example("chained-automations");
        var goods = JsonNode.Parse("""
            {"goods":{"name":"Goods","builtFromEventIds":["goods-set-aside"],"requiredRole":"clerk","rowKeyField":"reservationId",
             "fields":[{"name":"reservationId","type":"string","idAttribute":true}]}}
            """)!;
        if (toggled)
            goods["goods"]!["fields"]!.AsArray().Add(JsonNode.Parse("""
                {"name":"ordered","type":"boolean","derivation":{"kind":"toggle","onEventIds":["order-placed"],"offEventIds":["goods-set-aside"]}}
                """));
        else
            node["events"]!["goods-set-aside"]!["fields"]![0]!.AsObject().Remove("idAttribute");
        if (reason is not null) goods["goods"]!["rowsSharedBecause"] = reason;
        node["readModels"] = goods;

        if (refused is null) Map(node);
        else Assert.Contains(refused, Assert.Throws<DocumentMappingException>(() => Map(node)).Message);
    }

    // a version of any size the schema admits is read
    [Fact]
    public void A_later_version_is_asked_too()
    {
        var node = Example("repeated-outcomes");
        node["readModels"]!["awards"]!.AsObject().Remove("rowsSharedBecause");
        node["eventModelingSchemaVersion"] = "6.99999999999.0";

        Assert.Throws<DocumentMappingException>(() => Map(node));
    }

    [Fact]
    public void A_misspelt_field_is_refused()
    {
        var node = Example("left-out");
        Unset(node, 0, "lefft", "leftOut");

        Assert.Contains("has no such field", Assert.Throws<DocumentMappingException>(() => Map(node)).Message);
    }

    [Theory]
    [InlineData("cleared", true)]
    [InlineData("leftOut", false)]
    public void A_command_an_automation_sends_is_compared_the_same_way(string how, bool same)
    {
        var said = ScenarioValueMatch.Said(null, new Dictionary<string, string> { ["left"] = how });

        Assert.Equal(same, ScenarioValueMatch.Mismatch(JsonNode.Parse(said!), JsonNode.Parse("""{"itemId":"i1","left":null}"""), "") is null);
    }
}
