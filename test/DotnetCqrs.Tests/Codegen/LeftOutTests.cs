using System.Text.Json.Nodes;
using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Generation;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Codegen.Verification;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>Schema 6.9.0: a field an event leaves out stays as it was, and one it names as null is cleared, on eventmodelschema's
/// own example. So what nobody gave is left out of the event, and only a command that says null clears.</summary>
[Trait("Category", "Compiles")]
public class LeftOutTests
{
    private static string Example =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Codegen", "TestData", "left-out.json"));

    [Fact(Timeout = 120000)]
    public async Task Every_scenario_of_the_example_passes()
    {
        var doc = DocumentLoader.Parse(Example);
        var results = await ScenarioVerifier.VerifyAsync(doc, DocumentMapper.Map(doc));

        Assert.Equal(6, results.Count);
        Assert.All(results, r => Assert.True(r.Passed && !r.ByHand, $"{r.ScenarioId}: {r.Detail}"));
    }

    [Fact(Timeout = 120000)]
    public async Task A_number_named_as_null_is_cleared_in_the_list()
    {
        var node = JsonNode.Parse(Example)!;
        var scenario = node["slices"]![3]!["scenarios"]![0]!;
        scenario["given"]![1]!["data"] = JsonNode.Parse("""{"itemId":"i1","left":null}""");
        scenario["then"]!["result"]!["stock"] = JsonNode.Parse("""[{"itemId":"i1","left":null,"shelf":"A"}]""");
        var doc = DocumentLoader.Parse(node.ToJsonString());

        var results = await ScenarioVerifier.VerifyAsync(doc, DocumentMapper.Map(doc));

        Assert.All(results, r => Assert.True(r.Passed, $"{r.ScenarioId}: {r.Detail}"));
    }

    private static async Task<List<string>> Recorded(string example, string register, params string[] payloads)
    {
        var files = DocumentMapper.Map(DocumentLoader.Parse(example)).Domains.SelectMany(CSharpGenerator.Generate).ToList();
        var programCs = $$"""
            using DotnetCqrs.Crypto;
            using DotnetCqrs.Deciders;
            using DotnetCqrs.EventStore;
            using Generated.StockItem;

            var store = await SqliteEventStore.OpenAsync(":memory:");
            var registry = new DeciderRegistry(store);
            {{register}}
            await registry.HandleAsync("stockItem", "i1", new Command("ListItem", "{\"itemId\":\"i1\",\"left\":3,\"shelf\":\"A\"}"));
            foreach (var payload in new[] { {{string.Join(", ", payloads.Select(p => System.Text.Json.JsonSerializer.Serialize(p)))}} })
                await registry.HandleAsync("stockItem", "i1", new Command("ChangeItem", payload));
            try { await registry.HandleAsync("stockItem", "i1", new Command("TakeItem", "{\"itemId\":\"i1\"}")); }
            catch (CommandRejectedException e) { Console.WriteLine($"refused {e.Message}"); }
            foreach (var e in await store.LoadStreamAsync("stockItem", "i1"))
                Console.WriteLine($"{e.Type} {e.Data}");
            return 0;
            """;
        var (success, output) = await InMemoryProgram.RunAsync(files, programCs);
        Assert.True(success, output);
        return output.Split('\n', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries).ToList();
    }

    private const string Plain = "registry.Register(StockItemDecider.Aggregate, StockItemDecider.Create());";

    [Fact(Timeout = 120000)]
    public async Task What_nobody_gave_is_left_out_of_the_event_and_kept()
    {
        var lines = await Recorded(Example, Plain, """{"itemId":"i1","shelf":"B"}""");

        Assert.Contains("""ItemChanged {"itemId":"i1","shelf":"B"}""", lines);
        Assert.Contains("""ItemTaken {"itemId":"i1","left":2}""", lines);
    }

    [Fact(Timeout = 120000)]
    public async Task What_a_command_names_as_null_is_recorded_as_null_and_cleared()
    {
        var lines = await Recorded(Example, Plain, """{"itemId":"i1","left":null}""");

        Assert.Contains("""ItemChanged {"itemId":"i1","left":null}""", lines);
        Assert.Contains("refused nobody has counted this item", lines);
    }

    [Fact(Timeout = 120000)]
    public async Task Beside_personal_data_too()
    {
        var node = JsonNode.Parse(Example)!;
        foreach (var fields in new[] { node["events"]!["item-listed"], node["events"]!["item-changed"], node["commands"]!["list-item"], node["commands"]!["change-item"] })
        {
            var shelf = fields!["fields"]!.AsArray().First(f => (string?)f!["name"] == "shelf")!;
            shelf["pii"] = true;
            shelf["piiSubject"] = "itemId";
        }
        node["slices"]!.AsArray().RemoveAt(3);
        node["readModels"] = new JsonObject();

        var lines = await Recorded(node.ToJsonString(), """
            registry.RegisterDataSubjects();
            registry.Register(StockItemDecider.Aggregate, StockItemDecider.Create(), new StockItemDecider.PiiProtector(new InMemoryKmsClient(), new SubjectStatus(store)));
            """, """{"itemId":"i1"}""", """{"itemId":"i1","shelf":null}""");

        Assert.Contains("""ItemChanged {"itemId":"i1"}""", lines);
        Assert.Contains("""ItemChanged {"itemId":"i1","shelf":null}""", lines);
        Assert.Contains("""ItemTaken {"itemId":"i1","left":2}""", lines);
    }

    [Theory]
    [InlineData("""{"clubId":"c1","reason":null}""", """{"reason":null}""")]
    [InlineData("""{"clubId":"c1"}""", "{}")]
    public void An_automation_over_rows_passes_on_a_null_and_nothing_left_out(string closed, string sent)
    {
        static DotnetCqrs.EventStore.Event Ev(string id, string type, string data) => new(1, "e1", "a", id, 1, type, data, "{}", "");
        var rows = new DotnetCqrs.Reactors.ForEachRows
        {
            Key = "membershipId", Events = ["MemberJoined"], Fields = ["clubId", "seat"], Match = [("clubId", "clubId")],
            Aggregate = "membership", IdField = "membershipId", Command = "End", FromRow = ["seat"], FromEvent = ["reason"],
        };

        var reaction = Assert.Single(rows.Reactions(Ev("c1", "ClubClosed", closed), [Ev("m1", "MemberJoined", """{"clubId":"c1","seat":null}""")]));

        Assert.Equal(sent, reaction.Command.Payload);
    }

    [Theory]
    [InlineData("""{"a":null,"b":1}""", new[] { "a" })]
    [InlineData("""{"b":1}""", new string[0])]
    [InlineData("", new string[0])]
    public void Only_the_command_clears(string command, string[] cleared) =>
        Assert.Equal(cleared, DotnetCqrs.EventStore.EventData.Cleared(command));

    [Fact]
    public void A_copy_clears_when_the_field_it_reads_is_null_and_nothing_else_an_outcome_fills_does() =>
        Assert.Equal(["note"], DotnetCqrs.EventStore.EventData.Cleared("""{"memo":null,"kind":null}""", ("note", "memo"), ("kind", null)).Except(["memo"]));
}
