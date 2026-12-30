using System.Text.Json.Nodes;
using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Generation;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Codegen.Verification;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>Schema 6.8.0: an outcome's <c>set</c> counts a number the state keeps up or down, on eventmodelschema's own
/// example. A ticket bought is one more, one used is one fewer, and a number never set counts as 0.</summary>
[Trait("Category", "Compiles")]
public class CountingTests
{
    private static string Example =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Codegen", "TestData", "counting.json"));

    private static JsonNode Changed(string value)
    {
        var node = JsonNode.Parse(Example)!;
        node["slices"]![1]!["outcomes"]![0]!["set"]!["ticket-bought"]!["left"] = JsonNode.Parse(value);
        return node;
    }

    [Fact(Timeout = 120000)]
    public async Task Every_scenario_of_the_example_passes()
    {
        var doc = DocumentLoader.Parse(Example);
        var results = await ScenarioVerifier.VerifyAsync(doc, DocumentMapper.Map(doc));

        Assert.Equal(8, results.Count);
        Assert.All(results, r => Assert.True(r.Passed && !r.ByHand, $"{r.ScenarioId}: {r.Detail}"));
    }

    [Fact]
    public async Task What_is_stored_is_a_whole_number_and_nought_is_kept()
    {
        var files = DocumentMapper.Map(DocumentLoader.Parse(Example)).Domains.SelectMany(CSharpGenerator.Generate).ToList();

        const string programCs = """
            using DotnetCqrs.Deciders;
            using DotnetCqrs.EventStore;
            using Generated.TicketBook;

            var store = await SqliteEventStore.OpenAsync(":memory:");
            var registry = new DeciderRegistry(store);
            registry.Register(TicketBookDecider.Aggregate, TicketBookDecider.Create());

            foreach (var command in new[] { "OpenBook", "BuyTicket", "BuyTicket", "UseTicket", "UseTicket" })
                await registry.HandleAsync("ticketBook", "b1", new Command(command, "{\"bookId\":\"b1\"}"));
            foreach (var e in await store.LoadStreamAsync("ticketBook", "b1"))
                Console.WriteLine($"{e.Type} {e.Data}");
            return 0;
            """;

        var (success, output) = await InMemoryProgram.RunAsync(files, programCs);

        Assert.True(success, output);
        var left = output.Split('\n').Where(l => l.Contains("\"left\":")).Select(l => l.Trim()[l.IndexOf("\"left\":", StringComparison.Ordinal)..]).ToList();
        Assert.Equal(["\"left\":1}", "\"left\":2}", "\"left\":1}", "\"left\":0}"], left);
    }

    [Fact]
    public void It_may_count_by_more_than_one() =>
        DocumentMapper.Map(DocumentLoader.Parse(Changed("""{"state": "left", "plus": 12}""").ToJsonString()));

    [Fact]
    public void A_state_field_nothing_sets_is_refused()
    {
        var ex = Assert.Throws<DocumentMappingException>(() =>
            DocumentMapper.Map(DocumentLoader.Parse(Changed("""{"state": "gone", "plus": 1}""").ToJsonString())));
        Assert.Contains(ex.Report.Errors, e => e.Contains("names state field \"gone\""));
    }

    [Theory]
    [InlineData("""{"command": "bookId", "plus": 1}""")]
    [InlineData("""{"state": "left", "plus": 1, "minus": 1}""")]
    [InlineData("""{"state": "left", "plus": 0}""")]
    [InlineData("""{"state": "left", "plus": 0.5}""")]
    public void What_a_count_may_not_be_is_refused(string value) =>
        Assert.ThrowsAny<Exception>(() => DocumentMapper.Map(DocumentLoader.Parse(Changed(value).ToJsonString())));

    [Theory]
    [InlineData("ticket-bought")]
    [InlineData("ticket-used")]
    public void A_number_that_is_not_whole_is_refused(string eventId)
    {
        var node = JsonNode.Parse(Example)!;
        node["events"]![eventId]!["fields"]![1]!["type"] = "double";

        var ex = Assert.Throws<DocumentMappingException>(() => DocumentMapper.Map(DocumentLoader.Parse(node.ToJsonString())));
        Assert.Contains(ex.Report.Errors, e => e.Contains("a count is integer or long"));
    }
}
