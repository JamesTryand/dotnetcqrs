using System.Text.Json.Nodes;
using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Generation;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Codegen.Verification;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>
/// Schema 6.4.0: an outcome's <c>set</c> copies a field of the aggregate's state (as folded before the
/// command) or of the command onto its event, besides a literal. The schema's example: a shipped parcel
/// carries the label it was opened with, and the command's carrier as <c>shippedBy</c>. Each rule the
/// mapper holds a copy to is broken once.
/// </summary>
[Trait("Category", "Compiles")]
public class OutcomeCopyTests
{
    private const int VerifyTimeoutMs = 120000;

    private static string Example =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Codegen", "TestData", "outcome-copies.json"));

    private static JsonNode ShipSet(JsonNode doc) =>
        doc["slices"]!.AsArray().Single(s => (string?)s!["id"] == "ship-parcel-slice")!["outcomes"]![0]!["set"]!["parcel-shipped"]!;

    [Fact]
    public void Copies_are_mapped_as_copies()
    {
        var result = DocumentMapper.Map(DocumentLoader.Parse(Example));

        var ship = result.Domains.SelectMany(d => d.Commands).Single(c => c.Name == "ShipParcel");
        var set = ship.Outcomes[0].Set["ParcelShipped"];
        Assert.Equal("shipped", set["status"]);
        Assert.Equal(new DotnetCqrs.Codegen.Domain.SetCopy(DotnetCqrs.Codegen.Domain.RefusalSide.State, "label"), set["label"]);
        Assert.Equal(new DotnetCqrs.Codegen.Domain.SetCopy(DotnetCqrs.Codegen.Domain.RefusalSide.Command, "carrier"), set["shippedBy"]);
    }

    [Fact(Timeout = VerifyTimeoutMs)]
    public async Task The_schema_example_verifies()
    {
        var doc = DocumentLoader.Parse(Example);
        var results = await ScenarioVerifier.VerifyAsync(doc, DocumentMapper.Map(doc));

        Assert.Equal(3, results.Count);
        Assert.All(results, r => Assert.True(r.Passed && !r.ByHand, $"{r.ScenarioId}: {r.Detail}"));
    }

    [Fact]
    public async Task The_shipped_event_carries_the_state_s_label_and_the_command_s_carrier()
    {
        // The generated scenario harness compares event types only, so the data is read here:
        // p1 was opened with a label, p2's label was never set (it copies as null).
        var files = DocumentMapper.Map(DocumentLoader.Parse(Example)).Domains.SelectMany(CSharpGenerator.Generate).ToList();

        const string programCs = """
            using DotnetCqrs.Deciders;
            using DotnetCqrs.EventStore;
            using Generated.Parcel;

            var store = await SqliteEventStore.OpenAsync(":memory:");
            var registry = new DeciderRegistry(store);
            registry.Register(ParcelDecider.Aggregate, ParcelDecider.Create());

            await registry.HandleAsync("parcel", "p1", new Command("OpenParcel", "{\"parcelId\":\"p1\",\"label\":\"fragile\"}"));
            await registry.HandleAsync("parcel", "p1", new Command("ShipParcel", "{\"parcelId\":\"p1\",\"carrier\":\"c9\"}"));
            await registry.HandleAsync("parcel", "p2", new Command("OpenParcel", "{\"parcelId\":\"p2\"}"));
            await registry.HandleAsync("parcel", "p2", new Command("ShipParcel", "{\"parcelId\":\"p2\"}"));
            foreach (var id in new[] { "p1", "p2" })
                foreach (var e in await store.LoadStreamAsync("parcel", id))
                    Console.WriteLine($"{id} {e.Type} {e.Data}");
            return 0;
            """;

        var (success, output) = await InMemoryProgram.RunAsync(files, programCs);

        Assert.True(success, output);
        Assert.Contains("p1 ParcelShipped {\"parcelId\":\"p1\",\"label\":\"fragile\",\"shippedBy\":\"c9\",\"status\":\"shipped\"}", output);
        Assert.Contains("p2 ParcelShipped {\"parcelId\":\"p2\",\"label\":null,\"shippedBy\":null,\"status\":\"shipped\"}", output);
    }

    [Theory]
    [InlineData("""{"state": "nope"}""", "names state field \"nope\", which no event of this aggregate carries")]
    [InlineData("""{"command": "nope"}""", "names command field \"nope\", which the command does not declare")]
    public void A_copy_of_a_field_that_does_not_exist_is_refused(string copy, string error)
    {
        var node = JsonNode.Parse(Example)!;
        ShipSet(node)["shippedBy"] = JsonNode.Parse(copy);

        var ex = Assert.Throws<DocumentMappingException>(() => DocumentMapper.Map(DocumentLoader.Parse(node.ToJsonString())));
        Assert.Contains(ex.Report.Errors, e => e.Contains(error));
    }

    [Fact]
    public void A_copy_of_another_type_is_refused()
    {
        var node = JsonNode.Parse(Example)!;
        node["commands"]!["ship-parcel"]!["fields"]!.AsArray().Add(JsonNode.Parse("""{"name": "weight", "type": "decimal"}"""));
        ShipSet(node)["shippedBy"] = JsonNode.Parse("""{"command": "weight"}""");

        var ex = Assert.Throws<DocumentMappingException>(() => DocumentMapper.Map(DocumentLoader.Parse(node.ToJsonString())));
        Assert.Contains(ex.Report.Errors, e => e.Contains("copies \"weight\" (decimal) into a text field"));
    }

    [Fact]
    public void A_copy_into_or_out_of_personal_data_is_refused()
    {
        var into = JsonNode.Parse(Example)!;
        var shipped = into["events"]!["parcel-shipped"]!["fields"]!.AsArray();
        shipped.Single(f => (string?)f!["name"] == "shippedBy")!["pii"] = true;
        shipped.Single(f => (string?)f!["name"] == "shippedBy")!["piiSubject"] = "parcelId";
        var ex = Assert.Throws<DocumentMappingException>(() => DocumentMapper.Map(DocumentLoader.Parse(into.ToJsonString())));
        Assert.Contains(ex.Report.Errors, e => e.Contains("set copies into pii field \"shippedBy\""));

        var outOf = JsonNode.Parse(Example)!;
        var carrier = outOf["commands"]!["ship-parcel"]!["fields"]!.AsArray().Single(f => (string?)f!["name"] == "carrier")!;
        carrier["pii"] = true;
        carrier["piiSubject"] = "parcelId";
        ex = Assert.Throws<DocumentMappingException>(() => DocumentMapper.Map(DocumentLoader.Parse(outOf.ToJsonString())));
        Assert.Contains(ex.Report.Errors, e => e.Contains("copies pii field \"carrier\""));
    }

    [Fact]
    public void A_copy_naming_both_sides_is_refused_by_the_schema()
    {
        var node = JsonNode.Parse(Example)!;
        ShipSet(node)["shippedBy"] = JsonNode.Parse("""{"state": "label", "command": "carrier"}""");

        Assert.Throws<DocumentValidationException>(() => DocumentLoader.Parse(node.ToJsonString()));
    }
}
