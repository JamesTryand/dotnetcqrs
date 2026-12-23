using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Codegen.Model;
using DotnetCqrs.Codegen.Verification;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>Verifying one named slice or scenario: only it runs, and a name the document doesn't have is an error.</summary>
public class ScenarioSelectionTests
{
    private static Document OrderFulfillment() =>
        DocumentLoader.LoadFromFile(Path.Combine(AppContext.BaseDirectory, "Codegen", "TestData", "order-fulfillment.json"));

    private static string[] Left(ScenarioSelection selection) =>
        selection.Apply(OrderFulfillment()).Slices.SelectMany(s => s.Scenarios).Select(c => c.Id).ToArray();

    [Fact]
    public void Leaves_only_what_is_named_and_keeps_every_slice()
    {
        var doc = OrderFulfillment();
        var scenario = doc.Slices.Single(s => s.Id == "place-order-slice").Scenarios.Single();

        Assert.Equal(["place-order-happy-path"], Left(new(Scenario: "place-order-happy-path")));
        Assert.Equal(["place-order-happy-path"], Left(new(Scenario: scenario.Name)));
        Assert.Equal(["place-order-happy-path"], Left(new(Slice: "place-order-slice")));
        Assert.Equal(["place-order-happy-path"], Left(new("place-order-slice", "place-order-happy-path")));
        Assert.Equal(4, Left(new()).Length);
        Assert.Equal(doc.Slices.Count, new ScenarioSelection(Slice: "place-order-slice").Apply(doc).Slices.Count);
    }

    [Theory]
    [InlineData("nope", null, "no slice \"nope\"")]
    [InlineData(null, "nope", "no scenario \"nope\"")]
    [InlineData("order-status-slice", "place-order-happy-path", "it has: view-order-summary-after-placement")]
    public void A_name_the_document_does_not_have_is_an_error(string? slice, string? scenario, string message) =>
        Assert.Contains(message, Assert.Throws<ArgumentException>(() => Left(new(slice, scenario))).Message);

    [Fact]
    public void Parses_a_hosts_verify_arguments()
    {
        Assert.Equal(new ScenarioSelection(), ScenarioSelection.Parse([]));
        Assert.Equal(new ScenarioSelection("a", "b"), ScenarioSelection.Parse(["--scenario", "b", "--slice", "a"]));
        Assert.Throws<ArgumentException>(() => ScenarioSelection.Parse(["--scenario"]));
        Assert.Throws<ArgumentException>(() => ScenarioSelection.Parse(["--scenaro", "b"]));
    }

    [Fact(Timeout = 120000)]
    [Trait("Category", "Compiles")]
    public async Task Verify_runs_only_the_named_scenario()
    {
        var doc = OrderFulfillment();
        var mapped = DocumentMapper.Map(doc, new MappingOptions
        {
            AggregateOverrides = new Dictionary<string, string> { ["notify-shipping-partner"] = "ShippingNotification" },
        });

        var result = Assert.Single(await ScenarioVerifier.VerifyAsync(new ScenarioSelection(Scenario: "place-order-happy-path").Apply(doc), mapped));

        Assert.Equal("place-order-happy-path", result.ScenarioId);
        Assert.True(result.Passed, result.Detail);
    }
}
