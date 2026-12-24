using System.Text.Json.Nodes;
using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Codegen.Verification;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>Schema 6.5.0 <c>is: webName</c>/<c>notWebName</c>, on eventmodelschema's own example.</summary>
[Trait("Category", "Compiles")]
public class WebNameTests
{
    private static JsonNode Example() =>
        JsonNode.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Codegen", "TestData", "web-name.json")))!;

    [Fact(Timeout = 120000)]
    public async Task Every_scenario_of_the_example_passes()
    {
        var doc = DocumentLoader.Parse(Example().ToJsonString());

        var results = await ScenarioVerifier.VerifyAsync(doc, DocumentMapper.Map(doc));

        Assert.Equal(15, results.Count);
        Assert.All(results, r => Assert.True(r.Passed, $"{r.ScenarioId}: {r.Detail}"));
    }

    [Theory]
    [InlineData("""{"name":"slug","type":"integer"}""", "reads a text")]
    [InlineData("""{"name":"slug","type":"string","pii":true,"piiSubject":"name"}""", "compares pii field")]
    public void Only_a_text_that_is_not_personal_data_is_read(string field, string problem)
    {
        var node = Example();
        node["commands"]!["open-stall"]!["fields"]![0] = JsonNode.Parse(field);

        var refused = Assert.ThrowsAny<Exception>(() => DocumentMapper.Map(DocumentLoader.Parse(node.ToJsonString())));

        Assert.Contains(problem, refused.Message);
    }
}
