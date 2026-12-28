using System.Text.Json;
using System.Text.Json.Nodes;
using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Codegen.Model;
using DotnetCqrs.Codegen.Verification;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>Schema 6.7.0: <c>rowKeyField</c> of several fields, on eventmodelschema's own example. Two members list the
/// same book; a row is named by the member and the book, so what one does leaves the other's alone.</summary>
[Trait("Category", "Compiles")]
public class SeveralKeyFieldsTests
{
    private static JsonNode Example() =>
        JsonNode.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Codegen", "TestData", "several-key-fields.json")))!;

    private static JsonNode Lists(JsonNode doc) => doc["readModels"]!["listed-books"]!;

    private static JsonArray FieldsOf(JsonNode doc, string eventId) => doc["events"]![eventId]!["fields"]!.AsArray();

    private static async Task<IReadOnlyList<ScenarioResult>> VerifyAsync(JsonNode node)
    {
        var doc = DocumentLoader.Parse(node.ToJsonString());
        return await ScenarioVerifier.VerifyAsync(doc, DocumentMapper.Map(doc));
    }

    [Fact(Timeout = 120000)]
    public async Task Every_scenario_of_the_example_passes()
    {
        var results = await VerifyAsync(Example());

        Assert.Equal(4, results.Count);
        Assert.All(results, r => Assert.True(r.Passed, $"{r.ScenarioId}: {r.Detail}"));
    }

    // The control: named by the book alone, one member's row is taken over by the other's.
    [Fact(Timeout = 120000)]
    public async Task Named_by_one_field_two_members_share_a_row()
    {
        var node = Example();
        Lists(node)["rowKeyField"] = "bookId";

        Assert.All(await VerifyAsync(node), r => Assert.False(r.Passed, $"{r.ScenarioId}: {r.Detail}"));
    }

    public static TheoryData<string, Action<JsonNode>> Refused() => new()
    {
        { "is not carried by event", n => Lists(n)["rowKeyField"] = new JsonArray("memberId", "note") },
        { "is optional on event", n => FieldsOf(n, "book-taken-off")[1]!["optional"] = true },
        { "must be plain text", n => FieldsOf(n, "book-taken-off")[1]!["type"] = "integer" },
        { "idAttribute: true", n => Lists(n)["fields"]![0]!.AsObject().Remove("idAttribute") },
        { "must be a single string", n => Lists(n)["fields"]![0]!["type"] = "integer" },
        { "can't be both", n =>
            {
                Lists(n)["fields"]![0]!.AsObject().Remove("idAttribute");
                Lists(n)["fields"]![2]!["idAttribute"] = true;
            }
        },
        { "would be lost", n => FieldsOf(n, "note-changed")[2]!["name"] = "listedId" },
        { "finds its row by one field", n => Lists(n)["fields"]!.AsArray().Add(JsonNode.Parse(
            """{"name": "changes", "type": "integer", "derivation": {"kind": "count", "incrementOnEventIds": ["note-changed"], "rowKeyField": "bookId"}}""")) },
    };

    [Theory]
    [MemberData(nameof(Refused), DisableDiscoveryEnumeration = true)]
    public void What_could_name_no_row_is_refused(string problem, Action<JsonNode> change)
    {
        var node = Example();
        change(node);

        var refused = Assert.Throws<DocumentMappingException>(() => DocumentMapper.Map(DocumentLoader.Parse(node.ToJsonString())));

        Assert.Contains(refused.Report.Errors, e => e.Contains(problem));
    }

    [Theory]
    [InlineData("\"bookId\"")]
    [InlineData("[\"memberId\",\"bookId\"]")]
    public void One_field_is_written_back_as_it_was_read(string rowKeyField)
    {
        var options = new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };
        var rm = JsonSerializer.Deserialize<ReadModelDef>($$"""{"name":"Lists","rowKeyField":{{rowKeyField}}}""", options);

        Assert.Contains($"\"rowKeyField\":{rowKeyField}", JsonSerializer.Serialize(rm, options));
    }
}
