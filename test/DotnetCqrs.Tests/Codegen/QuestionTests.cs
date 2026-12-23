using System.Text.Json.Nodes;
using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Codegen.Model;
using DotnetCqrs.Codegen.Verification;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>Schema 6.5.0's questions: a message not worked out yet holds back only what waits for it, and a release
/// has none open. The document is eventmodelschema's own example.</summary>
public class QuestionTests
{
    private static Document Load(Action<JsonNode>? change = null)
    {
        var json = JsonNode.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Codegen", "TestData", "notes-and-questions.json")))!;
        change?.Invoke(json);
        return DocumentLoader.Parse(json.ToJsonString());
    }

    [Fact]
    public void An_open_question_leaves_out_what_waits_for_it_and_says_so()
    {
        var doc = Load();
        var mapped = DocumentMapper.Map(doc);

        var warning = Assert.Single(mapped.Report.Warnings, w => w.StartsWith("question "));
        Assert.Equal("question \"payment-interface-attached\" is open (Payment interface attached?): " +
            "slice \"put-shop-on-sale-slice\" is left out; read model \"shops\" is built without it", warning);
        Assert.DoesNotContain(doc.Slices, s => s.Id == "put-shop-on-sale-slice");
        Assert.DoesNotContain("put-shop-on-sale", doc.Commands!.Keys);
        Assert.Equal(["shop-opened", "shop-renamed", "shop-put-on-sale"], doc.ReadModels!["shops"].BuiltFromEventIds);
        Assert.Equal(["payment-interface-attached"], doc.OpenQuestions);
        Assert.IsType<FieldHotspotTarget>(doc.Hotspots!["name-is-free-text"].Target);
        Assert.Equal(["event-no-scenario-shows-recorded"], doc.Hotspots["no-scenario-yet"].Settles);
    }

    [Fact(Timeout = 120000)]
    [Trait("Category", "Compiles")]
    public async Task The_rest_is_generated_and_its_scenarios_pass()
    {
        var doc = Load();
        var results = await ScenarioVerifier.VerifyAsync(doc, DocumentMapper.Map(doc));

        Assert.Equal(3, results.Count);
        Assert.All(results, r => Assert.True(r.Passed, r.Detail));
    }

    [Fact]
    public void Answered_by_events_the_document_is_whole()
    {
        var doc = Load(json =>
        {
            json["questions"]!["payment-interface-attached"]!["replacedBy"] = new JsonArray("shop-opened");
            json["readModels"]!["shops"]!["builtFromEventIds"] = new JsonArray("shop-opened", "shop-renamed", "shop-put-on-sale");
            json["slices"]![2]!["triggerEventIds"] = new JsonArray("shop-opened");
        });

        Assert.Empty(doc.OpenQuestions);
        Assert.Equal(4, doc.Slices.Count);
        Assert.DoesNotContain(DocumentMapper.Map(doc).Report.Warnings, w => w.StartsWith("question "));
    }

    [Theory]
    [InlineData("payment-interface-attached", "replacedBy", "shop-opened", "which is answered: name the event that took its place (shop-opened)")]
    [InlineData("payment-interface-attached", "after", "nowhere", "after names event \"nowhere\", which does not exist")]
    [InlineData("shop-name-changed", "replacedBy", "nowhere", "replacedBy names event \"nowhere\", which does not exist")]
    public void A_question_that_does_not_hold_is_refused(string question, string key, string eventId, string message) =>
        Assert.Contains(message, Assert.Throws<DocumentMappingException>(() => DocumentMapper.Map(
            Load(json => json["questions"]![question]![key] = new JsonArray(eventId)))).Message);

    [Fact]
    public void An_id_is_an_events_or_a_questions_never_both() =>
        Assert.Contains("is both an event and a question", Assert.Throws<DocumentMappingException>(() => DocumentMapper.Map(
            Load(json => json["questions"]!["shop-opened"] = new JsonObject { ["name"] = "Q", ["note"] = "n" }))).Message);
}
