using System.Text.Json.Nodes;
using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Mapping;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>Two mistakes a document can hold while every scenario in it passes, reported as warnings.</summary>
public class LikelyMistakesTests
{
    private const string MarkAccount = """
        {"eventModelingSchemaVersion":"6.4.2","id":"p","name":"P",
          "swimlanes":[{"id":"s","name":"S","kind":"team"}],
          "events":{
            "account-opened":{"name":"Account Opened","swimlaneId":"s","aggregate":"account","fields":[{"name":"accountId","type":"string","idAttribute":true}]},
            "account-marked":{"name":"Account Marked","swimlaneId":"s","aggregate":"account","fields":[{"name":"accountId","type":"string","idAttribute":true}]},
            "order-paid":{"name":"Order Paid","swimlaneId":"s","aggregate":"order","fields":[{"name":"orderId","type":"string","idAttribute":true},{"name":"accountId","type":"string"}]}},
          "commands":{
            "open-account":{"name":"Open Account","aggregate":"account","fields":[{"name":"accountId","type":"string","idAttribute":true}]},
            "mark-account":{"name":"Mark Account","aggregate":"account","fields":[{"name":"accountId","type":"string","idAttribute":true}]},
            "pay-order":{"name":"Pay Order","aggregate":"order","fields":[{"name":"orderId","type":"string","idAttribute":true},{"name":"accountId","type":"string"}]}},
          "readModels":{"orders":{"name":"Orders","builtFromEventIds":["order-paid"],"fields":[{"name":"orderId","type":"string","idAttribute":true},{"name":"accountId","type":"string"}]}},
          "automations":{"mark":{"name":"Mark"}},
          "screens":{"sc":{"name":"Sc"}},
          "slices":[
            {"id":"open","name":"Open","pattern":"stateChange","swimlaneId":"s","status":"planned","screenId":"sc","commandId":"open-account","eventIds":["account-opened"],"scenarios":[
              {"id":"opened","name":"opened","kind":"stateChange","given":[],"when":{"commandId":"open-account","data":{"accountId":"a1"}},"then":{"events":[{"eventId":"account-opened","data":{"accountId":"a1"}}]}}]},
            {"id":"pay","name":"Pay","pattern":"stateChange","swimlaneId":"s","status":"planned","screenId":"sc","commandId":"pay-order","eventIds":["order-paid"],"scenarios":[
              {"id":"paid","name":"paid","kind":"stateChange","given":[],"when":{"commandId":"pay-order","data":{"orderId":"o1","accountId":"a1"}},"then":{"events":[{"eventId":"order-paid","data":{"orderId":"o1","accountId":"a1"}}]}}]},
            {"id":"mark","name":"Mark","pattern":"automation","swimlaneId":"s","status":"planned","automationId":"mark","triggerEventIds":["order-paid"],"targetIdField":"accountId","commandId":"mark-account","resultEventIds":["account-marked"],"scenarios":[
              {"id":"marked","name":"marked","kind":"stateChange","given":[GIVEN],"when":{"commandId":"mark-account","data":{"accountId":"a1"}},"then":{"events":[{"eventId":"account-marked","data":{"accountId":"a1"}}]}}]}]}
        """;

    private const string MarkedScenario = """"then":{"events":[{"eventId":"account-marked","data":{"accountId":"a1"}}]}}"""";

    private static List<string> Warnings(string document, string about) =>
        DocumentMapper.Map(DocumentLoader.Parse(document)).Report.Warnings.Where(w => w.Contains(about)).ToList();

    [Fact]
    public void ARowKeptUnderAnothersIdIsReported()
    {
        var node = JsonNode.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Codegen", "TestData", "repeated-outcomes.json")))!;
        var awards = node["readModels"]!["awards"]!;
        foreach (var field in awards["fields"]!.AsArray())
            if ((string?)field!["name"] == "awardId") field["idAttribute"] = true;
            else field.AsObject().Remove("idAttribute");
        Assert.Empty(Warnings(node.ToJsonString(), "takes it over"));

        awards.AsObject().Remove("rowKeyField");
        awards.AsObject().Remove("rowsSharedBecause");
        var warning = Assert.Single(Warnings(node.ToJsonString(), "takes it over"));
        Assert.Contains("grant-awarded", warning);
        Assert.Contains("\"rowKeyField\": [\"grantRoundId\",\"awardId\"]", warning);
    }

    [Fact]
    public void AnAutomationThatOnlyStartsWhatAnotherStartsIsReported()
    {
        var fresh = MarkAccount.Replace("GIVEN", "");
        var warning = Assert.Single(Warnings(fresh, "already there"));
        Assert.Contains("mark-account", warning);
        Assert.Contains("OpenAccount", warning);

        // a scenario begins with the account there
        Assert.Empty(Warnings(MarkAccount.Replace("GIVEN", """{"eventId":"account-opened","data":{"accountId":"a1"}}"""), "already there"));

        // a scenario shows it refused, so the refusal is meant
        var refused = fresh.Replace(MarkedScenario, MarkedScenario + """
            ,{"id":"refused","name":"refused","kind":"error","given":[{"eventId":"account-opened","data":{"accountId":"a1"}}],"when":{"commandId":"mark-account","data":{"accountId":"a1"}},"then":{"error":{"message":"account already exists"}}}
            """);
        Assert.NotEqual(fresh, refused);
        Assert.Empty(Warnings(refused, "already there"));

        // the account goes by the order's own id, one for each order: starting it is what the automation is for
        var own = fresh.Replace("""{"name":"orderId","type":"string","idAttribute":true},{"name":"accountId","type":"string"}""",
            """{"name":"orderId","type":"string"},{"name":"accountId","type":"string","idAttribute":true}""");
        Assert.NotEqual(fresh, own);
        Assert.Empty(Warnings(own, "already there"));
    }

    /// <summary>A refusal shown for a request the gateway refuses before it is decided is reported: a caller
    /// from outside never reads the scenario's words.</summary>
    [Fact]
    public void A_refusal_the_gateway_makes_first_is_reported()
    {
        const string fields = """{"name":"Pay Order","aggregate":"order","fields":[{"name":"orderId","type":"string","idAttribute":true},{"name":"accountId","type":"string"}]}""";
        IReadOnlyList<string> About(string data, Func<string, string>? change = null)
        {
            var doc = MarkAccount.Replace("GIVEN", "");
            var with = doc.Replace("""{"id":"paid",""", """{"id":"no-account","name":"No account","kind":"error","given":[],"when":{"commandId":"pay-order","data":DATA},"then":{"error":{"message":"say whose order it is"}}},"""
                .Replace("DATA", data) + """{"id":"paid",""");
            Assert.NotEqual(doc, with);
            var changed = change is null ? with : change(with);
            if (change is not null) Assert.NotEqual(with, changed);
            return Warnings(changed, "is refused before");
        }

        foreach (var data in new[] { """{"orderId":"o1"}""", """{"orderId":"o1","accountId":null}""" })
        {
            var warning = Assert.Single(About(data));
            Assert.Contains("pay-order", warning);
            Assert.Contains("\"accountId\"", warning);
            Assert.Contains("no-account", warning);
        }
        // empty words are a value, for the command's own rules
        Assert.Empty(About("""{"orderId":"o1","accountId":""}"""));
        // the field may be left out
        Assert.Empty(About("""{"orderId":"o1"}""", d => d.Replace(fields, fields.Replace("""{"name":"accountId","type":"string"}""", """{"name":"accountId","type":"string","optional":true}"""))));
        // who may send it is asked first
        Assert.Empty(About("""{"orderId":"o1"}""", d => d.Replace("say whose order it is", "not authorized")));
        // sent by another system: no request from outside carries it
        Assert.Empty(About("""{"orderId":"o1"}""", d => d.Replace("\"screenId\":\"sc\",\"commandId\":\"pay-order\"", "\"commandId\":\"pay-order\"")
            .Replace("""{"name":"Pay Order",""", """{"name":"Pay Order","public":{"version":1},""")));
    }
}
