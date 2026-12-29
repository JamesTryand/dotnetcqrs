using System.Net;
using System.Text;
using System.Text.Json;
using DotnetCqrs.Codegen.Generation;
using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Codegen.Model;
using DotnetCqrs.Deciders;
using DotnetCqrs.EventStore;
using DotnetCqrs.Host;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;

namespace DotnetCqrs.Tests;

/// <summary>What a request from outside must carry (<see cref="CommandRequests"/>): the table pocketcqrs keeps
/// (cmdauth/request_test.go), one row for each way it can be wrong, and that a refused one records nothing.</summary>
public class CommandRequestsTests
{
    private const string NotSentTo = "is not the id it was sent to";

    [Theory]
    [InlineData("all of it", """{"purchaseId":"p1","offeringId":"o1"}""", null)]
    [InlineData("a field nobody declared is no matter", """{"purchaseId":"p1","offeringId":"o1","note":"x"}""", null)]
    [InlineData("empty words are the rules' to refuse", """{"purchaseId":"p1","offeringId":""}""", null)]
    [InlineData("another type is the decider's to refuse", """{"purchaseId":"p1","offeringId":7}""", null)]
    [InlineData("no is a value", """{"purchaseId":"p1","offeringId":false}""", null)]
    [InlineData("a field left out", """{"purchaseId":"p1"}""", "the command is missing \"offeringId\"")]
    [InlineData("a field set to nothing", """{"purchaseId":"p1","offeringId":null}""", "the command is missing \"offeringId\"")]
    [InlineData("a field under another spelling", """{"purchaseId":"p1","OfferingId":"o1"}""", "the command is missing \"offeringId\"")]
    [InlineData("the id left out", """{"offeringId":"o1"}""", "the command is missing \"purchaseId\"")]
    [InlineData("both left out", "{}", "the command is missing \"purchaseId\", \"offeringId\"")]
    [InlineData("another's id", """{"purchaseId":"p2","offeringId":"o1"}""", "the command's \"purchaseId\" " + NotSentTo)]
    [InlineData("an empty id", """{"purchaseId":"","offeringId":"o1"}""", "the command's \"purchaseId\" " + NotSentTo)]
    [InlineData("an id that is not words", """{"purchaseId":1,"offeringId":"o1"}""", "the command's \"purchaseId\" " + NotSentTo)]
    [InlineData("another's id under a second spelling", """{"purchaseId":"p1","PurchaseID":"p2","offeringId":"o1"}""", "the command's \"PurchaseID\" " + NotSentTo)]
    [InlineData("nothing under a second spelling", """{"purchaseId":"p1","offeringId":"o1","OfferingId":null}""", "the command is missing \"offeringId\"")]
    [InlineData("the id twice: the last is the one decided on", """{"purchaseId":"p2","purchaseId":"p1","offeringId":"o1"}""", null)]
    [InlineData("half a character", """{"purchaseId":"\ud800","offeringId":"o1"}""", "the command body holds a character that cannot be read")]
    public void A_request_carries_what_its_command_needs(string name, string payload, string? refusal)
    {
        var requests = new CommandRequests { { "purchase", "Buy", "purchaseId", ["purchaseId", "offeringId"] } };
        using var body = JsonDocument.Parse(payload);
        Assert.True(refusal == requests.Refusal("purchase", "Buy", "p1", body.RootElement), name);
        // however the command is spelt; one no document names is not checked
        Assert.Equal(refusal, requests.Refusal("Purchase", "buy", "p1", body.RootElement));
        Assert.Null(requests.Refusal("purchase", "Unheard", "p1", body.RootElement));
    }

    [Fact]
    public void An_optional_id_may_be_left_out_but_never_be_anothers()
    {
        var requests = new CommandRequests { { "purchase", "Buy", "purchaseId", [] } };
        using var without = JsonDocument.Parse("{}");
        using var anothers = JsonDocument.Parse("""{"purchaseId":"p2"}""");
        Assert.Null(requests.Refusal("purchase", "Buy", "p1", without.RootElement));
        Assert.NotNull(requests.Refusal("purchase", "Buy", "p1", anothers.RootElement));
    }

    [Theory]
    [InlineData("""{"parcelId":7}""", true)]
    [InlineData("""{"parcelId":"7"}""", true)]
    [InlineData("""{"parcelId":8}""", false)]
    public void An_id_the_document_calls_a_number_is_the_number_in_the_address(string payload, bool fine)
    {
        var requests = new CommandRequests { { "parcel", "Open", "parcelId", ["parcelId"] } };
        using var body = JsonDocument.Parse(payload);
        Assert.Equal(fine, requests.Refusal("parcel", "Open", "7", body.RootElement) is null);
    }

    [Fact]
    public void Two_commands_whose_names_differ_by_their_capitals_each_have_their_own()
    {
        var requests = new CommandRequests { { "door", "ReOpen", null, ["why"] }, { "door", "Reopen", null, ["by"] } };
        using var body = JsonDocument.Parse("""{"why":"x"}""");
        Assert.Null(requests.Refusal("door", "ReOpen", "d1", body.RootElement));
        Assert.NotNull(requests.Refusal("door", "Reopen", "d1", body.RootElement));
    }

    [Fact]
    public void What_an_accepted_scenario_leaves_out_is_not_needed()
    {
        var document = DocumentLoader.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Codegen", "TestData", "outcome-copies.json")));
        var ship = DocumentMapper.Map(document).Domains.SelectMany(d => d.Commands).First(c => c.Name == "ShipParcel");
        Assert.Equal(["parcelId"], ship.Needs);
    }

    [Fact]
    public async Task A_refused_request_records_nothing_and_what_the_host_sends_itself_is_decided_as_it_comes()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var registry = new DeciderRegistry(store);
        registry.Register("task", new Decider<bool>
        {
            InitialState = () => false,
            Decide = (_, cmd) => [new NewEvent("TaskCreated", cmd.Payload)],
            Evolve = (_, ev) => ev.Type == "TaskCreated",
        });
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddSingleton(registry);
        await using var app = builder.Build();
        var requests = new CommandRequests { { "task", "CreateTask", "taskId", ["taskId", "title"] } };
        app.MapCqrsGateway(requests: requests);
        await app.StartAsync();
        using var client = app.GetTestServer().CreateClient();
        async Task<(HttpStatusCode, string)> Send(string id, string body, string? key = null)
        {
            using var request = new HttpRequestMessage(HttpMethod.Post, $"/api/cqrs/task/{id}/CreateTask") { Content = new StringContent(body, Encoding.UTF8, "application/json") };
            if (key is not null) request.Headers.Add("Idempotency-Key", key);
            using var response = await client.SendAsync(request);
            return (response.StatusCode, await response.Content.ReadAsStringAsync());
        }

        foreach (var body in (string[])["", """{"taskId":"t1"}""", """{"taskId":"t2","title":"x"}"""])
        {
            var (status, _) = await Send("t1", body);
            Assert.Equal(HttpStatusCode.BadRequest, status);
        }
        var (_, said) = await Send("t1", """{"taskId":"t1"}""");
        Assert.Equal("the command is missing \"title\"", JsonDocument.Parse(said).RootElement.GetProperty("detail").GetString());
        Assert.Empty(await store.LoadStreamAsync("task", "t1"));
        Assert.Empty(await store.LoadStreamAsync("task", "t2"));

        const string whole = """{"taskId":"t1","title":"x"}""";
        Assert.Equal(HttpStatusCode.OK, (await Send("t1", whole, "k1")).Item1);
        // an answer already given is given again, whatever the command has come to need
        requests.Add("task", "CreateTask", "taskId", ["taskId", "title", "owner"]);
        Assert.Equal(HttpStatusCode.OK, (await Send("t1", whole, "k1")).Item1);
        Assert.Equal(HttpStatusCode.BadRequest, (await Send("t1", whole, "k2")).Item1);

        // a reaction, a link and a call out's answer come this way: nobody is there to be refused
        await registry.HandleWithMetaAsync("task", "t3", new Command("CreateTask", "{}"), null, default);
        Assert.Single(await store.LoadStreamAsync("task", "t3"));
    }
}
