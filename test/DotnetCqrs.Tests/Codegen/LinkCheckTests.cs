using System.Text.Json.Nodes;
using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Codegen.Verification;
using DotnetCqrs.Deciders;
using DotnetCqrs.Edges;
using DotnetCqrs.EventStore;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>
/// A link between two systems tested in code only. The link-* test data is pocketcqrs's (emschema/testdata/link), byte
/// for byte: link-messages.json is what both runtimes send for the same model and what both accept, so a link may have
/// either runtime at either end.
/// </summary>
[Trait("Category", "Compiles")]
public class LinkCheckTests
{
    private const int TimeoutMs = 120000;

    private static string TestData(string name) => Path.Combine(AppContext.BaseDirectory, "Codegen", "TestData", name);

    private static (DotnetCqrs.Codegen.Model.Document Document, MappingResult Mapped, SystemEdges Edges) System(string file)
    {
        var doc = DocumentLoader.LoadFromFile(TestData(file));
        return (doc, DocumentMapper.Map(doc), ArchitectureEdges.ForViews([TestData("link-library.architecture.json")], [], doc, TestData(file)));
    }

    private static IReadOnlyList<EdgeMessage> Messages() => LinkCheck.Read(File.ReadAllText(TestData("link-messages.json")));

    private static async Task<IReadOnlyList<LinkResult>> ReceiveAsync(IReadOnlyList<EdgeMessage> messages, params string[] only)
    {
        var (doc, mapped, edges) = System("link-lending.json");
        return await LinkCheck.ReceiveAsync(doc, edges, messages, d => ScenarioVerifier.VerifyAsync(d, mapped), only);
    }

    [Fact(Timeout = TimeoutMs)]
    public async Task Sends_what_the_sender_publishes_as_pocketcqrs_does()
    {
        var (doc, mapped, edges) = System("link-members.json");

        var (messages, results) = await LinkCheck.SendAsync(doc, edges, d => ScenarioVerifier.VerifyAsync(d, mapped));

        Assert.All(results, r => Assert.True(r.Passed, r.Detail));
        var got = JsonNode.Parse(LinkCheck.Write(messages));
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse(File.ReadAllText(TestData("link-messages.json"))), got), got!.ToJsonString());
    }

    [Fact(Timeout = TimeoutMs)]
    public async Task Accepts_the_messages_pocketcqrs_sends()
    {
        var results = await ReceiveAsync(Messages());

        Assert.Equal(2, results.Count);
        Assert.All(results, r => Assert.True(r.Passed, r.Detail));
        Assert.Contains("records BorrowerRegistered", results[0].Detail);
        Assert.Contains("records BorrowerMoved", results[1].Detail);
    }

    [Fact(Timeout = TimeoutMs)]
    public async Task Runs_a_hosts_own_deciders()
    {
        var (doc, mapped, edges) = System("link-lending.json");
        var host = new HostDeciders((registry, _) => registry.Register("borrower", new Decider<int>
        {
            InitialState = () => 0,
            Decide = (_, cmd) => cmd.Name == "MoveBorrower"
                ? throw new InvalidOperationException("this host moves no one")
                : [new NewEvent("BorrowerRegistered", cmd.Payload)],
            Evolve = (state, _) => state,
        }));

        var results = await LinkCheck.ReceiveAsync(doc, edges, Messages(), d => ScenarioVerifier.VerifyAsync(d, mapped, host));

        Assert.True(results[0].Passed, results[0].Detail);
        Assert.True(results[1].Failed);
        Assert.Contains("this host moves no one", results[1].Detail);
    }

    [Theory(Timeout = TimeoutMs)]
    [InlineData("""{"visits":"3"}""", "visits is a integer, not a string")]
    [InlineData("""{"visits":1.5}""", "visits is a integer, not the number 1.5")]
    [InlineData("""{"cards":[{"kind":1}]}""", "cards[0].kind is a string, not the number 1")]
    [InlineData("""{"branchId":null}""", "branchId is required")]
    [InlineData("""{"memberId":null}""", "every message was dropped")]
    public async Task Refuses_a_wrong_message(string change, string detail)
    {
        var message = Messages()[0];
        foreach (var (k, v) in JsonNode.Parse(change)!.AsObject()) message.Data[k] = v?.DeepClone();

        var results = await ReceiveAsync([message]);

        Assert.Contains(results, r => r.Failed && r.Detail.Contains(detail));
    }

    [Fact(Timeout = TimeoutMs)]
    public async Task Refuses_another_version_and_a_check_of_nothing()
    {
        Assert.Contains("reads v1", Assert.Single(await ReceiveAsync([Messages()[0] with { Version = 2 }])).Detail);
        Assert.Contains("no message for it", Assert.Single(await ReceiveAsync([], "member-becomes-borrower")).Detail);
        Assert.Contains("none of the 0", (await Assert.ThrowsAsync<InvalidOperationException>(() => ReceiveAsync([]))).Message);
        Assert.Contains("no edge \"nope\"", (await Assert.ThrowsAsync<InvalidOperationException>(() => ReceiveAsync([], "nope"))).Message);
    }
}
