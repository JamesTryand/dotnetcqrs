using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Generation;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Codegen.Verification;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>Schema 6.6.0 <c>continues</c>/<c>carriesTo</c>, on eventmodelschema's own example: a record split into years,
/// its scenarios the same rules before a year is closed and after, on two streams.</summary>
[Trait("Category", "Compiles")]
public class BroughtForwardTests
{
    private static string Example() =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Codegen", "TestData", "brought-forward.json"));

    private static async Task AllPassAsync(string json)
    {
        var doc = DocumentLoader.Parse(json);
        var results = await ScenarioVerifier.VerifyAsync(doc, DocumentMapper.Map(doc));
        Assert.Equal(14, results.Count);
        Assert.All(results, r => Assert.True(r.Passed, $"{r.ScenarioId}: {r.Detail}"));
    }

    [Fact(Timeout = 120000)]
    public Task Every_scenario_of_the_example_passes() => AllPassAsync(Example());

    [Fact(Timeout = 120000)]
    public Task They_pass_with_personal_data_in_the_state_brought_forward()
    {
        var node = JsonNode.Parse(Example())!;
        foreach (var (kind, id) in new[] { ("events", "record-opened"), ("commands", "open-record") })
            node[kind]![id]!["fields"]!.AsArray().Add(
                JsonNode.Parse("""{"name":"email","type":"string","pii":true,"piiSubject":"ownerId"}"""));
        return AllPassAsync(node.ToJsonString().Replace("\"ownerId\":\"jo\"", "\"ownerId\":\"jo\",\"email\":\"jo@example.com\""));
    }

    [Theory]
    [InlineData("\"continues\": \"previousId\"", "\"continues\": \"nowhere\"", "must have it as one string field")]
    [InlineData("\"carriesTo\": \"nextId\"", "\"carriesTo\": \"nowhere\"", "must have it as one string field")]
    [InlineData("\"continues\": \"previousId\",", "", "no event of \"memberRecord\" continues one")]
    [InlineData("\"eventId\": \"books-borrowed\"", "\"eventId\": \"books-borrowed\", \"stream\": \"x\"", "command scenario only")]
    public void What_the_runtime_could_not_do_is_refused(string from, string to, string problem)
    {
        var json = Example();
        var at = json.IndexOf(from, StringComparison.Ordinal);
        Assert.True(at >= 0);
        json = json[..at] + to + json[(at + from.Length)..];

        var refused = Assert.ThrowsAny<Exception>(() => DocumentMapper.Map(DocumentLoader.Parse(json)));

        Assert.Contains(problem, refused.Message);
    }

    private static string StateVersion(string json) =>
        Regex.Match(string.Join("\n", DocumentMapper.Map(DocumentLoader.Parse(json)).Domains.SelectMany(CSharpGenerator.Generate).Select(f => f.Source)),
            "StateVersion = \"([0-9a-f]{16})\"").Groups[1].Value;

    [Fact]
    public void The_state_version_follows_the_fold_alone()
    {
        var version = StateVersion(Example());

        Assert.Equal(16, version.Length);
        Assert.Equal(version, StateVersion(Example().Replace("that is more books than the limit", "too many")));
        Assert.NotEqual(version, StateVersion(Example().Replace("\"Limit Changed\"", "\"Limit Set\"")));
    }
}
