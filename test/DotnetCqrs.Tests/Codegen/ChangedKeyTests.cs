using System.Text.Json.Nodes;
using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Generation;
using DotnetCqrs.Codegen.Mapping;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>A read model whose document names another key than its table was made with: with rows it is refused
/// at the start, by name and with the way out; with none, the table takes the new key.</summary>
[Trait("Category", "Compiles")]
public class ChangedKeyTests
{
    private const string ProgramCs = """"
        using DotnetCqrs.EventStore;
        using DotnetCqrs.ReadModels;
        using Generated.Grant_round;

        var store = await SqliteReadModelStore.OpenAsync(":memory:");
        async Task RunAsync(string sql)
        {
            await using var command = store.Connection.CreateCommand();
            command.CommandText = sql;
            await command.ExecuteNonQueryAsync();
        }
        await RunAsync("CREATE TABLE awards (recipient_id TEXT PRIMARY KEY, award_id TEXT, closing_date TEXT, amount TEXT)");
        var projection = new AwardsProjection(store);
        if (ROWS)
        {
            await RunAsync("INSERT INTO awards (recipient_id) VALUES ('r1')");
            try { await projection.InitAsync(); Console.WriteLine("started"); }
            catch (InvalidOperationException ex) { Console.WriteLine("refused: " + ex.Message); }
            return 0;
        }
        await projection.InitAsync();
        await projection.ApplyAsync(new Event(1, "e1", "grant_round", "g1", 1, "GrantAwarded",
            """{"grantRoundId":"g1","recipientId":"r1","awardId":"g1:r1","closingDate":"2026-09-30","amount":{"$pii":{"s":"r1","c":"x"}}}""", "{}", "2026-10-01T00:00:00Z"), default);
        await projection.InitAsync(); // started again, with its row
        await using var select = store.Connection.CreateCommand();
        select.CommandText = "SELECT award_id FROM awards";
        Console.WriteLine("row " + await select.ExecuteScalarAsync());
        return 0;
        """";

    private static Task<(bool Success, string Output)> RunAsync(bool rows)
    {
        var doc = JsonNode.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Codegen", "TestData", "repeated-outcomes.json")))!;
        var files = DocumentMapper.Map(DocumentLoader.Parse(doc.ToJsonString())).Domains.SelectMany(CSharpGenerator.Generate).ToList();
        var hook = new GeneratedFile("Grant_roundDecider.Hand.cs", """
            namespace Generated.Grant_round;
            public static partial class Grant_roundDecider
            {
                private static partial IEnumerable<GrantAwardedPayload> CloseGrantRoundOutcome0GrantAwarded(Grant_roundState state, DotnetCqrs.Deciders.Command cmd) => [];
            }
            """);
        return InMemoryProgram.RunAsync([.. files, hook], ProgramCs.Replace("ROWS", rows ? "true" : "false"));
    }

    [Fact]
    public async Task A_table_with_rows_is_refused_at_the_start_with_the_way_out()
    {
        var (success, output) = await RunAsync(rows: true);

        Assert.True(success, output);
        Assert.Contains("refused: read model table \"awards\"", output);
        Assert.Contains("\"recipient_id\"", output);
        Assert.Contains("\"award_id\"", output);
        Assert.Contains("new name", output);
    }

    [Fact]
    public async Task A_table_with_no_rows_takes_the_new_key()
    {
        var (success, output) = await RunAsync(rows: false);

        Assert.True(success, output);
        Assert.Contains("row g1:r1", output);
    }
}
