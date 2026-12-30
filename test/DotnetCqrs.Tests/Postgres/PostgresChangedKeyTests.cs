using DotnetCqrs.Postgres;
using DotnetCqrs.ReadModels;
using Xunit;

namespace DotnetCqrs.Tests.Postgres;

/// <summary>A table's key is read the same way from Postgres as from SQLite (ChangedKeyTests).</summary>
[Collection("postgres")]
public class PostgresChangedKeyTests(PostgresFixture fx)
{
    [SkippableFact]
    public async Task A_key_is_kept_while_there_are_rows_and_changed_while_there_are_none()
    {
        Skip.IfNot(fx.Available, fx.SkipReason);
        await using var store = await PostgresReadModelStore.OpenAsync(await fx.NewSchemaAsync());
        async Task RunAsync(string sql)
        {
            await using var command = store.Connection.CreateCommand();
            command.CommandText = sql;
            await command.ExecuteNonQueryAsync();
        }
        const string table = "changed_key_lines";
        await RunAsync($"CREATE TABLE {table} (payment_id TEXT PRIMARY KEY, line_id TEXT)");
        await RunAsync($"INSERT INTO {table} VALUES ('p1', 'l1')");

        Assert.True(await store.KeepsKeyAsync(table, "payment_id"));
        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => store.KeepsKeyAsync(table, "line_id"));
        Assert.Contains("\"payment_id\"", refused.Message);
        Assert.Contains("new name", refused.Message);
        Assert.True(await store.KeepsKeyAsync(table, "payment_id"));

        await RunAsync($"DELETE FROM {table}");
        Assert.False(await store.KeepsKeyAsync(table, "line_id"));
        await RunAsync($"CREATE TABLE {table} (line_id TEXT PRIMARY KEY)"); // it was dropped
    }
}
