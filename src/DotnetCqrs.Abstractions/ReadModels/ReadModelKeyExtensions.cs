using System.Data;
using System.Data.Common;

namespace DotnetCqrs.ReadModels;

/// <summary>What a generated projection asks of its table before it writes to it.</summary>
public static class ReadModelKeyExtensions
{
    /// <summary>
    /// Whether <paramref name="table"/>, which is there, has <paramref name="key"/> as its key. A table made
    /// when the document named another key is dropped while it has no rows, and the answer is false: create it
    /// again. With rows it is refused, naming both keys, and nothing is touched: they stand under the old key,
    /// and the way out is a new name for the read model, which is then filled from the events.
    /// </summary>
    public static async Task<bool> KeepsKeyAsync(this IReadModelStore store, string table, string key, CancellationToken ct = default)
    {
        string? old = null;
        bool hasRows;
        await using (var select = store.Connection.CreateCommand())
        {
            select.CommandText = $"SELECT * FROM {table} LIMIT 1";
            await using var reader = await select.ExecuteReaderAsync(CommandBehavior.KeyInfo, ct);
            foreach (DataRow column in reader.GetSchemaTable()!.Rows)
                if (column["IsKey"] is true) old = (string)column["ColumnName"];
            hasRows = await reader.ReadAsync(ct);
        }
        if (string.Equals(old, key, StringComparison.OrdinalIgnoreCase)) return true;
        if (hasRows)
            throw new InvalidOperationException($"read model table \"{table}\": its rows are keyed by \"{old}\" and it now says \"{key}\": " +
                "a view that has rows can't change its key. Give it a new name, and it is filled from the events");
        await using var drop = store.Connection.CreateCommand();
        drop.CommandText = $"DROP TABLE {table}";
        await drop.ExecuteNonQueryAsync(ct);
        return false;
    }
}
