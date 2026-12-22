using DotnetCqrs.EventStore;

namespace DotnetCqrs.Tests;

public class DeadLetterTests
{
    [Fact]
    public async Task AddDeadLetter_records_a_pending_entry_listed_by_default()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var appended = await store.AppendAsync("task", "t1", 0, [new NewEvent("TaskCreated", "{}")]);

        await store.AddDeadLetterAsync("extcall:notify", appended[0], "boom: connection refused");

        var pending = await store.ListDeadLettersAsync();
        var dl = Assert.Single(pending);
        Assert.Equal("extcall:notify", dl.Consumer);
        Assert.Equal(appended[0].Position, dl.EventPosition);
        Assert.Equal(appended[0].Id, dl.Event.Id);
        Assert.Equal("boom: connection refused", dl.Error);
        Assert.False(dl.Resolved);
    }

    [Fact]
    public async Task ResolveDeadLetter_drops_it_from_the_default_pending_listing_but_not_the_full_one()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var appended = await store.AppendAsync("task", "t1", 0, [new NewEvent("TaskCreated", "{}")]);
        await store.AddDeadLetterAsync("extcall:notify", appended[0], "boom");
        var id = (await store.ListDeadLettersAsync()).Single().Id;

        await store.ResolveDeadLetterAsync(id);

        Assert.Empty(await store.ListDeadLettersAsync());
        var all = await store.ListDeadLettersAsync(includeResolved: true);
        Assert.True(Assert.Single(all).Resolved);
    }

    [Fact]
    public async Task ResolveDeadLetter_throws_for_an_unknown_id()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        await Assert.ThrowsAsync<KeyNotFoundException>(() => store.ResolveDeadLetterAsync(999));
    }

    [Fact]
    public async Task A_pending_letter_holds_its_streams_for_later_events_only()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var appended = await store.AppendAsync("task", "t1", 0, [new NewEvent("TaskCreated", "{}"), new NewEvent("TaskCreated", "{}")]);
        var stream = new StreamRef("offering", "s");
        var id = await store.AddDeadLetterHoldingAsync("reactor:grant", appended[0], "boom", [stream, stream]);

        Assert.Null(await store.HoldingBeforeAsync(stream, appended[0].Position));
        Assert.Equal(new HeldBy(id, appended[0].Position), await store.HoldingBeforeAsync(stream, appended[1].Position));
        Assert.Null(await store.HoldingBeforeAsync(new StreamRef("offering", "t"), appended[1].Position));
        Assert.Equal([stream], Assert.Single(await store.ListDeadLettersAsync()).Holds);

        await store.RecordDeadLetterAttemptAsync(id, "still boom");
        var kept = Assert.Single(await store.ListDeadLettersAsync());
        Assert.Equal(2, kept.Attempts);
        Assert.Equal("still boom", kept.Error);
        await Assert.ThrowsAsync<KeyNotFoundException>(() => store.RecordDeadLetterAttemptAsync(999, "x"));

        await store.ResolveDeadLetterAsync(id);
        Assert.Null(await store.HoldingBeforeAsync(stream, appended[1].Position));
    }

    [Fact]
    public async Task A_reaction_retry_is_kept_listed_and_turned_into_a_letter()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var appended = await store.AppendAsync("task", "t1", 0, [new NewEvent("TaskCreated", "{}"), new NewEvent("TaskCreated", "{}")]);
        StreamRef s = new("offering", "s"), t = new("offering", "t");
        var at = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_123);
        var (first, second) = (appended[0].Position, appended[1].Position);
        await store.SaveReactionRetryAsync(new ReactionRetry(0, "reactor:a", first, "boom", 1, at, at.AddSeconds(1), false, [s, t, s]));
        await store.SaveReactionRetryAsync(new ReactionRetry(0, "reactor:b", second, "waits", 0, null, null, true, [s]));
        // The same consumer and event again: one entry, with what it holds now.
        await store.SaveReactionRetryAsync(new ReactionRetry(0, "reactor:a", first, "boom again", 2, at, at.AddSeconds(3), false, [s]));

        var retries = await store.ListReactionRetriesAsync();
        Assert.Equal(2, retries.Count);
        Assert.Equal(("reactor:a", first, "boom again", 2L, at, at.AddSeconds(3), false),
            (retries[0].Consumer, retries[0].EventPosition, retries[0].Error, retries[0].Attempts, retries[0].First, retries[0].Next, retries[0].Waiting));
        Assert.Equal([s], retries[0].Holds);
        Assert.True(retries[1].Waiting);
        Assert.Null(retries[1].First);
        Assert.Equal(new RetriedBy("reactor:a", first), await store.RetryHoldingBeforeAsync(s, second));
        Assert.Null(await store.RetryHoldingBeforeAsync(s, first));
        Assert.Null(await store.RetryHoldingBeforeAsync(t, second));

        var letter = await store.KeepReactionRetryAsync("reactor:a", appended[0], 3, "kept", [s]);
        Assert.Null(await store.RetryHoldingBeforeAsync(s, second));
        Assert.Equal(new HeldBy(letter, first), await store.HoldingBeforeAsync(s, second));
        Assert.Equal(3, Assert.Single(await store.ListDeadLettersAsync()).Attempts);
        await store.SettleReactionRetryAsync(Assert.Single(await store.ListReactionRetriesAsync()).Id);
        Assert.Empty(await store.ListReactionRetriesAsync());
    }

    [Fact]
    public async Task A_letter_without_holds_holds_nothing()
    {
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var appended = await store.AppendAsync("offering", "s", 0, [new NewEvent("Offered", "{}")]);
        await store.AddDeadLetterAsync("extcall:notify", appended[0], "boom");
        Assert.Null(await store.HoldingBeforeAsync(new StreamRef("offering", "s"), 99));
        Assert.Empty(Assert.Single(await store.ListDeadLettersAsync()).Holds!);
    }

    [Fact]
    public async Task A_store_from_before_holds_lists_its_letters_read_only_and_gains_the_table_when_opened_writable()
    {
        var path = Path.Combine(Path.GetTempPath(), $"dotnetcqrs-holds-{Guid.NewGuid():N}.db");
        try
        {
            await using (var store = await SqliteEventStore.OpenAsync(path))
            {
                var appended = await store.AppendAsync("task", "t1", 0, [new NewEvent("TaskCreated", "{}")]);
                await store.AddDeadLetterAsync("reactor:grant", appended[0], "boom");
            }
            // As a store made by v0.56.0: no holds table.
            await using (var raw = new Microsoft.Data.Sqlite.SqliteConnection($"Data Source={path};Pooling=False"))
            {
                await raw.OpenAsync();
                await using var drop = raw.CreateCommand();
                drop.CommandText = "DROP TABLE dead_letter_holds";
                await drop.ExecuteNonQueryAsync();
            }
            await using (var readOnly = await SqliteEventStore.OpenReadOnlyAsync(path))
            {
                Assert.Empty(Assert.Single(await readOnly.ListDeadLettersAsync()).Holds!);
                Assert.Null(await readOnly.HoldingBeforeAsync(new StreamRef("offering", "s"), 9));
            }
            await using (var writable = await SqliteEventStore.OpenAsync(path))
            {
                Assert.Null(await writable.HoldingBeforeAsync(new StreamRef("offering", "s"), 9));
                var appended = await writable.AppendAsync("task", "t2", 0, [new NewEvent("TaskCreated", "{}")]);
                await writable.AddDeadLetterHoldingAsync("reactor:grant", appended[0], "boom", [new StreamRef("offering", "s")]);
                Assert.NotNull(await writable.HoldingBeforeAsync(new StreamRef("offering", "s"), 99));
            }
        }
        finally
        {
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            File.Delete(path);
        }
    }
}
