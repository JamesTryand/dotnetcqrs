using DotnetCqrs.EventStore;
using DotnetCqrs.Postgres;
using Xunit;

namespace DotnetCqrs.Tests.Postgres;

/// <summary>Postgres parity for <see cref="DeadLetterTests"/>.</summary>
[Collection("postgres")]
public class PostgresDeadLetterTests(PostgresFixture fx)
{
    private async Task<PostgresEventStore> OpenAsync()
        => await PostgresEventStore.OpenAsync(await fx.NewSchemaAsync());

    [SkippableFact]
    public async Task AddDeadLetter_records_a_pending_entry_listed_by_default()
    {
        Skip.IfNot(fx.Available, fx.SkipReason);
        await using var store = await OpenAsync();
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

    [SkippableFact]
    public async Task ResolveDeadLetter_drops_it_from_the_default_pending_listing_but_not_the_full_one()
    {
        Skip.IfNot(fx.Available, fx.SkipReason);
        await using var store = await OpenAsync();
        var appended = await store.AppendAsync("task", "t1", 0, [new NewEvent("TaskCreated", "{}")]);
        await store.AddDeadLetterAsync("extcall:notify", appended[0], "boom");
        var id = (await store.ListDeadLettersAsync()).Single().Id;

        await store.ResolveDeadLetterAsync(id);

        Assert.Empty(await store.ListDeadLettersAsync());
        var all = await store.ListDeadLettersAsync(includeResolved: true);
        Assert.True(Assert.Single(all).Resolved);
    }

    [SkippableFact]
    public async Task A_replay_request_is_listed_oldest_first_taken_off_when_resolved_and_a_failure_is_counted()
    {
        Skip.IfNot(fx.Available, fx.SkipReason);
        await using var store = await OpenAsync();
        var appended = await store.AppendAsync("task", "t1", 0, [new NewEvent("TaskCreated", "{}"), new NewEvent("TaskCreated", "{}")]);
        await store.AddDeadLetterAsync("reactor:grant", appended[0], "boom");
        await store.AddDeadLetterAsync("reactor:grant", appended[1], "boom");
        var ids = (await store.ListDeadLettersAsync()).Select(d => d.Id).ToList();

        await store.RequestDeadLetterRetryAsync(ids[1]);
        await store.RequestDeadLetterRetryAsync(ids[0]);
        await store.RequestDeadLetterRetryAsync(ids[0]);
        Assert.Equal(ids, (await store.RequestedDeadLetterRetriesAsync()).Select(d => d.Id).ToList());

        await store.RecordDeadLetterRetryFailedAsync(ids[0], "still boom");
        var kept = (await store.ListDeadLettersAsync()).Single(d => d.Id == ids[0]);
        Assert.Equal(2, kept.Attempts);
        Assert.Equal("still boom", kept.Error);
        await store.ResolveDeadLetterAsync(ids[1]);
        Assert.Empty(await store.RequestedDeadLetterRetriesAsync());
        await Assert.ThrowsAsync<KeyNotFoundException>(() => store.RequestDeadLetterRetryAsync(ids[1]));
    }

    [SkippableFact]
    public async Task ResolveDeadLetter_throws_for_an_unknown_id()
    {
        Skip.IfNot(fx.Available, fx.SkipReason);
        await using var store = await OpenAsync();
        await Assert.ThrowsAsync<KeyNotFoundException>(() => store.ResolveDeadLetterAsync(999));
    }
}
