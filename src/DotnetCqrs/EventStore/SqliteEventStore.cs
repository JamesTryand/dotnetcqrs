using System.Globalization;
using System.Text.Json;
using Microsoft.Data.Sqlite;
using DotnetCqrs.Consumers;
using DotnetCqrs.ExtCalling;
using DotnetCqrs.Outbox;

namespace DotnetCqrs.EventStore;

/// <summary>
/// An append-only event log backed by a single SQLite file. Appending IS the
/// commit; a per-aggregate sequence gives optimistic concurrency, a global
/// auto-increment position gives a total order. Also satisfies
/// <see cref="IPollSource"/> and <see cref="ICheckpointStore"/>, the ports a
/// <see cref="ConsumerEngine"/> needs — checkpoints normally live in the same
/// store being polled.
/// </summary>
public sealed class SqliteEventStore : IEventStore, IDeadLetterStore, IReactionRetries, IHeartbeatStore, IExtCallOutbox, IOutbox
{
    private const string Schema = """
        CREATE TABLE IF NOT EXISTS events (
            position     INTEGER PRIMARY KEY AUTOINCREMENT,
            id           TEXT NOT NULL UNIQUE,
            aggregate    TEXT NOT NULL,
            aggregate_id TEXT NOT NULL,
            sequence     INTEGER NOT NULL,
            type         TEXT NOT NULL,
            data         TEXT NOT NULL,
            metadata     TEXT NOT NULL DEFAULT '{}',
            created      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            UNIQUE (aggregate, aggregate_id, sequence)
        );
        CREATE INDEX IF NOT EXISTS idx_events_stream ON events (aggregate, aggregate_id, sequence);
        -- Which stream continues which (Continuation). Unique: a stream is continued once.
        CREATE UNIQUE INDEX IF NOT EXISTS idx_events_continues ON events (aggregate, CASE WHEN json_valid(metadata) THEN json_extract(metadata, '$.continues') END)
            WHERE CASE WHEN json_valid(metadata) THEN json_extract(metadata, '$.continues') END IS NOT NULL;

        CREATE TABLE IF NOT EXISTS consumer_checkpoints (
            name     TEXT PRIMARY KEY,
            position INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS dead_letters (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            consumer     TEXT NOT NULL,
            event_pos    INTEGER NOT NULL,
            event        TEXT NOT NULL,
            error        TEXT NOT NULL,
            attempts     INTEGER NOT NULL DEFAULT 1,
            first_failed TEXT NOT NULL,
            last_failed  TEXT NOT NULL,
            resolved     INTEGER NOT NULL DEFAULT 0
        );

        -- The streams a reactor's dead letter holds back (IDeadLetterHolds): a later reaction to one waits behind it.
        CREATE TABLE IF NOT EXISTS dead_letter_holds (
            dead_letter_id INTEGER NOT NULL,
            aggregate      TEXT NOT NULL,
            aggregate_id   TEXT NOT NULL,
            PRIMARY KEY (aggregate, aggregate_id, dead_letter_id)
        );

        -- Reactions being retried (IReactionRetries), each holding the streams it has not yet reached.
        CREATE TABLE IF NOT EXISTS reaction_retries (
            id        INTEGER PRIMARY KEY AUTOINCREMENT,
            consumer  TEXT NOT NULL,
            event_pos INTEGER NOT NULL,
            error     TEXT NOT NULL,
            attempts  INTEGER NOT NULL,
            first_ms  INTEGER NOT NULL,
            next_ms   INTEGER NOT NULL,
            waiting   INTEGER NOT NULL,
            settled   INTEGER NOT NULL DEFAULT 0
        );
        CREATE UNIQUE INDEX IF NOT EXISTS idx_reaction_retries_open ON reaction_retries (consumer, event_pos) WHERE settled = 0;
        CREATE TABLE IF NOT EXISTS reaction_retry_holds (
            retry_id     INTEGER NOT NULL,
            aggregate    TEXT NOT NULL,
            aggregate_id TEXT NOT NULL,
            PRIMARY KEY (aggregate, aggregate_id, retry_id)
        );

        -- The external caller's outbox: events waiting for ExtCallOutboxWorker, one per consumer and event.
        CREATE TABLE IF NOT EXISTS extcall_outbox (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            consumer        TEXT NOT NULL,
            event_id        TEXT NOT NULL,
            event_pos       INTEGER NOT NULL,
            event           TEXT NOT NULL,
            attempts        INTEGER NOT NULL DEFAULT 0,
            next_attempt_at TEXT NOT NULL,
            follow_ups      TEXT,
            dispatched      INTEGER NOT NULL DEFAULT 0,
            UNIQUE (consumer, event_id)
        );
        CREATE INDEX IF NOT EXISTS idx_extcall_outbox_due ON extcall_outbox (consumer, next_attempt_at);
        -- The position each of an external caller's rules starts after: earlier events are history, never called for.
        CREATE TABLE IF NOT EXISTS extcall_starts (
            consumer   TEXT NOT NULL,
            event_type TEXT NOT NULL,
            position   INTEGER NOT NULL,
            PRIMARY KEY (consumer, event_type)
        );

        -- The general outbox (IOutbox): work a consumer recorded, done by an OutboxWorker once due.
        CREATE TABLE IF NOT EXISTS outbox (
            consumer TEXT NOT NULL,
            key      TEXT NOT NULL,
            payload  TEXT NOT NULL,
            due      TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (consumer, key)
        );
        CREATE INDEX IF NOT EXISTS idx_outbox_due ON outbox (consumer, due);

        -- The writer heartbeat (health/telemetry contract section 5): one row, never an event.
        CREATE TABLE IF NOT EXISTS writer_heartbeat (
            id             INTEGER PRIMARY KEY CHECK (id = 1),
            writer_node_id TEXT NOT NULL,
            writer_ops_url TEXT NOT NULL,
            written_at     TEXT NOT NULL,
            sequence       INTEGER NOT NULL
        );
        """;

    private readonly SqliteConnection _connection;

    // Serializes every use of the ONE connection. Appends need it so the expected-sequence
    // check and the insert stay atomic (one writer, same as SQLite itself wants for a single
    // file); but reads, checkpoint saves and dead-letter writes share that connection too, and
    // a SqliteConnection is not safe for concurrent use: running one while an append holds a
    // transaction open on it fails (a command on a connection with a pending transaction must
    // carry that transaction), which surfaced as intermittent 500/503s under a busy host. So
    // nothing touches _connection except through Locked().
    private readonly SemaphoreSlim _appendLock = new(1, 1);

    private async Task<T> Locked<T>(Func<Task<T>> body, CancellationToken ct)
    {
        await _appendLock.WaitAsync(ct);
        try { return await body(); }
        finally { _appendLock.Release(); }
    }

    private async Task Locked(Func<Task> body, CancellationToken ct)
    {
        await _appendLock.WaitAsync(ct);
        try { await body(); }
        finally { _appendLock.Release(); }
    }

    private readonly Lock _subscribersLock = new();
    private readonly List<Action<Event>> _subscribers = [];

    // Marks a store opened via OpenReadOnlyAsync: every write method fails fast with
    // ReadOnlyStoreException instead of surfacing an opaque SQLite error.
    private readonly bool _readOnly;

    private SqliteEventStore(SqliteConnection connection, bool readOnly = false)
    {
        _connection = connection;
        _readOnly = readOnly;
    }

    /// <summary>Opens (creating if necessary) the event store at <paramref name="path"/>.</summary>
    public static async Task<SqliteEventStore> OpenAsync(string path, CancellationToken ct = default)
    {
        // Pooling=False: a pooled connection keeps the underlying OS file handle open
        // past DisposeAsync, so a caller that deletes/replaces the file right after
        // closing the store (tests included) hits "file in use" -- this store already
        // holds one dedicated connection for its whole lifetime, so pooling buys nothing.
        var connection = new SqliteConnection($"Data Source={path};Pooling=False");
        await connection.OpenAsync(ct);

        await using (var pragma = connection.CreateCommand())
        {
            pragma.CommandText = "PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 10000;";
            await pragma.ExecuteNonQueryAsync(ct);
        }

        await using (var schema = connection.CreateCommand())
        {
            schema.CommandText = Schema;
            await schema.ExecuteNonQueryAsync(ct);
        }

        return new SqliteEventStore(connection);
    }

    /// <summary>
    /// Opens the event store at <paramref name="path"/> for reading only — the entry
    /// point a same-host secondary uses: it polls the master's own <c>events.db</c>
    /// directly (both processes see the same file; <c>journal_mode = WAL</c>, already set
    /// by the master's own <see cref="OpenAsync"/>, is what makes that concurrent read
    /// safe) and must never append to it. Unlike <see cref="OpenAsync"/>, this creates no
    /// schema and requests no journal mode — <paramref name="path"/> must already exist,
    /// owned and migrated by a master's <see cref="OpenAsync"/>, and a reader has no
    /// reason to ask for the mode the file is already in. Every write method
    /// (<see cref="AppendAsync"/>, <see cref="SaveCheckpointAsync"/>,
    /// <see cref="AddDeadLetterAsync"/>, <see cref="ResolveDeadLetterAsync"/>) throws
    /// <see cref="ReadOnlyStoreException"/>. A secondary's own consumer checkpoints
    /// cannot live in this store either, for the same reason — pass a second, ordinary
    /// (locally writable) <see cref="SqliteEventStore"/> as the
    /// <c>ConsumerEngine</c>'s checkpoint store instead of this one.
    /// </summary>
    public static async Task<SqliteEventStore> OpenReadOnlyAsync(string path, CancellationToken ct = default)
    {
        var connection = new SqliteConnection($"Data Source={path};Mode=ReadOnly;Pooling=False");
        await connection.OpenAsync(ct);

        await using (var pragma = connection.CreateCommand())
        {
            pragma.CommandText = "PRAGMA busy_timeout = 10000;";
            await pragma.ExecuteNonQueryAsync(ct);
        }

        return new SqliteEventStore(connection, readOnly: true);
    }

    /// <summary>
    /// Atomically validates <paramref name="expectedSequence"/> against the stream's
    /// last sequence and appends <paramref name="events"/>. Sequences are 1-based and contiguous.
    /// </summary>
    public Task<IReadOnlyList<Event>> AppendAsync(
        string aggregate, string aggregateId, long expectedSequence, IReadOnlyList<NewEvent> events, CancellationToken ct = default) =>
        AppendDecidedAsync(new DecidedAppend(aggregate, aggregateId, expectedSequence, events, []), ct);

    /// <inheritdoc/>
    public async Task<IReadOnlyList<Event>> AppendDecidedAsync(DecidedAppend append, CancellationToken ct = default)
    {
        if (_readOnly) throw new ReadOnlyStoreException("append");
        var (aggregate, aggregateId, expectedSequence, events, unchanged, carry) = append;
        if (events.Count == 0) return [];
        Continuation.CheckNotReserved(events);

        await _appendLock.WaitAsync(ct);
        try
        {
            await using var transaction = (SqliteTransaction)await _connection.BeginTransactionAsync(ct);

            var current = await CurrentSequenceAsync(transaction, aggregate, aggregateId, ct);
            if (current != expectedSequence)
                throw new ConcurrencyException(aggregate, aggregateId, current, expectedSequence);
            foreach (var head in unchanged)
            {
                var at = await CurrentSequenceAsync(transaction, head.Aggregate, head.AggregateId, ct);
                if (at != head.Sequence)
                    throw new ConcurrencyException(head.Aggregate, head.AggregateId, at, head.Sequence);
            }
            foreach (var newEvent in events)
            {
                // the registry has refused a second continuation: finding one here means it got there in between
                var previous = Continuation.StringField(newEvent.Metadata, Continuation.ContinuesField);
                if (previous.Length > 0 && await ContinuedByAsync(transaction, aggregate, previous, ct) is { } other)
                    throw new ConcurrencyException(aggregate, other, 1, 0);
            }
            if (carry is not null)
            {
                // First, so the log's head is always an event consumers are given.
                if (await ContinuedByAsync(transaction, aggregate, aggregateId, ct) != carry.To
                    || await HasCarriedStateAsync(transaction, aggregate, carry.To, ct))
                    throw new ConcurrencyException(aggregate, carry.To, 0, 0);
                await InsertAsync(transaction, aggregate, carry.To, 0, new NewEvent(Continuation.CarriedStateType, carry.State.ToJson()), ct);
            }

            var appended = new List<Event>(events.Count);
            var sequence = current;
            foreach (var newEvent in events)
            {
                sequence++;
                appended.Add(await InsertAsync(transaction, aggregate, aggregateId, sequence, newEvent, ct));
            }

            await transaction.CommitAsync(ct);
            foreach (var ev in appended)
                Publish(ev);
            return appended;
        }
        finally
        {
            _appendLock.Release();
        }
    }

    /// <summary>Returns up to <paramref name="limit"/> events with position &gt; <paramref name="after"/>,
    /// in position order — the catch-up feed a <see cref="ConsumerEngine"/> polls.</summary>
    public async Task<IReadOnlyList<Event>> PollAsync(long after, int limit, CancellationToken ct = default)
    {
        return await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = """
                SELECT position, id, aggregate, aggregate_id, sequence, type, data, metadata, created
                FROM events WHERE position > $after AND sequence > 0 ORDER BY position LIMIT $limit
                """;
            command.Parameters.AddWithValue("$after", after);
            command.Parameters.AddWithValue("$limit", limit);

            var results = new List<Event>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
                results.Add(ReadEvent(reader));
            return results;
        }, ct);
    }

    /// <inheritdoc/>
    public async Task<IReadOnlyList<Event>> EventsBeforeAsync(IReadOnlyCollection<string> types, long before, CancellationToken ct = default)
    {
        return await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = """
                SELECT position, id, aggregate, aggregate_id, sequence, type, data, metadata, created
                FROM events WHERE position < $before AND sequence > 0 AND type IN (SELECT value FROM json_each($types)) ORDER BY position
                """;
            command.Parameters.AddWithValue("$before", before);
            command.Parameters.AddWithValue("$types", System.Text.Json.JsonSerializer.Serialize(types));

            var results = new List<Event>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
                results.Add(ReadEvent(reader));
            return (IReadOnlyList<Event>)results;
        }, ct);
    }

    /// <summary>The newest committed position, 0 for an empty log.</summary>
    public async Task<long?> HeadPositionAsync(CancellationToken ct = default)
    {
        return await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = "SELECT COALESCE(MAX(position), 0) FROM events";
            return (long)(await command.ExecuteScalarAsync(ct))!;
        }, ct);
    }

    /// <summary>Registers <paramref name="handler"/> to be called (best-effort, in-process)
    /// with each event right after it commits. A consumer needing guaranteed delivery
    /// should poll via <see cref="PollAsync"/> with a durable checkpoint instead.</summary>
    public void Subscribe(Action<Event> handler)
    {
        lock (_subscribersLock)
            _subscribers.Add(handler);
    }

    private void Publish(Event ev)
    {
        List<Action<Event>> subscribers;
        lock (_subscribersLock)
            subscribers = [.. _subscribers];
        foreach (var handler in subscribers)
            _ = Task.Run(() =>
            {
                try { handler(ev); } catch { /* best-effort */ }
            });
    }

    /// <summary>Returns the durable position of a named consumer (0 if none).</summary>
    public async Task<long> CheckpointAsync(string name, CancellationToken ct = default)
    {
        return await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = "SELECT position FROM consumer_checkpoints WHERE name = $name";
            command.Parameters.AddWithValue("$name", name);
            var result = await command.ExecuteScalarAsync(ct);
            return result is null ? 0 : (long)result;
        }, ct);
    }

    /// <summary>Stores the position of a named consumer, committed without waiting for the disk
    /// (<c>synchronous = NORMAL</c> for this statement alone, then the connection's own setting again).
    /// A power cut can lose the last few, which only rewinds the consumer: it applies those events again,
    /// as at-least-once delivery already allows. With WAL the next flushing commit (any append) makes it
    /// durable too. A catch-up saves one per consumer per event, so a flush each was most of its cost.</summary>
    public async Task SaveCheckpointAsync(string name, long position, CancellationToken ct = default)
    {
        if (_readOnly) throw new ReadOnlyStoreException("save checkpoint");
        await Locked(async () =>
        {
            _synchronous ??= await PragmaAsync("PRAGMA synchronous", ct);
            await PragmaAsync($"PRAGMA synchronous = {Math.Min(_synchronous.Value, 1)}", ct);
            try
            {
                await using var command = _connection.CreateCommand();
                command.CommandText = """
                    INSERT INTO consumer_checkpoints (name, position) VALUES ($name, $position)
                    ON CONFLICT (name) DO UPDATE SET position = excluded.position
                    """;
                command.Parameters.AddWithValue("$name", name);
                command.Parameters.AddWithValue("$position", position);
                await command.ExecuteNonQueryAsync(ct);
            }
            finally
            {
                await PragmaAsync($"PRAGMA synchronous = {_synchronous.Value}", CancellationToken.None);
            }
        }, ct);
    }

    // The connection's own synchronous setting, read once: what every statement but a checkpoint runs with.
    private long? _synchronous;

    private async Task<long> PragmaAsync(string sql, CancellationToken ct)
    {
        await using var command = _connection.CreateCommand();
        command.CommandText = sql;
        return await command.ExecuteScalarAsync(ct) is long value ? value : 0;
    }

    /// <summary>The connection's <c>PRAGMA synchronous</c> (2 is FULL), for tests.</summary>
    internal Task<long> SynchronousAsync(CancellationToken ct = default) => Locked(async () =>
    {
        await using var command = _connection.CreateCommand();
        command.CommandText = "PRAGMA synchronous";
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }, ct);

    /// <summary>Returns all events of one stream in sequence order.</summary>
    public async Task<IReadOnlyList<Event>> LoadStreamAsync(string aggregate, string aggregateId, CancellationToken ct = default)
    {
        return await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = """
                SELECT position, id, aggregate, aggregate_id, sequence, type, data, metadata, created
                FROM events WHERE aggregate = $aggregate AND aggregate_id = $aggregateId
                ORDER BY sequence
                """;
            command.Parameters.AddWithValue("$aggregate", aggregate);
            command.Parameters.AddWithValue("$aggregateId", aggregateId);

            var results = new List<Event>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
                results.Add(ReadEvent(reader));
            return results;
        }, ct);
    }

    /// <inheritdoc/>
    public Task<string?> ContinuedByAsync(string aggregate, string aggregateId, CancellationToken ct = default) =>
        Locked(() => ContinuedByAsync(null, aggregate, aggregateId, ct), ct);

    /// <summary>Written to use idx_events_continues.</summary>
    internal const string ContinuedBySql = """
        SELECT aggregate_id FROM events
        WHERE aggregate = $aggregate AND CASE WHEN json_valid(metadata) THEN json_extract(metadata, '$.continues') END = $aggregateId
        """;

    private async Task<string?> ContinuedByAsync(SqliteTransaction? transaction, string aggregate, string aggregateId, CancellationToken ct)
    {
        await using var command = _connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = ContinuedBySql;
        command.Parameters.AddWithValue("$aggregate", aggregate);
        command.Parameters.AddWithValue("$aggregateId", aggregateId);
        return (string?)await command.ExecuteScalarAsync(ct);
    }

    private static async Task<bool> HasCarriedStateAsync(SqliteTransaction transaction, string aggregate, string aggregateId, CancellationToken ct)
    {
        await using var command = transaction.Connection!.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = "SELECT COUNT(*) FROM events WHERE aggregate = $aggregate AND aggregate_id = $aggregateId AND sequence = 0";
        command.Parameters.AddWithValue("$aggregate", aggregate);
        command.Parameters.AddWithValue("$aggregateId", aggregateId);
        return (long)(await command.ExecuteScalarAsync(ct))! > 0;
    }

    private static async Task<long> CurrentSequenceAsync(
        SqliteTransaction transaction, string aggregate, string aggregateId, CancellationToken ct)
    {
        await using var command = transaction.Connection!.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = """
            SELECT COALESCE(MAX(sequence), 0) FROM events
            WHERE aggregate = $aggregate AND aggregate_id = $aggregateId
            """;
        command.Parameters.AddWithValue("$aggregate", aggregate);
        command.Parameters.AddWithValue("$aggregateId", aggregateId);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<Event> InsertAsync(
        SqliteTransaction transaction, string aggregate, string aggregateId, long sequence, NewEvent newEvent, CancellationToken ct)
    {
        var id = Guid.NewGuid().ToString("N");
        var metadata = string.IsNullOrEmpty(newEvent.Metadata) ? "{}" : newEvent.Metadata;

        await using var command = transaction.Connection!.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = """
            INSERT INTO events (id, aggregate, aggregate_id, sequence, type, data, metadata)
            VALUES ($id, $aggregate, $aggregateId, $sequence, $type, $data, $metadata)
            RETURNING position, created
            """;
        command.Parameters.AddWithValue("$id", id);
        command.Parameters.AddWithValue("$aggregate", aggregate);
        command.Parameters.AddWithValue("$aggregateId", aggregateId);
        command.Parameters.AddWithValue("$sequence", sequence);
        command.Parameters.AddWithValue("$type", newEvent.Type);
        command.Parameters.AddWithValue("$data", newEvent.Data);
        command.Parameters.AddWithValue("$metadata", metadata);

        await using var reader = await command.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        var position = reader.GetInt64(0);
        var created = reader.GetString(1);

        return new Event(position, id, aggregate, aggregateId, sequence, newEvent.Type, newEvent.Data, metadata, created);
    }

    /// <summary>Records a permanently failed delivery of <paramref name="ev"/> to
    /// <paramref name="consumer"/> — captured for inspection/manual resolution rather
    /// than blocking the log.</summary>
    public async Task AddDeadLetterAsync(string consumer, Event ev, string error, CancellationToken ct = default)
    {
        if (_readOnly) throw new ReadOnlyStoreException("add dead letter");
        await Locked(async () =>
        {
            var now = DateTime.UtcNow.ToString("yyyy-MM-ddTHH:mm:ss.fffZ");
            await using var command = _connection.CreateCommand();
            command.CommandText = """
                INSERT INTO dead_letters (consumer, event_pos, event, error, first_failed, last_failed)
                VALUES ($consumer, $eventPos, $event, $error, $now, $now)
                """;
            command.Parameters.AddWithValue("$consumer", consumer);
            command.Parameters.AddWithValue("$eventPos", ev.Position);
            command.Parameters.AddWithValue("$event", JsonSerializer.Serialize(ev));
            command.Parameters.AddWithValue("$error", error);
            command.Parameters.AddWithValue("$now", now);
            await command.ExecuteNonQueryAsync(ct);
        }, ct);
    }

    /// <inheritdoc/>
    public async Task<long> AddDeadLetterHoldingAsync(string consumer, Event ev, string error, IReadOnlyCollection<StreamRef> holds,
        CancellationToken ct = default)
    {
        if (_readOnly) throw new ReadOnlyStoreException("add dead letter");
        return await Locked(async () =>
        {
            await using var transaction = (SqliteTransaction)await _connection.BeginTransactionAsync(ct);
            var now = DateTime.UtcNow.ToString("yyyy-MM-ddTHH:mm:ss.fffZ");
            await using var command = _connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = """
                INSERT INTO dead_letters (consumer, event_pos, event, error, first_failed, last_failed)
                VALUES ($consumer, $eventPos, $event, $error, $now, $now)
                RETURNING id
                """;
            command.Parameters.AddWithValue("$consumer", consumer);
            command.Parameters.AddWithValue("$eventPos", ev.Position);
            command.Parameters.AddWithValue("$event", JsonSerializer.Serialize(ev));
            command.Parameters.AddWithValue("$error", error);
            command.Parameters.AddWithValue("$now", now);
            var id = Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
            foreach (var stream in holds.Distinct())
            {
                await using var hold = _connection.CreateCommand();
                hold.Transaction = transaction;
                hold.CommandText = """
                    INSERT INTO dead_letter_holds (dead_letter_id, aggregate, aggregate_id) VALUES ($id, $aggregate, $aggregateId)
                    ON CONFLICT DO NOTHING
                    """;
                hold.Parameters.AddWithValue("$id", id);
                hold.Parameters.AddWithValue("$aggregate", stream.Aggregate);
                hold.Parameters.AddWithValue("$aggregateId", stream.Id);
                await hold.ExecuteNonQueryAsync(ct);
            }
            await transaction.CommitAsync(ct);
            return id;
        }, ct);
    }

    /// <inheritdoc/>
    public async Task<HeldBy?> HoldingBeforeAsync(StreamRef stream, long position, CancellationToken ct = default)
    {
        return await Locked(async () =>
        {
            if (!await HasHoldsTableAsync(ct))
                return null;
            await using var command = _connection.CreateCommand();
            command.CommandText = """
                SELECT d.id, d.event_pos FROM dead_letter_holds h JOIN dead_letters d ON d.id = h.dead_letter_id
                WHERE h.aggregate = $aggregate AND h.aggregate_id = $aggregateId AND d.resolved = 0 AND d.event_pos < $position
                ORDER BY d.event_pos, d.id LIMIT 1
                """;
            command.Parameters.AddWithValue("$aggregate", stream.Aggregate);
            command.Parameters.AddWithValue("$aggregateId", stream.Id);
            command.Parameters.AddWithValue("$position", position);
            await using var reader = await command.ExecuteReaderAsync(ct);
            return await reader.ReadAsync(ct) ? new HeldBy(reader.GetInt64(0), reader.GetInt64(1)) : null;
        }, ct);
    }

    // ---- reactions being retried (IReactionRetries) ----

    private static async Task<object?> RunAsync(SqliteConnection connection, SqliteTransaction? transaction, string sql, CancellationToken ct,
        params (string Name, object Value)[] parameters)
    {
        await using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = sql;
        foreach (var (name, value) in parameters)
            command.Parameters.AddWithValue(name, value);
        return await command.ExecuteScalarAsync(ct);
    }

    /// <inheritdoc/>
    public async Task SaveReactionRetryAsync(ReactionRetry retry, CancellationToken ct = default)
    {
        if (_readOnly) throw new ReadOnlyStoreException("save a reaction retry");
        await Locked(async () =>
        {
            await using var transaction = (SqliteTransaction)await _connection.BeginTransactionAsync(ct);
            var id = Convert.ToInt64(await RunAsync(_connection, transaction, """
                INSERT INTO reaction_retries (consumer, event_pos, error, attempts, first_ms, next_ms, waiting)
                VALUES (@consumer, @position, @error, @attempts, @first, @next, @waiting)
                ON CONFLICT (consumer, event_pos) WHERE settled = 0 DO UPDATE SET
                    error = excluded.error, attempts = excluded.attempts, first_ms = excluded.first_ms,
                    next_ms = excluded.next_ms, waiting = excluded.waiting
                RETURNING id
                """, ct, ("@consumer", retry.Consumer), ("@position", retry.EventPosition), ("@error", retry.Error),
                ("@attempts", retry.Attempts), ("@first", retry.First?.ToUnixTimeMilliseconds() ?? 0L),
                ("@next", retry.Next?.ToUnixTimeMilliseconds() ?? 0L), ("@waiting", retry.Waiting ? 1L : 0L)), CultureInfo.InvariantCulture);
            await RunAsync(_connection, transaction, "DELETE FROM reaction_retry_holds WHERE retry_id = @id", ct, ("@id", id));
            foreach (var stream in retry.Holds.Distinct())
                await RunAsync(_connection, transaction,
                    "INSERT INTO reaction_retry_holds (retry_id, aggregate, aggregate_id) VALUES (@id, @aggregate, @aggregateId)", ct,
                    ("@id", id), ("@aggregate", stream.Aggregate), ("@aggregateId", stream.Id));
            await transaction.CommitAsync(ct);
        }, ct);
    }

    /// <inheritdoc/>
    public async Task<IReadOnlyList<ReactionRetry>> ListReactionRetriesAsync(CancellationToken ct = default)
    {
        return await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = """
                SELECT r.id, r.consumer, r.event_pos, r.error, r.attempts, r.first_ms, r.next_ms, r.waiting, h.aggregate, h.aggregate_id
                FROM reaction_retries r LEFT JOIN reaction_retry_holds h ON h.retry_id = r.id
                WHERE r.settled = 0 ORDER BY r.event_pos, r.id, h.aggregate, h.aggregate_id
                """;
            await using var reader = await command.ExecuteReaderAsync(ct);
            var retries = new List<ReactionRetry>();
            while (await reader.ReadAsync(ct))
            {
                if (retries.Count == 0 || retries[^1].Id != reader.GetInt64(0))
                    retries.Add(new ReactionRetry(reader.GetInt64(0), reader.GetString(1), reader.GetInt64(2), reader.GetString(3),
                        reader.GetInt64(4), At(reader.GetInt64(5)), At(reader.GetInt64(6)), reader.GetInt64(7) != 0, new List<StreamRef>()));
                if (!reader.IsDBNull(8))
                    ((List<StreamRef>)retries[^1].Holds).Add(new StreamRef(reader.GetString(8), reader.GetString(9)));
            }
            return (IReadOnlyList<ReactionRetry>)retries;
        }, ct);

        static DateTimeOffset? At(long ms) => ms == 0 ? null : DateTimeOffset.FromUnixTimeMilliseconds(ms);
    }

    /// <inheritdoc/>
    public async Task<RetriedBy?> RetryHoldingBeforeAsync(StreamRef stream, long position, CancellationToken ct = default)
    {
        return await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = """
                SELECT r.consumer, r.event_pos FROM reaction_retry_holds h JOIN reaction_retries r ON r.id = h.retry_id
                WHERE h.aggregate = @aggregate AND h.aggregate_id = @aggregateId AND r.settled = 0 AND r.event_pos < @position
                ORDER BY r.event_pos, r.id LIMIT 1
                """;
            command.Parameters.AddWithValue("@aggregate", stream.Aggregate);
            command.Parameters.AddWithValue("@aggregateId", stream.Id);
            command.Parameters.AddWithValue("@position", position);
            await using var reader = await command.ExecuteReaderAsync(ct);
            return await reader.ReadAsync(ct) ? new RetriedBy(reader.GetString(0), reader.GetInt64(1)) : null;
        }, ct);
    }

    /// <inheritdoc/>
    public async Task SettleReactionRetryAsync(long id, CancellationToken ct = default)
    {
        if (_readOnly) throw new ReadOnlyStoreException("settle a reaction retry");
        await Locked(async () =>
        {
            await RunAsync(_connection, null, "UPDATE reaction_retries SET settled = 1 WHERE id = @id", ct, ("@id", id));
        }, ct);
    }

    /// <inheritdoc/>
    public async Task<long> KeepReactionRetryAsync(string consumer, Event ev, long attempts, string error,
        IReadOnlyCollection<StreamRef> holds, CancellationToken ct = default)
    {
        if (_readOnly) throw new ReadOnlyStoreException("keep a reaction as a dead letter");
        return await Locked(async () =>
        {
            await using var transaction = (SqliteTransaction)await _connection.BeginTransactionAsync(ct);
            var letter = Convert.ToInt64(await RunAsync(_connection, transaction, """
                INSERT INTO dead_letters (consumer, event_pos, event, error, attempts, first_failed, last_failed)
                VALUES (@consumer, @position, @event, @error, @attempts, @now, @now)
                RETURNING id
                """, ct, ("@consumer", consumer), ("@position", ev.Position), ("@event", JsonSerializer.Serialize(ev)), ("@error", error),
                ("@attempts", attempts), ("@now", DateTime.UtcNow.ToString("yyyy-MM-ddTHH:mm:ss.fffZ"))), CultureInfo.InvariantCulture);
            foreach (var stream in holds.Distinct())
                await RunAsync(_connection, transaction,
                    "INSERT INTO dead_letter_holds (dead_letter_id, aggregate, aggregate_id) VALUES (@id, @aggregate, @aggregateId)", ct,
                    ("@id", letter), ("@aggregate", stream.Aggregate), ("@aggregateId", stream.Id));
            await RunAsync(_connection, transaction,
                "UPDATE reaction_retries SET settled = 1 WHERE consumer = @consumer AND event_pos = @position AND settled = 0", ct,
                ("@consumer", consumer), ("@position", ev.Position));
            await transaction.CommitAsync(ct);
            return letter;
        }, ct);
    }

    /// <inheritdoc/>
    public async Task RecordDeadLetterAttemptAsync(long id, string error, CancellationToken ct = default)
    {
        if (_readOnly) throw new ReadOnlyStoreException("record a dead-letter replay");
        await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = "UPDATE dead_letters SET attempts = attempts + 1, last_failed = $now, error = $error WHERE id = $id";
            command.Parameters.AddWithValue("$id", id);
            command.Parameters.AddWithValue("$error", error);
            command.Parameters.AddWithValue("$now", DateTime.UtcNow.ToString("yyyy-MM-ddTHH:mm:ss.fffZ"));
            if (await command.ExecuteNonQueryAsync(ct) == 0)
                throw new KeyNotFoundException($"dead letter {id} not found");
        }, ct);
    }

    // A store written before v0.57.0 and opened read-only has no holds table (a writable open adds it): its letters
    // hold nothing.
    private async Task<bool> HasHoldsTableAsync(CancellationToken ct)
    {
        await using var command = _connection.CreateCommand();
        command.CommandText = "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'dead_letter_holds'";
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) > 0;
    }

    /// <summary>Lists dead letters, pending only unless <paramref name="includeResolved"/>, each with what it holds.</summary>
    public async Task<IReadOnlyList<DeadLetter>> ListDeadLettersAsync(bool includeResolved = false, CancellationToken ct = default)
    {
        return await Locked(async () =>
        {
            var results = new List<DeadLetter>();
            await using (var command = _connection.CreateCommand())
            {
                command.CommandText = "SELECT id, consumer, event_pos, event, error, attempts, first_failed, last_failed, resolved FROM dead_letters"
                    + (includeResolved ? " ORDER BY id" : " WHERE resolved = 0 ORDER BY id");
                await using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    var ev = JsonSerializer.Deserialize<Event>(reader.GetString(3))!;
                    results.Add(new DeadLetter(
                        reader.GetInt64(0), reader.GetString(1), reader.GetInt64(2), ev,
                        reader.GetString(4), reader.GetInt64(5), reader.GetString(6), reader.GetString(7),
                        reader.GetInt64(8) != 0, []));
                }
            }
            if (results.Count == 0 || !await HasHoldsTableAsync(ct))
                return (IReadOnlyList<DeadLetter>)results;
            var holds = new Dictionary<long, List<StreamRef>>();
            await using (var command = _connection.CreateCommand())
            {
                command.CommandText = "SELECT dead_letter_id, aggregate, aggregate_id FROM dead_letter_holds ORDER BY dead_letter_id, aggregate, aggregate_id";
                await using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    if (!holds.TryGetValue(reader.GetInt64(0), out var list))
                        holds[reader.GetInt64(0)] = list = [];
                    list.Add(new StreamRef(reader.GetString(1), reader.GetString(2)));
                }
            }
            return results.Select(dl => holds.TryGetValue(dl.Id, out var held) ? dl with { Holds = held } : dl).ToList();
        }, ct);
    }

    // ---- IExtCallOutbox ----

    /// <summary>The one timestamp format the outbox uses, so text order is time order.</summary>
    private static string OutboxTime(DateTimeOffset value) =>
        value.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss.fffffff'Z'", CultureInfo.InvariantCulture);

    public async Task EnqueueAsync(string consumer, Event ev, DateTimeOffset now, CancellationToken ct = default)
    {
        if (_readOnly) throw new ReadOnlyStoreException("enqueue an external call");
        await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = """
                INSERT INTO extcall_outbox (consumer, event_id, event_pos, event, next_attempt_at)
                VALUES ($consumer, $eventId, $eventPos, $event, $now)
                ON CONFLICT (consumer, event_id) DO NOTHING
                """;
            command.Parameters.AddWithValue("$consumer", consumer);
            command.Parameters.AddWithValue("$eventId", ev.Id);
            command.Parameters.AddWithValue("$eventPos", ev.Position);
            command.Parameters.AddWithValue("$event", JsonSerializer.Serialize(ev));
            command.Parameters.AddWithValue("$now", OutboxTime(now));
            await command.ExecuteNonQueryAsync(ct);
        }, ct);
    }

    public async Task<IReadOnlyList<ExtCallOutboxEntry>> DueAsync(string consumer, DateTimeOffset now, int limit, CancellationToken ct = default)
    {
        return await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = """
                SELECT id, consumer, event, attempts, next_attempt_at, follow_ups, dispatched FROM extcall_outbox
                WHERE consumer = $consumer AND next_attempt_at <= $now ORDER BY event_pos, id LIMIT $limit
                """;
            command.Parameters.AddWithValue("$consumer", consumer);
            command.Parameters.AddWithValue("$now", OutboxTime(now));
            command.Parameters.AddWithValue("$limit", limit);
            var entries = new List<ExtCallOutboxEntry>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
                entries.Add(new ExtCallOutboxEntry(
                    reader.GetInt64(0), reader.GetString(1), JsonSerializer.Deserialize<Event>(reader.GetString(2))!,
                    reader.GetInt32(3), DateTimeOffset.Parse(reader.GetString(4), CultureInfo.InvariantCulture),
                    reader.IsDBNull(5) ? null : reader.GetString(5), reader.GetInt32(6)));
            return (IReadOnlyList<ExtCallOutboxEntry>)entries;
        }, ct);
    }

    public async Task<DateTimeOffset?> NextDueAsync(string consumer, CancellationToken ct = default)
    {
        return await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = "SELECT MIN(next_attempt_at) FROM extcall_outbox WHERE consumer = $consumer";
            command.Parameters.AddWithValue("$consumer", consumer);
            return await command.ExecuteScalarAsync(ct) is string text
                ? DateTimeOffset.Parse(text, CultureInfo.InvariantCulture)
                : (DateTimeOffset?)null;
        }, ct);
    }

    public async Task UpdateAsync(long id, int attempts, DateTimeOffset nextAttemptAt, string? followUps, int dispatched, CancellationToken ct = default)
    {
        if (_readOnly) throw new ReadOnlyStoreException("update an external call");
        await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = """
                UPDATE extcall_outbox SET attempts = $attempts, next_attempt_at = $next, follow_ups = $followUps, dispatched = $dispatched
                WHERE id = $id
                """;
            command.Parameters.AddWithValue("$id", id);
            command.Parameters.AddWithValue("$attempts", attempts);
            command.Parameters.AddWithValue("$next", OutboxTime(nextAttemptAt));
            command.Parameters.AddWithValue("$followUps", (object?)followUps ?? DBNull.Value);
            command.Parameters.AddWithValue("$dispatched", dispatched);
            await command.ExecuteNonQueryAsync(ct);
        }, ct);
    }

    public async Task RemoveAsync(long id, CancellationToken ct = default)
    {
        if (_readOnly) throw new ReadOnlyStoreException("remove an external call");
        await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = "DELETE FROM extcall_outbox WHERE id = $id";
            command.Parameters.AddWithValue("$id", id);
            await command.ExecuteNonQueryAsync(ct);
        }, ct);
    }

    public async Task<IReadOnlyDictionary<string, long>> StartsAsync(string consumer, CancellationToken ct = default)
    {
        return await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = "SELECT event_type, position FROM extcall_starts WHERE consumer = $consumer";
            command.Parameters.AddWithValue("$consumer", consumer);
            var starts = new Dictionary<string, long>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
                starts[reader.GetString(0)] = reader.GetInt64(1);
            return (IReadOnlyDictionary<string, long>)starts;
        }, ct);
    }

    public async Task RecordStartsAsync(string consumer, IReadOnlyDictionary<string, long> starts, CancellationToken ct = default)
    {
        if (_readOnly) throw new ReadOnlyStoreException("record where an external caller's rules start");
        await Locked(async () =>
        {
            foreach (var (eventType, position) in starts)
            {
                await using var command = _connection.CreateCommand();
                command.CommandText = """
                    INSERT INTO extcall_starts (consumer, event_type, position) VALUES ($consumer, $eventType, $position)
                    ON CONFLICT (consumer, event_type) DO NOTHING
                    """;
                command.Parameters.AddWithValue("$consumer", consumer);
                command.Parameters.AddWithValue("$eventType", eventType);
                command.Parameters.AddWithValue("$position", position);
                await command.ExecuteNonQueryAsync(ct);
            }
        }, ct);
    }

    // ---- IOutbox (the general outbox) ----
    // Explicit: IExtCallOutbox has a DueAsync and a NextDueAsync of the same shape.

    async Task IOutbox.EnqueueAsync(string consumer, string key, string payload, DateTimeOffset due, CancellationToken ct)
    {
        if (_readOnly) throw new ReadOnlyStoreException("record outbox work");
        await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = """
                INSERT INTO outbox (consumer, key, payload, due) VALUES ($consumer, $key, $payload, $due)
                ON CONFLICT (consumer, key) DO NOTHING
                """;
            command.Parameters.AddWithValue("$consumer", consumer);
            command.Parameters.AddWithValue("$key", key);
            command.Parameters.AddWithValue("$payload", payload);
            command.Parameters.AddWithValue("$due", OutboxTime(due));
            await command.ExecuteNonQueryAsync(ct);
        }, ct);
    }

    async Task<IReadOnlyList<OutboxEntry>> IOutbox.DueAsync(string consumer, DateTimeOffset now, int limit, CancellationToken ct)
    {
        return await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = """
                SELECT consumer, key, payload, due, attempts FROM outbox
                WHERE consumer = $consumer AND due <= $now ORDER BY due, key LIMIT $limit
                """;
            command.Parameters.AddWithValue("$consumer", consumer);
            command.Parameters.AddWithValue("$now", OutboxTime(now));
            command.Parameters.AddWithValue("$limit", limit);
            var entries = new List<OutboxEntry>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
                entries.Add(new OutboxEntry(reader.GetString(0), reader.GetString(1), reader.GetString(2),
                    DateTimeOffset.Parse(reader.GetString(3), CultureInfo.InvariantCulture), reader.GetInt32(4)));
            return (IReadOnlyList<OutboxEntry>)entries;
        }, ct);
    }

    async Task<DateTimeOffset?> IOutbox.NextDueAsync(string consumer, CancellationToken ct)
    {
        return await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = "SELECT MIN(due) FROM outbox WHERE consumer = $consumer";
            command.Parameters.AddWithValue("$consumer", consumer);
            return await command.ExecuteScalarAsync(ct) is string text
                ? DateTimeOffset.Parse(text, CultureInfo.InvariantCulture)
                : (DateTimeOffset?)null;
        }, ct);
    }

    async Task IOutbox.RetryAsync(string consumer, string key, int attempts, DateTimeOffset due, CancellationToken ct)
    {
        if (_readOnly) throw new ReadOnlyStoreException("retry outbox work");
        await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = "UPDATE outbox SET attempts = $attempts, due = $due WHERE consumer = $consumer AND key = $key";
            command.Parameters.AddWithValue("$consumer", consumer);
            command.Parameters.AddWithValue("$key", key);
            command.Parameters.AddWithValue("$attempts", attempts);
            command.Parameters.AddWithValue("$due", OutboxTime(due));
            await command.ExecuteNonQueryAsync(ct);
        }, ct);
    }

    async Task IOutbox.RemoveAsync(string consumer, string key, CancellationToken ct)
    {
        if (_readOnly) throw new ReadOnlyStoreException("remove outbox work");
        await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = "DELETE FROM outbox WHERE consumer = $consumer AND key = $key";
            command.Parameters.AddWithValue("$consumer", consumer);
            command.Parameters.AddWithValue("$key", key);
            await command.ExecuteNonQueryAsync(ct);
        }, ct);
    }

    /// <summary>Marks a dead letter resolved (retry succeeded, or dismissed). Throws
    /// <see cref="KeyNotFoundException"/> if <paramref name="id"/> doesn't exist.</summary>
    public async Task ResolveDeadLetterAsync(long id, CancellationToken ct = default)
    {
        if (_readOnly) throw new ReadOnlyStoreException("resolve dead letter");
        await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = "UPDATE dead_letters SET resolved = 1 WHERE id = $id";
            command.Parameters.AddWithValue("$id", id);
            var affected = await command.ExecuteNonQueryAsync(ct);
            if (affected == 0)
                throw new KeyNotFoundException($"dead letter {id} not found");
        }, ct);
    }

    private static Event ReadEvent(SqliteDataReader reader) => new(
        Position: reader.GetInt64(0),
        Id: reader.GetString(1),
        Aggregate: reader.GetString(2),
        AggregateId: reader.GetString(3),
        Sequence: reader.GetInt64(4),
        Type: reader.GetString(5),
        Data: reader.GetString(6),
        Metadata: reader.GetString(7),
        Created: reader.GetString(8));

    /// <inheritdoc/>
    public async Task WriteHeartbeatAsync(string writerNodeId, string writerOpsUrl, DateTimeOffset writtenAt, CancellationToken ct = default)
    {
        if (_readOnly) throw new ReadOnlyStoreException("write heartbeat");
        // Under the append lock: the one connection must not run this inside an append's transaction.
        await _appendLock.WaitAsync(ct);
        try
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = """
                INSERT INTO writer_heartbeat (id, writer_node_id, writer_ops_url, written_at, sequence)
                VALUES (1, $node, $url, $at, 1)
                ON CONFLICT (id) DO UPDATE SET writer_node_id = excluded.writer_node_id,
                    writer_ops_url = excluded.writer_ops_url, written_at = excluded.written_at,
                    sequence = writer_heartbeat.sequence + 1
                """;
            command.Parameters.AddWithValue("$node", writerNodeId);
            command.Parameters.AddWithValue("$url", writerOpsUrl);
            command.Parameters.AddWithValue("$at", HeartbeatTimestamp.Format(writtenAt));
            await command.ExecuteNonQueryAsync(ct);
        }
        finally
        {
            _appendLock.Release();
        }
    }

    /// <inheritdoc/>
    public async Task<WriterHeartbeat?> ReadHeartbeatAsync(CancellationToken ct = default)
    {
        return await Locked(async () =>
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = "SELECT writer_node_id, writer_ops_url, written_at, sequence FROM writer_heartbeat WHERE id = 1";
            try
            {
                await using var reader = await command.ExecuteReaderAsync(ct);
                return await reader.ReadAsync(ct)
                    ? new WriterHeartbeat(reader.GetString(0), reader.GetString(1), reader.GetString(2), reader.GetInt64(3))
                    : null;
            }
            catch (SqliteException ex) when (ex.Message.Contains("no such table", StringComparison.Ordinal))
            {
                // A copy made before any writer created the table: no heartbeat to see.
                return null;
            }
        }, ct);
    }

    public ValueTask DisposeAsync() => _connection.DisposeAsync();
}
