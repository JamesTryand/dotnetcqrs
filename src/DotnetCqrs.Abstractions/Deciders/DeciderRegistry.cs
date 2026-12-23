using System.Runtime.CompilerServices;
using System.Text.Json;
using DotnetCqrs.EventStore;

namespace DotnetCqrs.Deciders;

/// <summary>Thrown when no decider is registered for an aggregate name.</summary>
public sealed class UnknownAggregateException(string aggregate)
    : Exception($"no decider registered for aggregate '{aggregate}'")
{
    public string Aggregate { get; } = aggregate;
}

/// <summary>Maps aggregate names to their deciders and executes commands against an
/// <see cref="IEventStore"/> (SQLite or Postgres — this type
/// no longer names a provider).</summary>
public sealed class DeciderRegistry(IEventStore store)
{
    private readonly Dictionary<string, ErasedDecider> _deciders = [];

    /// <summary>Used to serialise a <see cref="NewEvent.Payload"/> into
    /// <see cref="NewEvent.Data"/> at append time. Defaults to camelCase property names,
    /// matching what generated deciders have always written by hand.</summary>
    public JsonSerializerOptions PayloadSerializerOptions { get; set; } =
        new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    /// <summary>Whether a decider is registered for <paramref name="aggregate"/>.</summary>
    public bool IsRegistered(string aggregate) => _deciders.ContainsKey(aggregate);

    /// <summary>Adds a decider for an aggregate name.</summary>
    public void Register<TState>(string aggregate, Decider<TState> decider) =>
        Register(aggregate, decider, protector: null);

    /// <summary>Adds a decider together with its <see cref="IPiiProtector"/>. A separate
    /// overload rather than an optional parameter so the two-argument form stays
    /// binary- and reflection-compatible (the verify harness resolves it by arity).</summary>
    public void Register<TState>(string aggregate, Decider<TState> decider, IPiiProtector? protector)
    {
        _deciders[aggregate] = new ErasedDecider(
            Initial: () => decider.InitialState()!,
            Decide: (state, command) => decider.Decide((TState)state, command),
            Evolve: (state, ev) => decider.Evolve((TState)state, ev)!,
            Protector: protector,
            TypedRejections: decider.TypedRejections);
    }

    /// <summary>
    /// Loads the stream, folds it into state, decides the command and appends the
    /// resulting events with optimistic concurrency. Throws whatever <see cref="Decider{TState}.Decide"/>
    /// throws to reject the command, or <see cref="ConcurrencyException"/> if the
    /// stream changed between load and append. <see cref="IsRejection"/> tells a
    /// rejection apart from a failure around the decision.
    /// </summary>
    public Task<IReadOnlyList<Event>> HandleAsync(
        string aggregate, string aggregateId, Command command, CancellationToken ct = default)
        => HandleWithMetaAsync(aggregate, aggregateId, command, null, ct);

    /// <summary>
    /// <see cref="HandleAsync"/> with caller-supplied metadata (e.g. the authenticated
    /// actor, or a reactor/extcaller's causationId/correlationId) merged into every
    /// appended event's metadata — caller-supplied keys win over decider-supplied ones.
    /// Stamps "now" (UTC, ISO 8601) into meta if absent before deciding, and fills
    /// <see cref="Command.Actor"/>/<see cref="Command.Now"/>/<see cref="Command.Provenance"/>
    /// from the resolved meta before <c>Decide</c> sees it.
    /// </summary>
    public async Task<IReadOnlyList<Event>> HandleWithMetaAsync(
        string aggregate, string aggregateId, Command command, IReadOnlyDictionary<string, object>? meta, CancellationToken ct = default)
    {
        if (!_deciders.TryGetValue(aggregate, out var decider))
            throw new UnknownAggregateException(aggregate);

        var resolvedMeta = meta is null ? new Dictionary<string, object>() : new Dictionary<string, object>(meta);
        if (!resolvedMeta.ContainsKey("now"))
            resolvedMeta["now"] = DateTime.UtcNow.ToString("yyyy-MM-ddTHH:mm:ss.fffZ");

        var cmd = command with
        {
            Actor = MetaString(resolvedMeta, "actor") ?? command.Actor,
            Now = MetaString(resolvedMeta, "now") ?? command.Now,
            Provenance = MetaString(resolvedMeta, "provenance") ?? command.Provenance,
        };

        var stream = await store.LoadStreamAsync(aggregate, aggregateId, ct);

        // A command carrying a commandId whose events are already in this stream was applied
        // before: a redelivery (a reactor's or an external caller's follow-up replayed after a
        // crash). Return nothing rather than deciding it again. The check reads the stream the
        // decision is made from, so a duplicate racing the first is caught by the append's
        // expected sequence instead, and its retry lands here.
        if (MetaString(resolvedMeta, "commandId") is { Length: > 0 } commandId && AlreadyApplied(stream, commandId))
            return [];

        var state = decider.Initial();
        foreach (var ev in stream)
            state = decider.Evolve(state, ev);

        IReadOnlyList<NewEvent> newEvents;
        try
        {
            newEvents = Decide(decider, state, cmd);
        }
        catch (RevealRequiredException) when (decider.Protector is not null)
        {
            // The decision read protected state that is still ciphertext. Reveal it (one
            // batched round trip) and decide again -- Decide is pure, so re-running it is
            // free of side effects. A decision that never reads protected state never
            // lands here and pays nothing.
            state = await decider.Protector.RevealAsync(state, ct);
            newEvents = Decide(decider, state, cmd);
        }
        if (newEvents.Count == 0) return [];

        if (decider.Protector is not null)
            newEvents = await decider.Protector.ProtectAsync(aggregateId, newEvents, ct);

        var withMeta = newEvents
            .Select(ne => ne with { Data = Materialize(ne), Payload = null, Metadata = MergeMeta(ne.Metadata, resolvedMeta) })
            .ToList();

        try
        {
            return await store.AppendAsync(aggregate, aggregateId, stream.Count, withMeta, ct);
        }
        catch (Exception ex) when (ex is not ConcurrencyException and not ReadOnlyStoreException
                                   && InfrastructureFailure.IsInfrastructure(ex))
        {
            // The append itself failed: it may have committed before the failure was seen, so the outcome is not
            // known (a concurrency conflict or a read-only store refused it before writing, and stay as they are).
            throw new AppendOutcomeUnknownException(ex);
        }
    }

    /// <summary>Whether a command with <paramref name="commandId"/> has already produced events on the stream
    /// <paramref name="aggregate"/>/<paramref name="aggregateId"/>: what <see cref="HandleWithMetaAsync"/> checks before
    /// deciding. A reactor asks it before keeping a reaction behind another (the venture hub's QUESTIONS GM4 (b)), so a
    /// reaction already applied holds nothing back.</summary>
    public async Task<bool> AlreadyAppliedAsync(string aggregate, string aggregateId, string commandId, CancellationToken ct = default) =>
        AlreadyApplied(await store.LoadStreamAsync(aggregate, aggregateId, ct), commandId);

    /// <summary>The log's events of <paramref name="types"/> before a position
    /// (<see cref="IEventStore.EventsBeforeAsync"/>).</summary>
    public Task<IReadOnlyList<Event>> EventsBeforeAsync(IReadOnlyCollection<string> types, long before, CancellationToken ct = default) =>
        store.EventsBeforeAsync(types, before, ct);

    /// <summary>True when <paramref name="ex"/> was thrown by a decider's <c>Decide</c> during
    /// <see cref="HandleWithMetaAsync"/>: the command was refused on its merits. False for
    /// anything thrown around it -- loading the stream, revealing or protecting PII,
    /// serialising, appending -- which means the command was never decided. The shell uses
    /// this to keep "rejected" apart from infrastructure failures and bugs (gateway 400 vs
    /// 5xx; a reactor drops a rejection but retries anything else).
    ///
    /// <para>For a decider that declares <see cref="Decider{TState}.TypedRejections"/> (every generated one), a
    /// rejection is a <see cref="CommandRejectedException"/> thrown by its Decide, or a
    /// <see cref="System.Text.Json.JsonException"/> (the command's payload could not be read): a bug inside Decide
    /// (a null reference, a bad cast, a broken invariant) is a fault (hub K8, option b). For any other decider,
    /// rejection is defined by where the exception came from, not its type: it may reject by throwing whatever it
    /// likes, so a bug inside its Decide also counts as a rejection, until it moves across.
    /// <see cref="RevealRequiredException"/> is never one -- it is the registry's reveal
    /// signal, and escaping means no protector was registered to act on it.</para></summary>
    public static bool IsRejection(Exception ex) => Rejections.TryGetValue(ex, out _);

    // Keyed by the exception object itself and held weakly: nothing is added to the
    // exception, nothing leaks, and the mark is invisible to anyone not asking.
    private static readonly ConditionalWeakTable<Exception, object> Rejections = new();

    /// <summary>Calls Decide unchanged. The filter marks whatever escapes it and returns
    /// false, so the exception is never caught: it propagates as the same object with its
    /// original stack trace, and a decision that doesn't throw pays nothing.</summary>
    private static IReadOnlyList<NewEvent> Decide(ErasedDecider decider, object state, Command cmd)
    {
        try
        {
            return decider.Decide(state, cmd);
        }
        catch (Exception ex) when (MarkRejection(ex, decider.TypedRejections))
        {
            throw; // unreachable: MarkRejection always returns false
        }
    }

    private static bool MarkRejection(Exception ex, bool typed)
    {
        if (ex is RevealRequiredException)
            return false;
        if (!typed || ex is CommandRejectedException or System.Text.Json.JsonException)
            Rejections.AddOrUpdate(ex, Rejections);
        return false;
    }

    private string Materialize(NewEvent ne) =>
        ne.Payload is null ? ne.Data : JsonSerializer.Serialize(ne.Payload, ne.Payload.GetType(), PayloadSerializerOptions);

    /// <summary>True when an event in <paramref name="stream"/> was appended by the command
    /// <paramref name="commandId"/> (its metadata's <c>commandId</c>).</summary>
    public static bool AlreadyApplied(IReadOnlyList<Event> stream, string commandId)
    {
        foreach (var ev in stream)
        {
            if (string.IsNullOrEmpty(ev.Metadata) || !ev.Metadata.Contains(commandId, StringComparison.Ordinal))
                continue;
            using var doc = JsonDocument.Parse(ev.Metadata);
            if (doc.RootElement.ValueKind == JsonValueKind.Object
                && doc.RootElement.TryGetProperty("commandId", out var id)
                && id.ValueKind == JsonValueKind.String
                && id.GetString() == commandId)
                return true;
        }
        return false;
    }

    private static string? MetaString(IReadOnlyDictionary<string, object> meta, string key) =>
        meta.TryGetValue(key, out var value) ? value?.ToString() : null;

    /// <summary>Overlays <paramref name="extra"/> onto the event's existing metadata:
    /// existing keys are kept unless also present in <paramref name="extra"/>, in which
    /// case <paramref name="extra"/> wins.</summary>
    private static string MergeMeta(string existingMetadataJson, IReadOnlyDictionary<string, object> extra)
    {
        var merged = new Dictionary<string, object?>();
        if (!string.IsNullOrEmpty(existingMetadataJson) && existingMetadataJson != "{}")
        {
            var existing = JsonSerializer.Deserialize<Dictionary<string, JsonElement>>(existingMetadataJson);
            if (existing is not null)
                foreach (var (key, value) in existing)
                    merged[key] = value;
        }
        foreach (var (key, value) in extra)
            merged[key] = value;
        return JsonSerializer.Serialize(merged);
    }

    private sealed record ErasedDecider(
        Func<object> Initial,
        Func<object, Command, IReadOnlyList<NewEvent>> Decide,
        Func<object, Event, object> Evolve,
        IPiiProtector? Protector,
        bool TypedRejections);
}
