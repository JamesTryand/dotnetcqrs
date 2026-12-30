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
            TypedRejections: decider.TypedRejections,
            Continues: decider.Continues,
            CarriesTo: decider.CarriesTo,
            StateVersion: decider.StateVersion,
            Encode: state => StateJson.Encode((TState)state, PayloadSerializerOptions),
            Decode: json => json.Deserialize<TState>(PayloadSerializerOptions)!);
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

        // the registry's own words: nobody else says what a stream continues
        resolvedMeta.Remove(Continuation.ContinuesField);
        resolvedMeta.Remove(Continuation.CarriedToField);

        var replay = await Replay.LoadAsync(store, aggregate, aggregateId, decider.StateVersion, ct);

        // A command carrying a commandId whose events are already in this stream was applied
        // before: a redelivery (a reactor's or an external caller's follow-up replayed after a
        // crash). Return nothing rather than deciding it again. The check reads the stream the
        // decision is made from, so a duplicate racing the first is caught by the append's
        // expected sequence instead, and its retry lands here.
        if (MetaString(resolvedMeta, "commandId") is { Length: > 0 } commandId && AlreadyApplied(replay.Own, commandId))
            return [];

        if (replay.ClosedInto.Length > 0)
            throw Refusal(new CommandRejectedException(
                $"{AggregateWords(aggregate)} \"{aggregateId}\" is closed: \"{replay.ClosedInto}\" continues it"));
        var opens = decider.Continues.TryGetValue(cmd.Name, out var continuesField);
        if (opens)
            replay = await OpeningAsync(decider, aggregate, aggregateId, Continuation.StringField(cmd.Payload, continuesField!), replay, ct);

        var state = Fold(decider, replay);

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
            .Select(ne => ne with { Data = Materialize(ne), Payload = null, Cleared = null, Metadata = MergeMeta(ne.Metadata, resolvedMeta) })
            .ToList();

        if (opens)
        {
            await CheckOpenedAsync(aggregate, replay, ct);
            withMeta[0] = Mark(withMeta[0], Continuation.ContinuesField, replay.Continues);
        }
        var carry = await CarryAsync(decider, aggregate, aggregateId, replay, withMeta, ct);

        try
        {
            return replay.Previous.Count == 0 && carry is null
                ? await store.AppendAsync(aggregate, aggregateId, replay.Last, withMeta, ct)
                : await store.AppendDecidedAsync(
                    new DecidedAppend(aggregate, aggregateId, replay.Last, withMeta, replay.Previous, carry), ct);
        }
        catch (Exception ex) when (ex is not ConcurrencyException and not ReadOnlyStoreException
                                   && InfrastructureFailure.IsInfrastructure(ex))
        {
            // The append itself failed: it may have committed before the failure was seen, so the outcome is not
            // known (a concurrency conflict or a read-only store refused it before writing, and stay as they are).
            throw new AppendOutcomeUnknownException(ex);
        }
    }

    /// <summary>Records an event a scenario says has happened, as the command that recorded it would have, without deciding
    /// anything: one that closes its stream leaves its state on the stream it names. <paramref name="continues"/> is the
    /// stream the event's own continues, for one that opens it. For tests and <c>verify</c>, never for a running
    /// system.</summary>
    public async Task RecordGivenAsync(
        string aggregate, string aggregateId, NewEvent ev, string? continues = null, CancellationToken ct = default)
    {
        if (!_deciders.TryGetValue(aggregate, out var decider))
            throw new UnknownAggregateException(aggregate);
        var replay = await Replay.LoadAsync(store, aggregate, aggregateId, decider.StateVersion, ct);
        List<NewEvent> events = [string.IsNullOrEmpty(continues) ? ev : Mark(ev, Continuation.ContinuesField, continues)];
        var carry = await CarryAsync(decider, aggregate, aggregateId, replay, events, ct);
        await store.AppendDecidedAsync(new DecidedAppend(aggregate, aggregateId, replay.Last, events, [], carry), ct);
    }

    private static object Fold(ErasedDecider decider, Replay replay)
    {
        var state = replay.Start is { } start ? decider.Decode(start.State) : decider.Initial();
        foreach (var ev in replay.Events)
            state = decider.Evolve(state, ev);
        return state;
    }

    /// <summary>The replay a command continuing another stream is decided on: the previous stream's, so its rules see what
    /// they would have seen there.</summary>
    private async Task<Replay> OpeningAsync(
        ErasedDecider decider, string aggregate, string id, string previous, Replay own, CancellationToken ct)
    {
        if (own.Last != 0)
            throw Refusal(new AlreadyExistsException($"{AggregateWords(aggregate)} already exists"));
        if (previous.Length == 0 || previous == id)
            throw Refusal(new CommandRejectedException($"a new {AggregateWords(aggregate)} must name the one it continues"));
        return (await Replay.LoadAsync(store, aggregate, previous, decider.StateVersion, ct)).Then(aggregate, previous);
    }

    /// <summary>Refuses, once the domain's own rules have passed, to continue a stream that has no events or is continued
    /// already.</summary>
    private async Task CheckOpenedAsync(string aggregate, Replay replay, CancellationToken ct)
    {
        if (replay.Previous[0].Sequence == 0)
            throw Refusal(new DoesNotExistException($"{AggregateWords(aggregate)} does not exist"));
        if (await store.ContinuedByAsync(aggregate, replay.Continues, ct) is { } other)
            throw Refusal(new CommandRejectedException(
                $"{AggregateWords(aggregate)} \"{replay.Continues}\" is already continued by \"{other}\""));
    }

    /// <summary>The state a closing command leaves for the stream that continues this one, null when
    /// <paramref name="events"/> close nothing. Folded again from the replay, never taken from the state Decide was given:
    /// that one may hold personal data revealed for the decision.</summary>
    private async Task<Carry?> CarryAsync(
        ErasedDecider decider, string aggregate, string id, Replay replay, List<NewEvent> events, CancellationToken ct)
    {
        var closing = events.FindIndex(e => decider.CarriesTo.ContainsKey(e.Type));
        if (closing < 0) return null;
        if (closing != events.Count - 1)
            throw new InvalidOperationException(
                $"{events[closing].Type} closes {aggregate}/{id}, so it must be the command's last event");
        var words = AggregateWords(aggregate);
        var to = Continuation.StringField(events[closing].Data, decider.CarriesTo[events[closing].Type]);
        if (to.Length == 0)
            throw Refusal(new CommandRejectedException($"a closed {words} must name the one that continues it"));
        if (replay.Continues.Length > 0 && !replay.Forwarded)
            throw Refusal(new CommandRejectedException(
                $"{words} \"{id}\" cannot be closed before the one it continues, \"{replay.Continues}\""));
        var next = await store.LoadStreamAsync(aggregate, to, ct);
        if (next.Count == 0 || Continuation.IsCarriedState(next[0])
            || Continuation.StringField(next[0].Metadata, Continuation.ContinuesField) != id)
            throw Refusal(new CommandRejectedException($"{words} \"{to}\" does not continue \"{id}\""));
        if (decider.StateVersion.Length == 0)
            throw new InvalidOperationException($"{aggregate} has no StateVersion, so its state cannot be brought forward");

        var state = Fold(decider, replay);
        var sequence = replay.Last;
        foreach (var ev in events)
            state = decider.Evolve(state, new Event(0, "", aggregate, id, ++sequence, ev.Type, ev.Data, ev.Metadata, ""));
        events[closing] = Mark(events[closing], Continuation.CarriedToField, to);
        return new Carry(to, new CarriedState(decider.Encode(state), decider.StateVersion, id, sequence));
    }

    private static NewEvent Mark(NewEvent ev, string key, string value) =>
        ev with { Metadata = MergeMeta(ev.Metadata, new Dictionary<string, object> { [key] = value }) };

    private static CommandRejectedException Refusal(CommandRejectedException ex)
    {
        Rejections.AddOrUpdate(ex, Rejections);
        return ex;
    }

    /// <summary>An aggregate's name as the refusals write it: lower-case words, <c>customerContact</c> as "customer
    /// contact", with a run of capitals such as "SKU" kept. The same words the generated deciders use.</summary>
    public static string AggregateWords(string name)
    {
        var words = new List<string>();
        var start = 0;
        for (var i = 1; i < name.Length; i++)
        {
            var nextLower = i + 1 < name.Length && char.IsLower(name[i + 1]);
            if (!char.IsUpper(name[i]) || (char.IsUpper(name[i - 1]) && !nextLower)) continue;
            words.Add(name[start..i]);
            start = i;
        }
        words.Add(name[start..]);
        return string.Join(" ", words.Select(w => w.Length > 1 && w.ToUpperInvariant() == w ? w : w.ToLowerInvariant()));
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
        ne.Payload is null ? ne.Data
        : ne.Cleared is not null ? EventData.Write(ne.Payload, ne.Cleared, PayloadSerializerOptions)
        : JsonSerializer.Serialize(ne.Payload, ne.Payload.GetType(), PayloadSerializerOptions);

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
        bool TypedRejections,
        IReadOnlyDictionary<string, string> Continues,
        IReadOnlyDictionary<string, string> CarriesTo,
        string StateVersion,
        Func<object, JsonElement> Encode,
        Func<JsonElement, object> Decode);
}
