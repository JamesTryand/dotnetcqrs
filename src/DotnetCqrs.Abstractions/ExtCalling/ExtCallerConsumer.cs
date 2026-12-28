using System.Security.Cryptography;
using System.Text;
using DotnetCqrs.Consumers;
using DotnetCqrs.Deciders; // referenced only from doc-comment crefs now
using DotnetCqrs.EventStore;

namespace DotnetCqrs.ExtCalling;

/// <summary>Configures one <see cref="ExtCallerConsumer"/>.</summary>
public sealed class ExtCallerConfig
{
    /// <summary>Identifies this consumer instance: its durable checkpoint key is
    /// "extcall:&lt;Name&gt;" and its dead letters are recorded under the same string.</summary>
    public required string Name { get; init; }

    /// <summary>Matched by event type; at most one <see cref="Rule"/> may claim a given
    /// <see cref="Rule.EventType"/>.</summary>
    public required IReadOnlyList<Rule> Rules { get; init; }

    /// <summary>Makes the outbound HTTP call.</summary>
    public required HttpClient Http { get; init; }

    /// <summary>Applies the follow-up commands a <see cref="Rule"/> produces. Use
    /// <see cref="InProcessFollowUpDispatcher"/> to keep dispatching straight into a
    /// local <see cref="Deciders.DeciderRegistry"/> (this baseline's original mode), or
    /// <see cref="GatewayFollowUpDispatcher"/> to POST them to a configured command
    /// gateway — another dotnetcqrs instance or a pocketcqrs one.</summary>
    public required IFollowUpDispatcher Dispatcher { get; init; }

    /// <summary>Records permanent per-event failures. Point this at a store this
    /// component owns outright.</summary>
    public required IDeadLetterStore DeadLetters { get; init; }

    /// <summary>Where the consumer records the calls to make, for <see cref="ExtCallOutboxWorker"/>: the event
    /// stores implement it, beside their dead letters.</summary>
    public required IExtCallOutbox Outbox { get; init; }

    /// <summary>Bounds the attempts per event (a failed call, or a follow-up still conflicting after its immediate
    /// re-dispatches), <see cref="RetryPolicy.Backoff"/> apart. Defaults to exactly one attempt.</summary>
    public RetryPolicy Retry { get; init; } = new();

    /// <summary>The clock the worker schedules retries by.</summary>
    public TimeProvider Time { get; init; } = TimeProvider.System;

    /// <summary>Receives operational log lines; null is a valid no-op.</summary>
    public Action<string>? Logger { get; init; }
}

/// <summary>
/// A <see cref="IConsumer"/> that matches committed events against configured
/// <see cref="Rule"/>s, calls a third-party REST API, and dispatches the response as a
/// follow-up command through an <see cref="IFollowUpDispatcher"/> — never appends a raw
/// event, so the target decider keeps authority to accept or reject the result. Porting
/// pocketcqrs's <c>extcaller</c> package. The dispatcher is either
/// <see cref="InProcessFollowUpDispatcher"/> (this baseline's original mode, straight
/// into a local <see cref="DeciderRegistry"/>) or <see cref="GatewayFollowUpDispatcher"/>
/// (an HTTP POST to a remote command gateway,
/// matching pocketcqrs's own <c>extcaller.Gateway</c>).
///
/// <para><see cref="ApplyAsync"/> makes no call: it records the event in the
/// <see cref="ExtCallerConfig.Outbox"/> and wakes <see cref="Worker"/>, which calls out, retries and dispatches outside
/// the engine. So one slow or failing integration never holds up the rest of the log, and a retry survives a restart.
/// Run the worker beside the engine (<c>_ = consumer.Worker.RunAsync(ct)</c>). A permanently failing rule dead-letters,
/// as before.</para>
///
/// <para><b>Where a rule starts.</b> A rule calls out only for events after its start, recorded in the outbox the first
/// time the rule is seen: the end of the log for a caller that has never run (so a new caller never repeats old calls: an
/// old charge taken again), the caller's own position for one that has (so an upgrade still makes every call it owes, and a
/// rule added beside running ones starts where they are). <see cref="Rule.Backfill"/> takes the past on purpose. A start
/// never moves once recorded. <see cref="RegisterAsync"/> is the only way to make a caller, so none is without one.</para>
///
/// Each follow-up carries a commandId derived from this consumer, the source event and the
/// follow-up's index. Dispatched in-process (<see cref="InProcessFollowUpDispatcher"/>), a
/// redelivered follow-up is skipped by <see cref="DeciderRegistry.HandleWithMetaAsync"/>, which
/// finds that commandId already in the target stream (since 2026-11-17; before then it relied
/// on the target decider's own rejection, as reactors did). Dispatched to a remote gateway,
/// <see cref="GatewayFollowUpDispatcher"/> sends it as an <c>Idempotency-Key</c> header: a
/// pocketcqrs target honours it, while a dotnetcqrs gateway deliberately ignores it (the key
/// would be caller-settable), so there a redelivery still relies on the target decider.
/// </summary>
public sealed class ExtCallerConsumer : IConsumer
{
    private readonly ExtCallerConfig _config;
    private readonly Dictionary<string, Rule> _rules;
    private IReadOnlyDictionary<string, long> _starts = new Dictionary<string, long>();

    /// <summary>Makes a caller, records where each of its rules starts, and registers it on <paramref name="engine"/>,
    /// checkpointed in the engine's own store. Await it before the host takes commands: an event committed once this has
    /// returned is called for, one already in the log is not (see "Where a rule starts" above). On the writer only, as it
    /// writes to the outbox, and with no other instance of this caller still running: that one would pass over the events of
    /// a rule it does not have. Whether the caller has run is read from the engine's own store.</summary>
    /// <exception cref="InvalidOperationException">The log cannot say where it ends, or a rule says
    /// <see cref="Rule.Backfill"/> that already has a later start, or is new to a caller that has already run.</exception>
    public static async Task<ExtCallerConsumer> RegisterAsync(ConsumerEngine engine, ExtCallerConfig config, CancellationToken ct = default)
    {
        var consumer = new ExtCallerConsumer(config);
        consumer._starts = await consumer.RecordStartsAsync(engine, ct);
        engine.Register(consumer);
        return consumer;
    }

    private ExtCallerConsumer(ExtCallerConfig config)
    {
        _config = config;

        _rules = new Dictionary<string, Rule>();
        foreach (var rule in config.Rules)
        {
            if (string.IsNullOrEmpty(rule.EventType))
                throw new ArgumentException("extcaller: a Rule has an empty EventType");
            if (!_rules.TryAdd(rule.EventType, rule))
                throw new ArgumentException($"extcaller: more than one Rule claims event type '{rule.EventType}'");
        }
        Worker = new ExtCallOutboxWorker(config, Name, _rules, DeriveCommandId);
    }

    public string Name => $"extcall:{_config.Name}";

    /// <summary>Makes this consumer's calls: run it beside the engine.</summary>
    public ExtCallOutboxWorker Worker { get; }

    public async Task ApplyAsync(Event ev, CancellationToken ct)
    {
        if (!_rules.ContainsKey(ev.Type)) return;
        if (ev.Position <= _starts[ev.Type]) return; // before the rule's start: history, not a call to make
        await _config.Outbox.EnqueueAsync(Name, ev, _config.Time.GetUtcNow(), ct);
        Worker.Nudge();
    }

    private async Task<IReadOnlyDictionary<string, long>> RecordStartsAsync(ConsumerEngine engine, CancellationToken ct)
    {
        var known = await _config.Outbox.StartsAsync(Name, ct);
        foreach (var rule in _rules.Values)
            if (rule.Backfill && known.TryGetValue(rule.EventType, out var start) && start > 0)
                throw new InvalidOperationException(
                    $"extcaller {_config.Name}: the rule for '{rule.EventType}' says Backfill, but it already starts after position {start}, and a start never moves: give the rule a caller (Name) of its own");
        var unseen = _rules.Values.Where(rule => !known.ContainsKey(rule.EventType)).ToList();
        if (unseen.Count == 0) return known;

        var position = await engine.CheckpointAsync(Name, ct);
        var starts = new Dictionary<string, long>();
        foreach (var rule in unseen)
        {
            if (rule.Backfill && position > 0)
                throw new InvalidOperationException(
                    $"extcaller {_config.Name}: the rule for '{rule.EventType}' says Backfill, but this caller has already run: give the rule a caller (Name) of its own");
            starts[rule.EventType] = rule.Backfill ? 0
                : position > 0 ? position
                : await engine.HeadPositionAsync(ct) ?? throw new InvalidOperationException(
                    $"extcaller {_config.Name}: the engine's source cannot say where the log ends (HeadPositionAsync), so where the rule for '{rule.EventType}' starts is not known");
        }
        await _config.Outbox.RecordStartsAsync(Name, starts, ct);
        known = await _config.Outbox.StartsAsync(Name, ct); // what stands, if another got there first
        foreach (var rule in unseen)
            _config.Logger?.Invoke($"rule starts: consumer={Name} event={rule.EventType} after={known[rule.EventType]}");
        return known;
    }

    // Deterministic by construction: the same cause redelivered derives the same id.
    // Hashed rather than concatenated so a consumer name containing the separator
    // cannot collide with a different one -- mirrors pocketcqrs's reactionCommandID.
    private string DeriveCommandId(string causeId, int index)
    {
        using var sha256 = SHA256.Create();
        var input = string.Join('\0', "extcall", Name, causeId, index.ToString());
        var hash = sha256.ComputeHash(Encoding.UTF8.GetBytes(input));
        return "extcall-" + Convert.ToHexStringLower(hash)[..32];
    }
}
