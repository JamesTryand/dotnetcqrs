using System.Collections;
using System.Text.Json;

namespace DotnetCqrs.Host;

/// <summary>
/// What a request from outside must carry, for each command, as its document says: every field it neither calls
/// optional nor shows accepted without, and, in its id field, the id it is sent to.
/// <see cref="CqrsGatewayEndpoints.MapCqrsGateway"/>'s
/// <c>requests</c> refuses any other (400) before it is decided, so no event is recorded with a hole in it, or naming
/// somebody else's stream. <c>generate --host</c> writes the table (<c>Generated.CommandRequests</c>) and hands it over.
///
/// <para>It is for requests from outside only. What the host sends itself (a reaction, a link, a call out's answer) has
/// nobody to hand a refusal back to, and refusing one would lose what already happened, so it is decided as it
/// comes. A <c>GatewayFollowUpDispatcher</c> in another program is a caller like any other here: what it sends is
/// checked, and one refused is kept there as a dead letter.</para>
/// </summary>
public sealed class CommandRequests : IEnumerable<KeyValuePair<(string Aggregate, string Command), (string? Id, IReadOnlyList<string> Needs)>>
{
    private readonly Dictionary<(string Aggregate, string Command), (string? Id, IReadOnlyList<string> Needs)> _commands = [];

    /// <summary>Says what a request for <paramref name="command"/> must carry: <paramref name="id"/> is the field
    /// holding the id it is sent to (null for none), <paramref name="needs"/> the fields it cannot be without.</summary>
    public void Add(string aggregate, string command, string? id, IReadOnlyList<string> needs) =>
        _commands[(aggregate, command)] = (id, needs);

    /// <summary>What is wrong with a payload sent to <paramref name="aggregateId"/>, or null for nothing, a command
    /// not in the table included. A field is missing when it is not there under its own name, or is null; empty words
    /// are a value, for the command's own rules to refuse in their own words.</summary>
    public string? Refusal(string aggregate, string command, string aggregateId, JsonElement payload)
    {
        if (!Asks(aggregate, command, out var asks)) return null;
        try
        {
            return Refusal(asks, aggregateId, payload);
        }
        catch (InvalidOperationException)
        {
            // half of a surrogate pair, say: JSON lets it be written, and no text can hold it
            return "the command body holds a character that cannot be read";
        }
    }

    // By its own name first: two may differ by their capitals only. Then whatever the case, as a command's permission is.
    private bool Asks(string aggregate, string command, out (string? Id, IReadOnlyList<string> Needs) asks)
    {
        if (_commands.TryGetValue((aggregate, command), out asks)) return true;
        foreach (var (key, value) in _commands)
        {
            if (!Same(key.Aggregate, aggregate) || !Same(key.Command, command)) continue;
            asks = value;
            return true;
        }
        return false;
    }

    private static bool Same(string a, string b) => string.Equals(a, b, StringComparison.OrdinalIgnoreCase);

    private static string? Refusal((string? Id, IReadOnlyList<string> Needs) asks, string aggregateId, JsonElement payload)
    {
        // a name written twice is read as its last
        var says = payload.EnumerateObject().GroupBy(p => p.Name).Select(g => (Name: g.Key, g.Last().Value)).ToList();
        var missing = asks.Needs.Where(f => !says.Any(p => p.Name == f) || says.Any(p => Same(p.Name, f) && p.Value.ValueKind == JsonValueKind.Null))
            .Select(f => $"\"{f}\"").ToList();
        if (missing.Count > 0) return "the command is missing " + string.Join(", ", missing);
        if (asks.Id is null) return null;
        // Whatever its capitals: a decider that reads fields loosely would decide on a second spelling.
        var wrong = says.Where(p => Same(p.Name, asks.Id) && p.Value.ValueKind != JsonValueKind.Null)
            // an id that is a number is written bare
            .Where(p => (p.Value.ValueKind == JsonValueKind.String ? p.Value.GetString() : p.Value.GetRawText()) != aggregateId)
            .Select(p => p.Name).Order(StringComparer.Ordinal).FirstOrDefault();
        return wrong is null ? null : $"the command's \"{wrong}\" is not the id it was sent to";
    }

    /// <inheritdoc/>
    public IEnumerator<KeyValuePair<(string Aggregate, string Command), (string? Id, IReadOnlyList<string> Needs)>> GetEnumerator() =>
        _commands.GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}
