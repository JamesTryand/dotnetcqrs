using System.Text.Json;
using System.Text.Json.Nodes;

namespace DotnetCqrs.EventStore;

/// <summary>What an event leaves out, and what it clears (eventmodelschema 6.9.0). A field an event leaves out stays as it was;
/// a field it names as null is cleared. So a generated decider leaves out what nobody gave, and writes null only where the
/// command itself says null.</summary>
public static class EventData
{
    /// <summary>The event fields a command clears: those it names as null. <paramref name="set"/> are the fields an outcome
    /// fills itself, each with the command field it copies, or null when it copies none and so can clear nothing.</summary>
    public static IReadOnlyCollection<string> Cleared(string command, params (string Field, string? From)[] set)
    {
        if (string.IsNullOrWhiteSpace(command)) return [];
        using var document = JsonDocument.Parse(command);
        if (document.RootElement.ValueKind != JsonValueKind.Object) return [];
        var nulls = document.RootElement.EnumerateObject().Where(p => p.Value.ValueKind == JsonValueKind.Null).Select(p => p.Name).ToHashSet();
        if (nulls.Count == 0) return nulls;
        var copied = set.Where(s => s.From is not null && nulls.Contains(s.From)).Select(s => s.Field).ToList();
        nulls.ExceptWith(set.Select(s => s.Field));
        nulls.UnionWith(copied);
        return nulls;
    }

    /// <summary><paramref name="payload"/> as an event's JSON: an unset field is left out, unless it was cleared.</summary>
    public static string Write(object payload, IReadOnlyCollection<string> cleared, JsonSerializerOptions options)
    {
        if (JsonSerializer.SerializeToNode(payload, payload.GetType(), options) is not JsonObject data)
            return JsonSerializer.Serialize(payload, payload.GetType(), options);
        foreach (var name in data.Where(p => p.Value is null && !cleared.Contains(p.Key)).Select(p => p.Key).ToList())
            data.Remove(name);
        return data.ToJsonString(options);
    }

    /// <summary>What a field the event gives no value becomes: unset when the event names it as null, and as it was when the
    /// event leaves it out.</summary>
    public static T Kept<T>(string data, string field, T current)
    {
        if (current is null) return current;
        using var document = JsonDocument.Parse(data);
        return document.RootElement.ValueKind == JsonValueKind.Object && document.RootElement.TryGetProperty(field, out _) ? default! : current;
    }
}
