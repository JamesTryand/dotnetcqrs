using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace DotnetCqrs.Deciders;

/// <summary>A decider's state as JSON, for a state brought forward. Refused when reading it back would not give the same
/// state: a member JSON leaves out would be lost without a word.</summary>
internal static class StateJson
{
    public static JsonElement Encode<TState>(TState state, JsonSerializerOptions options)
    {
        options.MakeReadOnly(populateMissingResolver: true); // as the first use would: before it there is no type information
        if (Unsaved(typeof(TState), options, []) is { } member)
            throw new InvalidOperationException($"{member} is not kept by its JSON");
        var json = JsonSerializer.Serialize(state, options);
        if (JsonSerializer.Serialize(JsonSerializer.Deserialize<TState>(json, options), options) != json)
            throw new InvalidOperationException($"{typeof(TState).Name} reads back differently from its JSON");
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.Clone();
    }

    /// <summary>A member of <paramref name="type"/> its JSON would not bring back, null when there is none. A type with a
    /// converter of its own answers for itself.</summary>
    private static string? Unsaved(Type type, JsonSerializerOptions options, HashSet<Type> seen)
    {
        if (!seen.Add(type)) return null;
        if (type == typeof(object)) return "a value typed object";
        var info = options.GetTypeInfo(type);
        if (info.ElementType is { } element && Unsaved(element, options, seen) is { } inElement) return inElement;
        if (info.KeyType is { } key && Unsaved(key, options, seen) is { } inKey) return inKey;
        if (info.Kind != JsonTypeInfoKind.Object) return null;

        var kept = new HashSet<string>(StringComparer.Ordinal);
        foreach (var property in info.Properties)
        {
            if (property.Get is null || (property.Set is null && property.AssociatedParameter is null)) continue;
            if (property.AttributeProvider is MemberInfo member) kept.Add(member.Name);
            if (Unsaved(property.PropertyType, options, seen) is { } inProperty) return inProperty;
        }
        for (var t = type; t is not null && t != typeof(object); t = t.BaseType)
        {
            foreach (var field in t.GetFields(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly))
            {
                // an auto-property's own field is named <Name>k__BackingField
                var name = field.IsDefined(typeof(CompilerGeneratedAttribute)) && field.Name.StartsWith('<')
                    ? field.Name[1..field.Name.IndexOf('>')] : field.Name;
                if (!kept.Contains(name)) return $"{type.Name}.{name}";
            }
        }
        return null;
    }
}
