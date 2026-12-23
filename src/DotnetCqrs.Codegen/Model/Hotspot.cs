using System.Text.Json.Serialization;

namespace DotnetCqrs.Codegen.Model;

/// <summary>A note pinned to part of the model: something unsettled, or a decision once resolved. Since schema 6.5.0
/// it may say which kinds of finding it answers (<see cref="Settles"/>) and when it was <see cref="Decided"/>.</summary>
public sealed record Hotspot(string Note, HotspotTarget Target, bool? Resolved, IReadOnlyList<string>? Settles = null, string? Decided = null);

/// <summary>The schema's <c>hotspotTarget</c> is a <c>oneOf</c>,
/// discriminated by <c>kind</c> — same discriminated-union approach as
/// <see cref="Slice"/>/<see cref="Scenario"/> (see <see cref="SliceConverter"/>'s doc
/// comment for why not the native <c>[JsonPolymorphic]</c> attribute).</summary>
[JsonConverter(typeof(HotspotTargetConverter))]
public abstract record HotspotTarget;

public sealed record ElementHotspotTarget(string ElementType, string ElementId) : HotspotTarget;

public sealed record SliceHotspotTarget(string SliceId) : HotspotTarget;

public sealed record OrderingHotspotTarget(IReadOnlyList<string> SliceIds) : HotspotTarget;

// schema 6.5.0
public sealed record FieldHotspotTarget(string ElementType, string ElementId, string Field) : HotspotTarget;

public sealed record ScenarioHotspotTarget(string SliceId, string ScenarioId) : HotspotTarget;

public sealed record RefusalHotspotTarget(string CommandId, string Message) : HotspotTarget;

public sealed record ExpectsHotspotTarget(string System, string Event) : HotspotTarget;

public sealed class HotspotTargetConverter() : DiscriminatedUnionConverter<HotspotTarget>("kind", new Dictionary<string, Type>
{
    ["element"] = typeof(ElementHotspotTarget),
    ["slice"] = typeof(SliceHotspotTarget),
    ["ordering"] = typeof(OrderingHotspotTarget),
    ["field"] = typeof(FieldHotspotTarget),
    ["scenario"] = typeof(ScenarioHotspotTarget),
    ["refusal"] = typeof(RefusalHotspotTarget),
    ["expects"] = typeof(ExpectsHotspotTarget),
});
