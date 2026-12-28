using System.Text;

namespace DotnetCqrs.Codegen.Generation;

/// <summary>Generates one <see cref="DotnetCqrs.Reactors.IReactor"/> per reactor —
/// ports pocketcqrs's <c>reactorGo</c>; dotnetcqrs's <c>IReactor</c> is structurally
/// close enough to pocketcqrs's own that this stays a near-direct translation.</summary>
internal static class ReactorGenerator
{
    public static GeneratedFile Generate(Domain.Domain domain, Domain.Reactor reactor)
    {
        if (reactor.ForEach is { Rows: { } rows } forEach)
            return GenerateForEach(domain, reactor, forEach, rows);
        var typeName = GenerationSupport.ExportName(reactor.Name) + "Reactor";

        var b = new StringBuilder();
        b.AppendLine("using DotnetCqrs.Deciders;");
        b.AppendLine("using DotnetCqrs.EventStore;");
        b.AppendLine("using DotnetCqrs.Reactors;");
        b.AppendLine();
        b.AppendLine($"namespace Generated.{GenerationSupport.ExportName(domain.Aggregate)};");
        b.AppendLine();
        b.AppendLine($"/// <summary>Reacts to \"{domain.Aggregate}\"'s events by dispatching {reactor.Aggregate}/{reactor.Command}");
        b.AppendLine("/// -- one reaction per triggering event, its payload the causing event's own data");
        b.AppendLine($"/// untouched. The target is the {reactor.Aggregate} stream the event's {reactor.IdField} names (the model's");
        b.AppendLine("/// targetIdField). Delivery is at-least-once; a redelivery reaches the same stream, and the registry skips a");
        b.AppendLine("/// reaction already applied.</summary>");
        b.AppendLine($"public sealed class {typeName} : IReactor");
        b.AppendLine("{");
        b.AppendLine($"    public string Name => \"{reactor.Name}\";");
        b.AppendLine();
        b.AppendLine("    public IReadOnlyList<Reaction> React(Event ev)");
        b.AppendLine("    {");
        b.AppendLine($"        if (ev.Type is not ({string.Join(" or ", reactor.On.Select(n => $"\"{n}\""))})) return [];");
        b.AppendLine();
        var id = $"ReactorTarget.Id(ev, \"{reactor.IdField}\")";
        b.AppendLine($"        return [new Reaction(\"{reactor.Aggregate}\", {id}, new Command(\"{reactor.Command}\", ev.Data))];");
        b.AppendLine("    }");
        b.AppendLine("}");

        return new GeneratedFile($"{typeName}.cs", b.ToString());
    }

    /// <summary>Schema 6.5.0 <c>forEach</c>: the rows' rules as data, which
    /// <see cref="DotnetCqrs.Reactors.ForEachRows"/> makes the rows by.</summary>
    private static GeneratedFile GenerateForEach(Domain.Domain domain, Domain.Reactor reactor, Domain.ForEach forEach, Domain.ReadModel rows)
    {
        var typeName = GenerationSupport.ExportName(reactor.Name) + "Reactor";
        var used = forEach.Match.Select(m => m.Row).Concat(forEach.FromRow).Append(reactor.IdField).ToHashSet();
        var fields = rows.Fields.Where(f => f.Name != rows.Key && used.Contains(f.Name)).ToList();
        var sets = fields.Where(f => f.Derivation is Domain.ByEventDerivation)
            .SelectMany(f => ((Domain.ByEventDerivation)f.Derivation!).Values.Select(v => (Event: v.Key, Field: f.Name, v.Value)))
            .GroupBy(v => v.Event).ToList();
        static string Text(string value) => System.Text.Json.JsonSerializer.Serialize(value);
        static string List(IEnumerable<string> values) => $"[{string.Join(", ", values.Select(Text))}]";

        var b = new StringBuilder();
        b.AppendLine("using DotnetCqrs.EventStore;");
        b.AppendLine("using DotnetCqrs.Reactors;");
        b.AppendLine();
        b.AppendLine($"namespace Generated.{GenerationSupport.ExportName(domain.Aggregate)};");
        b.AppendLine();
        b.AppendLine($"/// <summary>Dispatches one {reactor.Aggregate}/{reactor.Command} for every matching row of {forEach.Collection} (the model's");
        b.AppendLine("/// forEach, schema 6.5.0). The rows are made from the events before the triggering one; the read model itself is");
        b.AppendLine("/// never read. Each command can be refused on its own and the others still go.</summary>");
        b.AppendLine($"public sealed class {typeName} : IRowReactor");
        b.AppendLine("{");
        b.AppendLine("    private static readonly ForEachRows Rows = new()");
        b.AppendLine("    {");
        b.AppendLine($"        Key = {Text(rows.Key)},");
        if (rows.RowKeyField is [var rowKeyField]) b.AppendLine($"        RowKeyField = {Text(rowKeyField)},");
        else if (rows.RowKeyField is { } several) b.AppendLine($"        RowKeyFields = {List(several)},");
        b.AppendLine($"        Events = {List(rows.SeedOn)},");
        if (rows.RemovedOn.Count > 0) b.AppendLine($"        Removes = {List(rows.RemovedOn)},");
        if (sets.Count > 0)
        {
            b.AppendLine("        Sets = new Dictionary<string, IReadOnlyDictionary<string, string>>");
            b.AppendLine("        {");
            foreach (var set in sets)
                b.AppendLine($"            [{Text(set.Key)}] = new Dictionary<string, string> {{ {string.Join(", ", set.Select(v =>
                    $"[{Text(v.Field)}] = {Text(System.Text.Json.JsonSerializer.Serialize(v.Value))}"))} }},");
            b.AppendLine("        },");
        }
        b.AppendLine($"        Fields = {List(fields.Where(f => f.Derivation is null).Select(f => f.Name))},");
        b.AppendLine($"        Match = [{string.Join(", ", forEach.Match.Select(m => $"({Text(m.Row)}, {Text(m.Event)})"))}],");
        b.AppendLine($"        Aggregate = {Text(reactor.Aggregate)},");
        b.AppendLine($"        IdField = {Text(reactor.IdField)},");
        b.AppendLine($"        Command = {Text(reactor.Command)},");
        b.AppendLine($"        FromRow = {List(forEach.FromRow)},");
        b.AppendLine($"        FromEvent = {List(forEach.FromEvent)},");
        b.AppendLine("    };");
        b.AppendLine();
        b.AppendLine($"    public string Name => {Text(reactor.Name)};");
        b.AppendLine();
        b.AppendLine("    public IReadOnlyCollection<string> RowEvents => Rows.Events;");
        b.AppendLine();
        b.AppendLine($"    public bool Triggers(Event ev) => ev.Type is {string.Join(" or ", reactor.On.Select(Text))};");
        b.AppendLine();
        b.AppendLine("    public IReadOnlyList<Reaction> ReactOver(Event ev, IReadOnlyList<Event> history) => Rows.Reactions(ev, history);");
        b.AppendLine("}");
        return new GeneratedFile($"{typeName}.cs", b.ToString());
    }
}
