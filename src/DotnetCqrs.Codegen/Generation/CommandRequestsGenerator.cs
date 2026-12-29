using System.Text;

namespace DotnetCqrs.Codegen.Generation;

/// <summary>
/// Emits <c>CommandRequests.cs</c>: what a request for each command of the whole document must carry
/// (<c>DotnetCqrs.Host.CommandRequests</c>), which the generated <c>Program.cs</c> hands to <c>MapCqrsGateway</c>.
/// One file for the document, as <see cref="CommandAuthorizationGenerator"/>'s is, because the gateway has one route.
/// </summary>
public static class CommandRequestsGenerator
{
    public static GeneratedFile Generate(IReadOnlyList<Domain.Domain> domains)
    {
        var b = new StringBuilder();
        b.AppendLine("namespace Generated;");
        b.AppendLine();
        b.AppendLine("/// <summary>What a request for each command must carry, as the document says: the field holding the id it is");
        b.AppendLine("/// sent to, and every field neither marked optional nor shown accepted without. The gateway refuses any other (400).</summary>");
        b.AppendLine("public static class CommandRequests");
        b.AppendLine("{");
        b.AppendLine("    public static readonly DotnetCqrs.Host.CommandRequests All = new()");
        b.AppendLine("    {");
        foreach (var domain in domains)
            foreach (var command in domain.Commands.Where(c => c.IdField is not null || c.Needs.Count > 0))
                b.AppendLine($"        {{ \"{domain.Aggregate}\", \"{command.Name}\", {(command.IdField is null ? "null" : $"\"{command.IdField}\"")}, " +
                    $"[{string.Join(", ", command.Needs.Select(n => $"\"{n}\""))}] }},");
        b.AppendLine("    };");
        b.AppendLine("}");
        return new GeneratedFile("CommandRequests.cs", b.ToString());
    }
}
