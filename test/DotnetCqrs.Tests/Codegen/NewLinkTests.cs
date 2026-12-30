using DotnetCqrs.Codegen.Generation;
using DotnetCqrs.Codegen.Mapping;
using DotnetCqrs.Edges;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>A host that has already run is past the events recorded before a link was made: they are never sent, so
/// making the link says so.</summary>
public class NewLinkTests
{
    private static readonly EdgeOut Joined = new("MemberJoined", "club", "member-joined", 1, ["memberId", "name"]);
    private static readonly EdgeOut Left = new("MemberLeft", "club", "member-left", 1, ["memberId"]);

    private static SystemEdges Edges(params EdgeOut[] outs) => new("a", "club", [], outs, []);
    private static string File(params EdgeOut[] outs) => EdgesGenerator.Generate(Edges(outs)).Source;

    [Fact]
    public void Nothing_is_left_out_by_a_first_table_the_same_one_or_a_smaller_one()
    {
        Assert.Empty(EdgesGenerator.NewlyPublished("", Edges(Joined)));
        Assert.Empty(EdgesGenerator.NewlyPublished(File(Joined, Left), Edges(Joined, Left)));
        Assert.Empty(EdgesGenerator.NewlyPublished(File(Joined, Left), Edges(Joined)));
        Assert.Empty(EdgesGenerator.NewlyPublished(File(Joined), Edges(Joined with { Fields = ["memberId"] })));
    }

    [Fact]
    public void A_new_link_says_what_it_leaves_out()
    {
        const string left = "\"member-left\" is published from now on: a program that has already run does not send the ones it recorded before";
        Assert.Equal([left], EdgesGenerator.NewlyPublished(File(Joined), Edges(Joined, Left)));
        Assert.Equal([left], EdgesGenerator.NewlyPublished(File(), Edges(Left)));
        Assert.Equal(["\"member-joined\" carries town from now on: the ones already sent went without"],
            EdgesGenerator.NewlyPublished(File(Joined), Edges(Joined with { Fields = ["memberId", "name", "town"] })));
        Assert.Equal(["\"member-joined\" is sent as version 2 from now on: the ones already sent went as version 1"],
            EdgesGenerator.NewlyPublished(File(Joined), Edges(Joined with { Version = 2 })));
    }
}
