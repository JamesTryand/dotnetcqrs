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

    private static readonly EdgeIn Prints = new("j", "club", "member-joined", 1, "card", "PrintCard", "memberId",
        new Dictionary<string, string> { ["memberId"] = "memberId" }, Derived: new Dictionary<string, string> { ["order"] = "sequence" });
    private static readonly EdgeIn Stops = new("l", "club", "member-left", 1, "card", "StopCard", "",
        new Dictionary<string, string> { ["memberId"] = "memberId" }, TargetFields: ["memberId", "clubId"]);

    private static SystemEdges Heard(params EdgeIn[] ins) => new("a", "cards", ins, [], []);
    private static string HeardFile(params EdgeIn[] ins) => EdgesGenerator.Generate(Heard(ins)).Source;

    /// <summary>A host that listens to a system already has passed by every message no link named. One it did not listen to is
    /// read from the beginning, and a newer version is held until it is named.</summary>
    [Fact]
    public void Nothing_is_passed_by_for_a_first_table_the_same_one_a_newer_version_or_a_system_not_heard()
    {
        Assert.Empty(EdgesGenerator.NewlyHeard("", Heard(Prints)));
        Assert.Empty(EdgesGenerator.NewlyHeard(HeardFile(Prints, Stops), Heard(Prints, Stops)));
        Assert.Empty(EdgesGenerator.NewlyHeard(HeardFile(Prints, Stops), Heard(Stops)));
        Assert.Empty(EdgesGenerator.NewlyHeard(HeardFile(Prints), Heard(Prints with { Id = "renamed" })));
        Assert.Empty(EdgesGenerator.NewlyHeard(HeardFile(Prints), Heard(Prints with { FromVersion = 2 })));
        Assert.Empty(EdgesGenerator.NewlyHeard(HeardFile(Prints), Heard(Prints, Prints with { FromSystem = "gym" })));
        Assert.Empty(EdgesGenerator.NewlyHeard(HeardFile(), Heard(Stops)));
    }

    [Fact]
    public void A_new_listener_says_what_it_passed_by()
    {
        const string again = "\"member-left\" from club is heard from now on: a program that has already run passed by the ones sent before";
        Assert.Equal([again], EdgesGenerator.NewlyHeard(HeardFile(Prints), Heard(Prints, Stops)));
        Assert.Equal([again], EdgesGenerator.NewlyHeard(HeardFile(Prints).ReplaceLineEndings("\n"), Heard(Prints, Stops)));
        Assert.Equal(["\"member-joined\" from club sends WriteLetter from now on: the ones heard before did not"],
            EdgesGenerator.NewlyHeard(HeardFile(Prints), Heard(Prints, Prints with { Command = "WriteLetter" })));
        Assert.Equal(["PrintCard takes name from \"member-joined\" from now on: the ones heard before went without"],
            EdgesGenerator.NewlyHeard(HeardFile(Prints), Heard(Prints with { Fields = new Dictionary<string, string> { ["memberId"] = "memberId", ["name"] = "fullName" } })));
    }
}
