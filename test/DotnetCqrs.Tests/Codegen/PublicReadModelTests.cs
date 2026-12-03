using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Generation;
using DotnetCqrs.Codegen.Mapping;

namespace DotnetCqrs.Tests.Codegen;

/// <summary>Schema 6.3.0's <c>readModel.public</c>: anyone, signed in or not, reads every row. The mapper carries it
/// through; the generated query and live routes say <c>AllowAnonymous()</c> (and only for a public read model, so a
/// host's <c>RequireAuthorization()</c> still closes every other); a public read model with an access rule or personal
/// data is refused rather than opened.</summary>
public class PublicReadModelTests
{
    private const string Document = """
        {
          "eventModelingSchemaVersion": "6.3.0",
          "id": "public-read-example",
          "name": "Public Read Example",
          "swimlanes": [{ "id": "ratings", "name": "Ratings", "kind": "team" }],
          "events": {
            "rating-left": { "name": "Rating Left", "swimlaneId": "ratings", "aggregate": "Rating",
              "fields": [
                { "name": "ratingId", "type": "string", "idAttribute": true },
                { "name": "stars", "type": "integer" }
                /*EXTRA_EVENT_FIELD*/
              ] }
          },
          "commands": {
            "leave-rating": { "name": "Leave Rating", "aggregate": "Rating",
              "fields": [{ "name": "ratingId", "type": "string" }, { "name": "stars", "type": "integer" }] }
          },
          "readModels": {
            "results": { "name": "Results", "builtFromEventIds": ["rating-left"],
              "fields": [{ "name": "ratingId", "type": "string", "idAttribute": true }, { "name": "stars", "type": "integer" } /*EXTRA_RM_FIELD*/],
              "public": true /*EXTRA_ACCESS*/ },
            "moderation": { "name": "Moderation", "builtFromEventIds": ["rating-left"],
              "fields": [{ "name": "ratingId", "type": "string", "idAttribute": true }, { "name": "stars", "type": "integer" }],
              "requiredRole": "operator" }
          },
          "screens": { "s": { "name": "S" } },
          "slices": [
            { "id": "leave-rating-slice", "name": "Leave Rating", "pattern": "stateChange", "swimlaneId": "ratings",
              "status": "created", "screenId": "s", "commandId": "leave-rating", "eventIds": ["rating-left"], "scenarios": [] }
          ]
        }
        """;

    private static string Doc(string extraAccess = "", string extraEventField = "", string extraRmField = "") =>
        Document.Replace("/*EXTRA_ACCESS*/", extraAccess).Replace("/*EXTRA_EVENT_FIELD*/", extraEventField)
            .Replace("/*EXTRA_RM_FIELD*/", extraRmField);

    [Fact]
    public void The_mapper_carries_public_and_only_the_public_read_models_routes_allow_anonymous()
    {
        var mapped = DocumentMapper.Map(DocumentLoader.Parse(Doc()));
        var domain = mapped.Domains.Single();
        var results = domain.ReadModels.Single(rm => rm.Collection == "results");
        var moderation = domain.ReadModels.Single(rm => rm.Collection == "moderation");
        Assert.True(results.Public);
        Assert.False(moderation.Public);

        var resultsCode = ReadModelQueryGenerator.Generate(domain, results).Source;
        var moderationCode = ReadModelQueryGenerator.Generate(domain, moderation).Source;
        Assert.Equal(2, resultsCode.Split(".AllowAnonymous()").Length - 1); // the query route and the live route
        Assert.DoesNotContain(".AllowAnonymous()", moderationCode);
    }

    [Fact]
    [Trait("Category", "Compiles")]
    public void The_public_routes_compile()
    {
        var mapped = DocumentMapper.Map(DocumentLoader.Parse(Doc()));
        var files = new List<GeneratedFile>();
        foreach (var domain in mapped.Domains)
        {
            files.AddRange(CSharpGenerator.Generate(domain));
            files.AddRange(domain.ReadModels.Select(rm => ReadModelQueryGenerator.Generate(domain, rm)));
        }
        var (ok, output) = InMemoryProgram.Compile(files);
        Assert.True(ok, output);
    }

    [Fact]
    public void Public_with_an_access_rule_is_refused_by_the_schema_itself()
    {
        var ex = Assert.Throws<DocumentValidationException>(() => DocumentLoader.Parse(Doc(", \"requiredRole\": \"operator\"")));
        Assert.Contains("/readModels/results", ex.Message);
    }

    [Fact]
    public void Public_with_personal_data_is_refused_by_the_mapper()
    {
        const string email = ", { \"name\": \"email\", \"type\": \"string\", \"pii\": true, \"piiSubject\": \"ratingId\" }";
        var doc = DocumentLoader.Parse(Doc("", email, email));
        var ex = Assert.Throws<DocumentMappingException>(() => DocumentMapper.Map(doc));
        Assert.Contains(ex.Report.Errors, e => e.Contains("results") && e.Contains("public") && e.Contains("personal data"));
    }
}
