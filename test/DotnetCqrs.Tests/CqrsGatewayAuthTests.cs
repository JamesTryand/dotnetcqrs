using System.IdentityModel.Tokens.Jwt;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Claims;
using System.Text;
using System.Text.Json;
using DotnetCqrs.Deciders;
using DotnetCqrs.EventStore;
using DotnetCqrs.Host;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.IdentityModel.Tokens;

namespace DotnetCqrs.Tests;

/// <summary>
/// Proves the auth plugin seam end to end: JWT bearer authentication (the mechanism
/// Entra ID and any other OAuth2/OIDC provider use) wired via ASP.NET Core's own
/// AddJwtBearer, gating the gateway with the standard .RequireAuthorization(), and the
/// validated caller's "oid" claim (Entra's convention for a signed-in user) landing in
/// the appended event's metadata as actor. Uses a locally-signed test token rather than
/// a real Entra tenant: the wiring under test is provider-agnostic, and Entra-specific
/// concerns (issuer/JWKS validation against a real tenant) are Microsoft.Identity.Web's
/// own well-tested job, not this library's.
/// </summary>
public class CqrsGatewayAuthTests : IAsyncDisposable
{
    private const string TestIssuer = "https://test-issuer.example";
    private const string TestAudience = "test-audience";
    private static readonly SymmetricSecurityKey SigningKey = new(Encoding.UTF8.GetBytes("dotnetcqrs-test-signing-key-32-bytes-min"));

    private static Decider<bool> TaskDecider() => new()
    {
        InitialState = () => false,
        Decide = (_, cmd) => [new NewEvent("TaskCreated", cmd.Payload)],
        Evolve = (_, ev) => ev.Type == "TaskCreated",
    };

    private readonly SqliteEventStore _store;
    private readonly WebApplication _app;
    private readonly HttpClient _client;

    public CqrsGatewayAuthTests()
    {
        _store = SqliteEventStore.OpenAsync(":memory:").GetAwaiter().GetResult();
        var registry = new DeciderRegistry(_store);
        registry.Register("task", TaskDecider());

        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddSingleton(registry);
        builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme)
            .AddJwtBearer(options =>
            {
                // Without this, ASP.NET Core's legacy inbound claim mapping rewrites
                // well-known short claim names (including "oid") to long WS-Fed-style
                // URIs before HttpContext.User ever sees them -- e.g. "oid" becomes
                // "http://schemas.microsoft.com/identity/claims/objectidentifier".
                // DefaultResolveActor checks the literal claim names Entra actually
                // puts in the token, so any real host wiring Entra needs this too.
                options.MapInboundClaims = false;
                options.TokenValidationParameters = new TokenValidationParameters
                {
                    ValidIssuer = TestIssuer,
                    ValidAudience = TestAudience,
                    IssuerSigningKey = SigningKey,
                    ValidateLifetime = true,
                };
            });
        builder.Services.AddAuthorization();

        _app = builder.Build();
        _app.UseAuthentication();
        _app.UseAuthorization();
        _app.MapCqrsGateway().RequireAuthorization();
        _app.StartAsync().GetAwaiter().GetResult();

        _client = _app.GetTestServer().CreateClient();
    }

    public async ValueTask DisposeAsync()
    {
        _client.Dispose();
        await _app.DisposeAsync();
        await _store.DisposeAsync();
    }

    private static string MintToken(string oidClaimValue) => MintToken(new Claim("oid", oidClaimValue));

    private static string MintToken(params Claim[] claims)
    {
        var token = new JwtSecurityTokenHandler().CreateJwtSecurityToken(
            issuer: TestIssuer,
            audience: TestAudience,
            subject: new ClaimsIdentity(claims),
            expires: DateTime.UtcNow.AddMinutes(5),
            signingCredentials: new SigningCredentials(SigningKey, SecurityAlgorithms.HmacSha256));
        return new JwtSecurityTokenHandler().WriteToken(token);
    }

    [Fact]
    public async Task Without_a_token_a_guarded_route_returns_401()
    {
        var response = await _client.PostAsync("/api/cqrs/task/t1/CreateTask", content: null);
        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
    }

    [Fact]
    public async Task An_expired_token_is_rejected_with_401()
    {
        var expired = new JwtSecurityTokenHandler().CreateJwtSecurityToken(
            issuer: TestIssuer, audience: TestAudience,
            subject: new ClaimsIdentity([new Claim("oid", "user-1")]),
            notBefore: DateTime.UtcNow.AddMinutes(-10),
            expires: DateTime.UtcNow.AddMinutes(-5),
            signingCredentials: new SigningCredentials(SigningKey, SecurityAlgorithms.HmacSha256));
        _client.DefaultRequestHeaders.Authorization =
            new AuthenticationHeaderValue("Bearer", new JwtSecurityTokenHandler().WriteToken(expired));

        var response = await _client.PostAsync("/api/cqrs/task/t1/CreateTask", content: null);
        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
    }

    /// <summary>
    /// Most sign-in servers put the application in a person's token too ("azp"), beside who the person is ("sub").
    /// The actor is what an aggregate compares its owner with (requiredOwnership.stateField), so taking the
    /// application would make everyone who uses one app one and the same owner.
    /// </summary>
    [Fact]
    public async Task Two_people_of_one_application_are_two_actors()
    {
        foreach (var person in new[] { "ann", "bob" })
        {
            _client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer",
                MintToken(new Claim("sub", person), new Claim("azp", "the-app"), new Claim("appid", "the-app")));
            var response = await _client.PostAsync($"/api/cqrs/task/{person}/CreateTask", content: null);
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            var stream = await _store.LoadStreamAsync("task", person);
            Assert.Equal(person, JsonSerializer.Deserialize<Dictionary<string, JsonElement>>(stream.Single().Metadata)!["actor"].GetString());
        }
    }

    [Theory]
    [InlineData("ann", ClaimTypes.NameIdentifier, "ann", "azp", "the-app")] // as inbound claim mapping leaves "sub"
    [InlineData("ann", "sub", "ann", "azp", "the-app")]
    [InlineData("ann-object", "oid", "ann-object", "sub", "ann-pairwise")]  // Entra ID: the same person in every application
    [InlineData("the-app", "azp", "the-app", "name", "The app")]            // an application on its own account
    [InlineData("the-app", "appid", "the-app", "name", "The app")]
    public void The_person_comes_before_the_application(string actor, string claim, string value, string other, string otherValue)
    {
        // in either order: a token's claims come as the server wrote them
        Claim[] claims = [new(claim, value), new(other, otherValue)];
        foreach (var order in new[] { claims, claims.Reverse().ToArray() })
            Assert.Equal(actor, CqrsGatewayEndpoints.DefaultResolveActor(new ClaimsPrincipal(new ClaimsIdentity(order, "test"))));
        Assert.Equal("", CqrsGatewayEndpoints.DefaultResolveActor(new ClaimsPrincipal(new ClaimsIdentity(claims))));
    }

    /// <summary>
    /// What a person is compared with when they own something. Only what names the caller counts: with nothing that
    /// does, they own nothing, rather than sharing the application's name with everyone else who uses it.
    /// </summary>
    [Theory]
    [InlineData(null, "ann", "sub", "ann", "azp", "the-app")]
    [InlineData(null, "ann", ClaimTypes.NameIdentifier, "ann", "azp", "the-app")]
    [InlineData(null, "ann-object", "oid", "ann-object", "sub", "ann-pairwise")]
    [InlineData(null, "ann-object", ClaimTypes.NameIdentifier, "ann-pairwise", "oid", "ann-object")]
    [InlineData(null, "", "azp", "the-app", "name", "Ann")]
    [InlineData(null, "", "sub", " ", "azp", "the-app")]
    [InlineData("sub", "ann-pairwise", "oid", "ann-object", "sub", "ann-pairwise")]
    [InlineData("oid", "", "sub", "ann", "azp", "the-app")] // the deployment named a claim this token has not
    [InlineData("sub", "ann", ClaimTypes.NameIdentifier, "ann", "azp", "the-app")] // as inbound claim mapping leaves it
    public void A_callers_own_id_is_never_the_applications(string? named, string id, string claim, string value, string other, string otherValue)
        => Assert.Equal(id, CqrsGatewayEndpoints.SubjectId(
            new ClaimsPrincipal(new ClaimsIdentity([new(claim, value), new(other, otherValue)], "test")), named));

    [Fact]
    public void A_service_account_is_its_name_whatever_claim_names_people()
    {
        var account = new ClaimsPrincipal(new ClaimsIdentity([new(ClaimTypes.NameIdentifier, "intake")], ServiceTokenDefaults.Scheme));
        foreach (var named in new[] { null, "sub", "oid", "staffId" })
            Assert.Equal("intake", CqrsGatewayEndpoints.SubjectId(account, named));
        Assert.Equal("", CqrsGatewayEndpoints.SubjectId(new ClaimsPrincipal(new ClaimsIdentity([new(ClaimTypes.NameIdentifier, "intake")]))));
    }

    [Fact]
    public void A_blank_subject_is_nobody()
        => Assert.Equal("the-app", CqrsGatewayEndpoints.DefaultResolveActor(
            new ClaimsPrincipal(new ClaimsIdentity([new("sub", ""), new("azp", "the-app")], "test"))));

    [Theory]
    [InlineData("reactor:billing")]
    [InlineData("extcall:mail")]
    [InlineData("System:retention-policy")]
    public async Task A_token_cannot_call_itself_by_one_of_the_systems_own_names(string name)
    {
        _client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", MintToken(new Claim("sub", name)));
        var response = await _client.PostAsync("/api/cqrs/task/s1/CreateTask", content: null);
        Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
        Assert.Empty(await _store.LoadStreamAsync("task", "s1"));
    }

    [Fact]
    public async Task A_valid_tokens_oid_claim_becomes_the_appended_events_actor()
    {
        _client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", MintToken("user-123"));

        var response = await _client.PostAsync("/api/cqrs/task/t1/CreateTask", content: null);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);

        var stream = await _store.LoadStreamAsync("task", "t1");
        var meta = JsonSerializer.Deserialize<Dictionary<string, JsonElement>>(stream.Single().Metadata)!;
        Assert.Equal("user-123", meta["actor"].GetString());
    }
}
