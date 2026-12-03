using System.Text;

namespace DotnetCqrs.Codegen.Generation;

/// <summary>
/// Generates one read-side HTTP query route per read model — the first generated
/// counterpart to <see cref="ProjectionGenerator"/>'s write side. Closes a gap:
/// <c>DotnetCqrs.Host</c>'s
/// <c>CqrsGatewayEndpoints</c> maps command dispatch only, and <c>readModel.scopes</c>
/// had zero production consumers before this — only the scenario-verify harness's own
/// SIMULATION of what a real query would do (<c>Verification/HarnessProgram.txt</c>'s
/// <c>SelectRowsAsync</c>). This generator is that real query, mirroring
/// <c>SelectRowsAsync</c>'s own SQL-building (a plain column equality per other
/// query key, a semi-join per declared <see cref="Domain.ReadModelScope"/>, a
/// <c>col &gt;= @from AND col &lt;= @to</c> range per declared
/// <see cref="Domain.ReadModelFilter"/>) rather than inventing a second shape, and
/// sharing the one genuinely drift-prone part outright: both this generator's emitted
/// code and the harness call <see cref="DateRangeResolver.ResolveBounds"/> for the
/// actual dateRange preset math, so "last7Days" can't quietly mean two different things.
///
/// <para><b>Query-string convention:</b> a plain field or a declared scope's param is an
/// ordinary string value (<c>?memberId=m1</c>) — exactly how a scoped/unscoped
/// <c>queryParams</c> entry already works in a stateView scenario's own JSON. A declared
/// filter's param takes a JSON-encoded object value using the SAME <c>{ kind, from?,
/// to? }</c> shape a scenario's own <c>queryParams</c> already uses (schema 2.4.0's
/// documented runtime convention) — e.g. <c>?dateRange=%7B%22kind%22%3A%22last7Days%22%7D</c>.
/// One canonical representation for both the real route and the verify harness's
/// simulation of it, rather than inventing a second, HTTP-only shape.</para>
///
/// <para><b>POST (since 0.48.0):</b> the same route answers a POST at the same path, its terms
/// a JSON object body whose keys and values are exactly the query string's
/// (<c>{"emailExact":"alice@example.com"}</c>; see <c>DotnetCqrs.Host.QueryTerms</c> for the
/// body's rules). Both methods run the one <c>QueryAsync</c>, so the access rules, the answer
/// and the refusals are the same. It exists so a search by a personal field never has to be in
/// a URL. A route with such a search (<see cref="GenerationSupport.PersonalSearchParams"/>)
/// takes <c>refusePersonalTermsInUrl</c>, default off, which answers 400 to a GET carrying one,
/// telling the caller to POST; it is to be turned on once callers have moved. The live route
/// stays GET only and is not affected by it.</para>
///
/// <para>Returns the raw route builder so the caller can chain
/// <c>.RequireAuthorization()</c> — same posture <c>MapCqrsGateway</c> already takes;
/// auth is out of scope here (deferred, per this project's own README, to whichever
/// stage wires a route into a real host).</para>
///
/// <para><b>Role gating (schema 2.7.0 <c>readModel.requiredRole</c>):</b> a declared
/// <see cref="Domain.ReadModel.RequiredRole"/> is checked directly inside this route's
/// own handler, not through a shared runtime policy table the way
/// <c>CommandAuthorizationGenerator</c>'s <c>CommandAuthorization.Policies</c> is —
/// that shape exists specifically because ONE shared gateway route dispatches every
/// command, so it needs a runtime <c>(aggregate, command)</c> lookup
/// (<c>CommandAuthorizationGenerator</c>'s own doc comment). Every read model already
/// gets its OWN generated route here, so its required role is a plain literal baked in
/// at generation time — no lookup needed, same posture this generator already takes for
/// a read model's own <see cref="Domain.ReadModelScope"/>/<see cref="Domain.ReadModelFilter"/>
/// SQL. Takes an optional <c>resolveOwnRole</c> delegate, same "pluggable hook, default
/// null means no check" precedent as <c>MapCqrsGateway</c>'s own <c>authorize</c>
/// parameter — wiring a real one (and <c>.RequireAuthorization()</c> for authentication
/// itself) is the operator's job, not this generator's; see
/// <c>HostProjectGenerator</c>'s generated <c>Program.cs</c> for where that wiring goes.
/// A plain <c>scopes</c> param still takes its value from the request.</para>
///
/// <para><b>Row access (schema 3.2.0 <c>selfAccess</c>, 3.8.0 <c>grantsAccess</c> and
/// <c>selfAccess.param</c>):</b> a read model declaring any of these gets a route that applies
/// <see cref="ReadAccess"/>. A caller holding <c>requiredRole</c> sees every row. Anyone else
/// sees only their own rows and the rows a granting scope admits for them. A bound param
/// (<c>selfAccess.param</c>, a granting scope's param) always names the caller, whatever the
/// request sends. Such a route takes a second hook, <c>resolveSubjectId</c>, and fails closed:
/// it refuses rather than serve every row when the host has wired no role resolver, or needs a
/// subject id and has wired no <c>resolveSubjectId</c>. A read model declaring none of these
/// gets exactly the route it got before. Before 3.8.0 this per-caller narrowing had to be
/// hand-written, and it applied only when the request carried the param, which is how a caller
/// who left the param out could read every row.</para>
///
/// <para><b>Plain params are whitelisted.</b> Any other query key names a column, and that
/// name goes into the SQL text, so it must be one of the table's own columns (the key plus
/// each field); anything else gets a 400. Before this, an arbitrary key was interpolated
/// into the SQL as-is, which was injectable. With pii columns revealed by name, a
/// <c>UNION ... AS email</c> would also have had another table's ciphertext decrypted.</para>
///
/// <para><b>PII:</b> a read model with <c>field.pii</c> columns gets a route
/// that takes <c>IKmsClient</c> (required) and <c>PiiRevealCache</c> (optional) from DI.
/// After the SQL runs, every pii cell on the page is revealed through
/// <c>PiiColumnRevealer</c>: one buffer, one flush, so at most one <c>decrypt-batch</c> per
/// subject. An erased subject's cell comes back as <c>{"$redacted":true}</c>. A plain
/// query param naming a pii column is a 400: the column holds non-deterministic
/// ciphertext, so equality could never match. Searching PII is the job of
/// <c>match</c> filters, not plain params. A pii <c>exact</c>/<c>prefix</c> filter
/// also takes <c>HashedIndexKey</c> from DI, hashes the normalized term through the
/// facade at the index's active key version, and answers 503 if the facade can't.</para>
/// </summary>
public static class ReadModelQueryGenerator
{
    public static GeneratedFile Generate(Domain.Domain domain, Domain.ReadModel readModel)
    {
        var typeName = GenerationSupport.ExportName(readModel.Collection);
        // A pii column holds the {"$pii":...} envelope at rest. The route reveals it
        // just before responding and refuses to filter on it, since ciphertext is
        // non-deterministic and can never match a query value.
        var piiColumns = readModel.Fields.Where(f => f.Pii).Select(f => ToSnakeCase(f.Name)).ToList();
        var hasPii = piiColumns.Count > 0;
        // Every column the projection creates (see ProjectionGenerator): the key plus each
        // field. A plain query param must name one of these; it is interpolated into the
        // SQL as a column name, so anything else would be an injection point.
        var columns = new[] { readModel.Key }.Concat(readModel.Fields.Select(f => f.Name))
            .Select(ToSnakeCase).Distinct().ToList();
        // A numeric or bool column's plain param is converted before binding (QueryParamParser):
        // Postgres can't compare such a column with a text parameter.
        var columnKinds = readModel.Fields
            .Select(f => (Column: ToSnakeCase(f.Name), Kind: GenerationSupport.QueryParamKind(f)))
            .Where(c => c.Kind is not null && c.Column != ToSnakeCase(readModel.Key))
            .DistinctBy(c => c.Column).ToList();

        var b = new StringBuilder();
        b.AppendLine("using System.Security.Claims;");
        b.AppendLine("using System.Text.Json;");
        b.AppendLine("using DotnetCqrs.Codegen.Generation;");
        b.AppendLine("using DotnetCqrs.Consumers;");
        if (hasPii) b.AppendLine("using DotnetCqrs.Crypto;");
        b.AppendLine("using DotnetCqrs.Host;");
        b.AppendLine("using DotnetCqrs.ReadModels;");
        b.AppendLine("using Microsoft.AspNetCore.Builder;");
        b.AppendLine("using Microsoft.AspNetCore.Http;");
        if (hasPii) b.AppendLine("using Microsoft.AspNetCore.Mvc;");
        b.AppendLine("using Microsoft.AspNetCore.Routing;");
        b.AppendLine();
        b.AppendLine($"namespace Generated.{GenerationSupport.ExportName(domain.Aggregate)};");
        b.AppendLine();
        b.AppendLine($"/// <summary>Read-side query route for the \"{readModel.Collection}\" table -- see");
        b.AppendLine("/// ReadModelQueryGenerator's own doc comment for the query-string convention and role gating.</summary>");
        b.AppendLine($"public static class {typeName}QueryRoute");
        b.AppendLine("{");
        b.AppendLine("    /// <summary>This table's own columns: the only names a plain query param may use.</summary>");
        b.AppendLine($"    private static readonly string[] Columns = {GenerationSupport.QuotedArray(columns)};");
        b.AppendLine();
        // Live views: the result changes when this table changes, and when a scope's via-table does (for a
        // granting scope, a change there changes what the caller may see at all).
        var liveTables = new[] { readModel.Collection }.Concat(readModel.Scopes.Select(s => s.ViaCollection))
            .Distinct().ToList();
        b.AppendLine("    /// <summary>The tables this view's result depends on: its own, and each scope's via-table (for live views).</summary>");
        b.AppendLine($"    private static readonly string[] LiveTables = {GenerationSupport.QuotedArray(liveTables)};");
        b.AppendLine();
        if (columnKinds.Count > 0)
        {
            b.AppendLine("    /// <summary>Non-text columns: a plain param naming one is parsed to this kind (QueryParamParser).</summary>");
            b.AppendLine("    private static readonly Dictionary<string, string> ColumnKinds = new()");
            b.AppendLine("    {");
            foreach (var (column, kind) in columnKinds)
                b.AppendLine($"        [\"{column}\"] = \"{kind}\",");
            b.AppendLine("    };");
            b.AppendLine();
        }
        var hasAccessRules = readModel.HasAccessRules;
        var grants = readModel.Scopes.Where(s => s.GrantsAccess).ToList();
        if (hasAccessRules)
        {
            // Schema 3.8.0: who may read which rows, applied by the shared ReadAccess helper (the
            // verify harness applies the same one, so a scenario checks what this route does).
            var requiredRoleLiteral = readModel.RequiredRole is { Count: > 0 } roles ? GenerationSupport.QuotedArray(roles) : "null";
            var subjectLiteral = readModel.SelfAccess is { } sa ? $"\"{ToSnakeCase(sa.SubjectField)}\"" : "null";
            var selfParamLiteral = readModel.SelfAccess?.Param is { } sp ? $"\"{sp}\"" : "null";
            b.AppendLine("    /// <summary>Who may read which rows (schema 3.8.0): see ReadAccess.</summary>");
            b.AppendLine($"    private static readonly ReadAccess.Policy AccessPolicy = new({requiredRoleLiteral}, {subjectLiteral}, {selfParamLiteral},");
            b.AppendLine("    [");
            foreach (var grant in grants)
                b.AppendLine($"        new(\"{grant.Param}\", \"{grant.ViaCollection}\", \"{ToSnakeCase(grant.MatchParamToField)}\", \"{ToSnakeCase(grant.SelectField)}\", \"{ToSnakeCase(grant.FilterLocalField)}\"),");
            b.AppendLine("    ]);");
            b.AppendLine();
        }
        if (hasPii)
        {
            b.AppendLine("    /// <summary>Columns holding the ciphertext envelope: revealed on the way out, never filtered on.</summary>");
            b.AppendLine($"    private static readonly string[] PiiColumns = {GenerationSupport.QuotedArray(piiColumns)};");
            b.AppendLine();
        }
        // resolveSubjectId (schema 3.8.0) only on a route with access rules, so every other route's
        // signature is unchanged.
        var subjectHook = hasAccessRules ? ", Func<ClaimsPrincipal, string?>? resolveSubjectId = null" : "";
        var subjectDecl = hasAccessRules ? ", Func<ClaimsPrincipal, string?>? resolveSubjectId" : "";
        var subjectArg = hasAccessRules ? ", resolveSubjectId" : "";
        // IKmsClient is required, so a host that has PII but no key service fails the
        // request instead of serving envelopes as if they were values. The cache is
        // optional ([FromServices] on a nullable parameter), so a host without one
        // still works; it just makes a round trip for every read.
        var piiParams = hasPii ? ", [FromServices] IKmsClient kms, [FromServices] PiiRevealCache? cache" : "";
        var piiDecl = hasPii ? ", IKmsClient kms, PiiRevealCache? cache" : "";
        var piiArgs = hasPii ? ", kms, cache" : "";
        // A hashed match filter (pii exact/prefix) hashes its term with the application's
        // index key, at the version its index is currently built with.
        if (readModel.Filters.Any(f => GenerationSupport.IsHashedMatch(readModel, f)))
        {
            piiParams += ", [FromServices] HashedIndexKey indexKey";
            piiDecl += ", HashedIndexKey indexKey";
            piiArgs += ", indexKey";
        }
        var hooks = $"Func<ClaimsPrincipal, string>? resolveOwnRole = null{subjectHook}";
        // A match filter on a pii field (any mode) searches by personal data: its term is a person's
        // email or address. refusePersonalTermsInUrl (default off) refuses such a term in a GET's
        // query string; only a route that has one takes the option, so every other signature is unchanged.
        var personalParams = GenerationSupport.PersonalSearchParams(readModel);
        var hasPersonalParams = personalParams.Count > 0;
        if (hasPersonalParams)
        {
            b.AppendLine("    /// <summary>Params that search a personal field: refused in a GET's query string when");
            b.AppendLine("    /// refusePersonalTermsInUrl is on.</summary>");
            b.AppendLine($"    private static readonly string[] PersonalParams = {GenerationSupport.QuotedArray(personalParams)};");
            b.AppendLine();
        }
        var routeOptions = hasPersonalParams ? ", bool refusePersonalTermsInUrl = false" : "";
        b.AppendLine("    /// <summary>The query route: a GET with its terms in the query string, or a POST at the same path with the");
        b.AppendLine("    /// same terms as a JSON object body (see QueryTerms), so a search by a personal field need not be in a URL.");
        b.AppendLine("    /// Both run the same query, with the same access rules, answers and refusals.");
        if (hasPersonalParams)
        {
            b.AppendLine("    /// <paramref name=\"refusePersonalTermsInUrl\"/> (default off) answers 400 to a GET whose query string searches");
            b.AppendLine("    /// a personal field, telling the caller to send it as a POST. Turn it on once every caller has moved to");
            b.AppendLine("    /// POST. The live route is not affected: a browser's EventSource can only GET.");
        }
        b.AppendLine("    /// </summary>");
        b.AppendLine($"    public static RouteHandlerBuilder Map{typeName}Route(this IEndpointRouteBuilder endpoints, string prefix = \"/api/query\", {hooks}{routeOptions})");
        b.AppendLine("    {");
        b.AppendLine($"        return endpoints.MapMethods($\"{{prefix}}/{readModel.Collection}\", [HttpMethods.Get, HttpMethods.Post], async (HttpRequest request, IReadModelStore store{piiParams}, CancellationToken ct) =>");
        b.AppendLine("        {");
        if (hasPersonalParams)
        {
            b.AppendLine("            if (refusePersonalTermsInUrl && !HttpMethods.IsPost(request.Method)");
            b.AppendLine("                && request.Query.Keys.FirstOrDefault(k => PersonalParams.Contains(k)) is { } personal)");
            b.AppendLine("                return Results.Problem($\"'{personal}' searches personal data: send this query as a POST with its terms in a JSON body, so the term is not in a URL\", statusCode: StatusCodes.Status400BadRequest);");
        }
        b.AppendLine("            var terms = await QueryTerms.FromRequestAsync(request, ct);");
        b.AppendLine("            if (terms.Refusal is { } refused)");
        b.AppendLine("                return refused;");
        b.AppendLine($"            var outcome = await QueryAsync(request, terms.Terms, store{piiArgs}, resolveOwnRole{subjectArg}, ct);");
        b.AppendLine("            return outcome.Refusal ?? Results.Ok(outcome.Rows);");
        // schema 6.3.0: a public read model is read by anyone, so its routes say so, and a host's
        // RequireAuthorization() chained on them does not close them
        b.AppendLine(readModel.Public ? "        }).AllowAnonymous();" : "        });");
        b.AppendLine("    }");
        b.AppendLine();
        // Live view: the same query, kept current for one viewer. Same hooks, so a host wires both routes alike, and
        // it is a separate route builder so a host's .RequireAuthorization() is chained onto it explicitly too.
        b.AppendLine("    /// <summary>The live view of this read model: the same query, with the same access rules, as a");
        b.AppendLine("    /// Server-Sent Events stream that pushes a new result whenever a projection changes one of its tables.");
        b.AppendLine("    /// See LiveView. Wire it with the same hooks as the query route.</summary>");
        b.AppendLine($"    public static RouteHandlerBuilder Map{typeName}LiveRoute(this IEndpointRouteBuilder endpoints, string prefix = \"/api/query\", {hooks})");
        b.AppendLine("    {");
        b.AppendLine($"        return endpoints.MapGet($\"{{prefix}}/{readModel.Collection}/live\", (HttpContext http, IReadModelStore store, IReadModelChangeFeed feed{piiParams}) =>");
        b.AppendLine($"            LiveView.StreamAsync(http, feed, LiveTables, ct => QueryAsync(http.Request, QueryTerms.FromQuery(http.Request.Query), store{piiArgs}, resolveOwnRole{subjectArg}, ct))){(readModel.Public ? ".AllowAnonymous()" : "")};");
        b.AppendLine("    }");
        b.AppendLine();
        b.AppendLine("    /// <summary>One run of this read model's query for the caller of <paramref name=\"request\"/>, with <paramref name=\"terms\"/>");
        b.AppendLine("    /// (from the query string or a POST body): its rows, or the refusal to answer instead. Shared by the GET, the POST");
        b.AppendLine("    /// and the live route, so they can't drift apart.</summary>");
        b.AppendLine($"    private static async Task<LiveView.Outcome> QueryAsync(HttpRequest request, IReadOnlyList<KeyValuePair<string, string>> terms, IReadModelStore store{piiDecl}, Func<ClaimsPrincipal, string>? resolveOwnRole{subjectDecl}, CancellationToken ct)");
        b.AppendLine("    {");
        // The body below was the query route's handler; it is emitted one level deeper than a method body,
        // so it is collected separately and outdented.
        var routeFile = b;
        b = new StringBuilder();
        if (hasAccessRules)
        {
            b.AppendLine("            var user = request.HttpContext.User;");
            b.AppendLine("            var standing = ReadAccess.Decide(AccessPolicy, resolveOwnRole is not null, resolveOwnRole?.Invoke(user));");
            b.AppendLine("            if (standing == ReadAccess.Standing.Refused)");
            b.AppendLine("                return LiveView.Outcome.Refused(Results.Problem(\"not authorized\", statusCode: StatusCodes.Status403Forbidden));");
            b.AppendLine("            string? subjectId = null;");
            b.AppendLine("            if (standing == ReadAccess.Standing.Restricted || terms.Any(t => AccessPolicy.IsBound(t.Key)))");
            b.AppendLine("            {");
            b.AppendLine("                // Fail closed: without a way to know who is asking, the rule cannot be applied.");
            b.AppendLine("                if (resolveSubjectId is null)");
            b.AppendLine("                    return LiveView.Outcome.Refused(Results.Problem(\"not authorized: this read model's access rules need the caller's subject id, and the host has not wired resolveSubjectId\", statusCode: StatusCodes.Status403Forbidden));");
            b.AppendLine("                subjectId = resolveSubjectId(user);");
            b.AppendLine("            }");
            b.AppendLine();
        }
        else if (readModel.RequiredRole is { Count: > 0 } requiredRole)
        {
            // A bare collection expression has no target type when `.Contains(...)` is
            // called on it directly (CS9176) -- an explicitly-typed local gives it one,
            // same fix CommandAuthorizationGenerator's own literal gets for free by
            // assigning into a declared `string[]?` record property instead.
            b.AppendLine("            if (resolveOwnRole is not null)");
            b.AppendLine("            {");
            b.AppendLine($"                string[] requiredRole = {GenerationSupport.QuotedArray(requiredRole)};");
            b.AppendLine("                var ownRole = resolveOwnRole(request.HttpContext.User);");
            b.AppendLine("                if (!requiredRole.Contains(ownRole, StringComparer.OrdinalIgnoreCase))");
            b.AppendLine("                    return LiveView.Outcome.Refused(Results.Problem(\"not authorized\", statusCode: StatusCodes.Status403Forbidden));");
            b.AppendLine("            }");
            b.AppendLine();
        }
        b.AppendLine("            var clauses = new List<string>();");
        b.AppendLine("            var parameters = new Dictionary<string, object?>();");
        b.AppendLine("            var i = 0;");
        if (hasAccessRules)
        {
            b.AppendLine("            if (standing == ReadAccess.Standing.Restricted)");
            b.AppendLine("                i = ReadAccess.Restrict(AccessPolicy, subjectId, clauses, parameters, i);");
        }
        b.AppendLine("            foreach (var (key, raw) in terms)");
        b.AppendLine("            {");
        b.AppendLine("                switch (key)");
        b.AppendLine("                {");
        foreach (var filter in readModel.Filters.Where(f => f.IsMatch))
        {
            // Schema 3.1.0 match: the raw param value is the search term, normalized exactly as
            // the stored side was. A non-pii field searches its shadow column; a pii field
            // resolves row keys through its index in the attached "search" store: the
            // plaintext index for contains, or the keyed-hash index for exact/prefix,
            // where the parameter is the HMAC of the whole term (one facade call).
            b.AppendLine($"                    case \"{filter.Param}\":");
            b.AppendLine("                    {");
            b.AppendLine($"                        var term = MatchNormalizer.Normalize(\"{filter.Normalize}\", raw);");
            b.AppendLine("                        if (term.Length == 0)");
            b.AppendLine($"                            return LiveView.Outcome.Refused(Results.Problem(\"'{filter.Param}' needs a non-empty search term\", statusCode: StatusCodes.Status400BadRequest));");
            if (filter.MinPrefixLength is { } minLength)
            {
                b.AppendLine($"                        if (MatchNormalizer.CodePointLength(term) < {minLength})");
                b.AppendLine($"                            return LiveView.Outcome.Refused(Results.Problem(\"'{filter.Param}' needs at least {minLength} characters\", statusCode: StatusCodes.Status400BadRequest));");
            }
            b.AppendLine("                        var matchParam = $\"@p{i++}\";");
            // The clause text lands inside a generated C# string literal, so its backslash
            // (the LIKE escape character) is doubled here.
            var clause = GenerationSupport.MatchClause(readModel, filter, "{matchParam}").Replace("\\", "\\\\");
            if (GenerationSupport.IsHashedMatch(readModel, filter))
            {
                // The key service being down makes this search unavailable (503), not wrong.
                b.AppendLine("                        string hash;");
                b.AppendLine("                        try");
                b.AppendLine("                        {");
                b.AppendLine("                            hash = await kms.HmacAsync(indexKey.Name, System.Text.Encoding.UTF8.GetBytes(term),");
                b.AppendLine($"                                indexKey.ActiveVersion(\"{GenerationSupport.HashedIndexName(readModel.Collection)}\"), ct);");
                b.AppendLine("                        }");
                b.AppendLine("                        catch (Exception ex) when (ex is HttpRequestException or KmsProtocolException)");
                b.AppendLine("                        {");
                b.AppendLine($"                            return LiveView.Outcome.Refused(Results.Problem(\"'{filter.Param}' search is unavailable: the key service could not hash the term\", statusCode: StatusCodes.Status503ServiceUnavailable));");
                b.AppendLine("                        }");
                b.AppendLine($"                        clauses.Add($\"{clause}\");");
                b.AppendLine("                        parameters[matchParam] = hash;");
            }
            else
            {
                b.AppendLine($"                        clauses.Add($\"{clause}\");");
                b.AppendLine($"                        parameters[matchParam] = MatchNormalizer.Pattern(\"{filter.Mode}\", term);");
            }
            b.AppendLine("                        break;");
            b.AppendLine("                    }");
        }
        foreach (var filter in readModel.Filters.Where(f => !f.IsMatch))
        {
            b.AppendLine($"                    case \"{filter.Param}\":");
            b.AppendLine("                    {");
            b.AppendLine("                        var filterValue = JsonDocument.Parse(raw).RootElement;");
            b.AppendLine("                        var kind = filterValue.GetProperty(\"kind\").GetString()!;");
            b.AppendLine("                        var from = filterValue.TryGetProperty(\"from\", out var fromEl) ? fromEl.GetString() : null;");
            b.AppendLine("                        var to = filterValue.TryGetProperty(\"to\", out var toEl) ? toEl.GetString() : null;");
            b.AppendLine("                        var (rangeFrom, rangeTo) = DateRangeResolver.ResolveBounds(kind, from, to, DateOnly.FromDateTime(DateTime.UtcNow));");
            b.AppendLine("                        var fromParam = $\"@p{i++}\";");
            b.AppendLine("                        var toParam = $\"@p{i++}\";");
            b.AppendLine($"                        clauses.Add($\"{ToSnakeCase(filter.Field)} >= {{fromParam}} AND {ToSnakeCase(filter.Field)} <= {{toParam}}\");");
            b.AppendLine("                        parameters[fromParam] = rangeFrom;");
            b.AppendLine("                        parameters[toParam] = rangeTo;");
            b.AppendLine("                        break;");
            b.AppendLine("                    }");
        }
        if (readModel.SelfAccess?.Param is { } selfParam)
        {
            b.AppendLine($"                    case \"{selfParam}\":");
            b.AppendLine("                        i = ReadAccess.BindSelf(AccessPolicy, subjectId, clauses, parameters, i);");
            b.AppendLine("                        break;");
        }
        for (var g = 0; g < grants.Count; g++)
        {
            b.AppendLine($"                    case \"{grants[g].Param}\":");
            b.AppendLine($"                        i = ReadAccess.BindGrant(AccessPolicy.Grants[{g}], subjectId, clauses, parameters, i);");
            b.AppendLine("                        break;");
        }
        foreach (var scope in readModel.Scopes.Where(s => !s.GrantsAccess))
        {
            b.AppendLine($"                    case \"{scope.Param}\":");
            b.AppendLine("                    {");
            b.AppendLine("                        var scopeParam = $\"@p{i++}\";");
            b.AppendLine($"                        clauses.Add($\"{ToSnakeCase(scope.FilterLocalField)} IN (SELECT {ToSnakeCase(scope.SelectField)} FROM {scope.ViaCollection} WHERE {ToSnakeCase(scope.MatchParamToField)} = {{scopeParam}})\");");
            b.AppendLine("                        parameters[scopeParam] = raw;");
            b.AppendLine("                        break;");
            b.AppendLine("                    }");
        }
        b.AppendLine("                    default:");
        b.AppendLine("                    {");
        b.AppendLine("                        // The key becomes a column name in the SQL text, so it must be one of this");
        b.AppendLine("                        // table's own columns and nothing else.");
        b.AppendLine("                        if (!Columns.Contains(ToSnakeCase(key)))");
        b.AppendLine("                            return LiveView.Outcome.Refused(Results.Problem($\"unknown query parameter '{key}'\", statusCode: StatusCodes.Status400BadRequest));");
        if (hasPii)
        {
            b.AppendLine("                        if (PiiColumns.Contains(ToSnakeCase(key)))");
            b.AppendLine("                            return LiveView.Outcome.Refused(Results.Problem($\"'{key}' is personal data and is stored encrypted, so it cannot be used as a query filter.\", statusCode: StatusCodes.Status400BadRequest));");
        }
        b.AppendLine("                        var plainParam = $\"@p{i++}\";");
        b.AppendLine("                        clauses.Add($\"{ToSnakeCase(key)} = {plainParam}\");");
        if (columnKinds.Count > 0)
        {
            b.AppendLine("                        object? plainValue = raw;");
            b.AppendLine("                        if (ColumnKinds.TryGetValue(ToSnakeCase(key), out var kind) && !QueryParamParser.TryParse(kind, raw, out plainValue))");
            b.AppendLine("                            return LiveView.Outcome.Refused(Results.Problem($\"'{key}' must be a {kind}\", statusCode: StatusCodes.Status400BadRequest));");
            b.AppendLine("                        parameters[plainParam] = plainValue;");
        }
        else
        {
            b.AppendLine("                        parameters[plainParam] = raw;");
        }
        b.AppendLine("                        break;");
        b.AppendLine("                    }");
        b.AppendLine("                }");
        b.AppendLine("            }");
        b.AppendLine();
        // The table's own columns, named: never SELECT *, which would also return match
        // shadow columns (a second, normalized copy of a field) to the caller.
        var selectList = string.Join(", ", columns);
        b.AppendLine($"            var sql = clauses.Count == 0 ? \"SELECT {selectList} FROM {readModel.Collection}\" : \"SELECT {selectList} FROM {readModel.Collection} WHERE \" + string.Join(\" AND \", clauses);");
        // ReadAsync, not store.Connection: requests overlap each other and the projections'
        // writes, and the Postgres store needs a pooled connection per read for that.
        b.AppendLine("            var rows = await store.ReadAsync(async (connection, readCt) =>");
        b.AppendLine("            {");
        b.AppendLine("                await using var command = connection.CreateCommand();");
        b.AppendLine("                command.CommandText = sql;");
        b.AppendLine("                foreach (var (name, value) in parameters) command.AddParam(name, value);");
        b.AppendLine();
        b.AppendLine("                var found = new List<Dictionary<string, object?>>();");
        b.AppendLine("                await using var reader = await command.ExecuteReaderAsync(readCt);");
        b.AppendLine("                while (await reader.ReadAsync(readCt))");
        b.AppendLine("                {");
        b.AppendLine("                    var row = new Dictionary<string, object?>();");
        b.AppendLine("                    for (var c = 0; c < reader.FieldCount; c++)");
        // A decimal column is read as a decimal: SQLite holds it as a float, and its sums carry
        // float noise (565.1500000000001); read back to 15 significant digits, 2 dp is exact.
        var decimalColumns = readModel.Fields.Where(f => f.Type == "decimal" && !f.Pii && f.Derivation is null or Domain.SumDerivation or Domain.SumOfItemsDerivation or Domain.ByEventDerivation)
            .Select(f => ToSnakeCase(f.Name)).ToList();
        if (decimalColumns.Count == 0)
            b.AppendLine("                        row[reader.GetName(c)] = reader.IsDBNull(c) ? null : reader.GetValue(c);");
        else
        {
            b.AppendLine($"                        row[reader.GetName(c)] = reader.IsDBNull(c) ? null");
            b.AppendLine($"                            : reader.GetName(c) is {string.Join(" or ", decimalColumns.Select(c => $"\"{c}\""))} ? reader.GetDecimal(c) : reader.GetValue(c);");
        }
        b.AppendLine("                    found.Add(row);");
        b.AppendLine("                }");
        b.AppendLine("                return found;");
        b.AppendLine("            }, ct);");
        if (hasPii)
            b.AppendLine("            await PiiColumnRevealer.RevealAsync(rows, PiiColumns, kms, cache, ct);");
        b.AppendLine("            return LiveView.Outcome.Of(rows);");
        foreach (var line in b.ToString().Split('\n')[..^1])
            routeFile.AppendLine(line.StartsWith("    ") ? line[4..].TrimEnd('\r') : line.TrimEnd('\r'));
        b = routeFile;
        b.AppendLine("    }");
        b.AppendLine();
        // Runtime helper, unlike the private ToSnakeCase below (a GENERATOR-time
        // helper baking known column names into the switch cases above): an
        // unrecognized query key names an arbitrary column this generator has no way
        // to know ahead of time, so its snake-casing has to happen in the generated
        // code itself -- same duplication precedent as ProjectionGenerator/
        // HarnessProgram.txt's own copies of this exact transform.
        b.AppendLine("    private static string ToSnakeCase(string name)");
        b.AppendLine("    {");
        b.AppendLine("        var b = new System.Text.StringBuilder();");
        b.AppendLine("        for (var i = 0; i < name.Length; i++)");
        b.AppendLine("        {");
        b.AppendLine("            var c = name[i];");
        b.AppendLine("            if (char.IsUpper(c))");
        b.AppendLine("            {");
        b.AppendLine("                if (i > 0) b.Append('_');");
        b.AppendLine("                b.Append(char.ToLowerInvariant(c));");
        b.AppendLine("            }");
        b.AppendLine("            else");
        b.AppendLine("            {");
        b.AppendLine("                b.Append(c);");
        b.AppendLine("            }");
        b.AppendLine("        }");
        b.AppendLine("        return b.ToString();");
        b.AppendLine("    }");
        b.AppendLine("}");

        return new GeneratedFile($"{typeName}QueryRoute.cs", b.ToString());
    }

    private static string ToSnakeCase(string name)
    {
        var b = new StringBuilder();
        for (var i = 0; i < name.Length; i++)
        {
            var c = name[i];
            if (char.IsUpper(c))
            {
                if (i > 0) b.Append('_');
                b.Append(char.ToLowerInvariant(c));
            }
            else
            {
                b.Append(c);
            }
        }
        return b.ToString();
    }
}
