# Tutorial: a design document to a running slice

[Getting started](getting-started.md) ran a hand-written domain. This walks
the other path: start from an EventModeling document, generate real C#
from it, and run the generated code — including a real collision, what
happens when the document and the generator don't perfectly agree, and
what the generator does with personal data.

## The document

[`test/DotnetCqrs.Tests/Codegen/TestData/order-fulfillment.json`](../test/DotnetCqrs.Tests/Codegen/TestData/order-fulfillment.json)
is a worked example against the [`eventmodelschema`](https://github.com/jamestryand/eventmodelschema)
schema — every slice pattern, every scenario kind. The pieces that matter
here:

- **`events.order-placed`** declares fields `orderId` (its id), `customerId`,
  `customerEmail` and `items` — the shape a fact about a placed order carries.
  `customerEmail` is marked `"pii": true` with `"piiSubject": "customerId"`:
  it is personal data, and it belongs to the person `customerId` names.
- **`commands.place-order`** declares its *own* fields, `customerId` and
  `items` — what a caller actually sends. Notice this doesn't match the
  event's fields exactly; that mismatch is the point later on.
- **`slices`** ties a screen, a command, and the event(s) it can produce
  into one vertical slice — `place-order-slice` is a `stateChange`
  pattern: command in, event out.

You don't need to read the whole file to follow along — just that a
command's declared shape and the event it produces are two separate
things, each named by the document.

## Generating code from it

`DotnetCqrs.Codegen` is a library you can drive with three calls. A
throwaway console project is enough to run them:

```csharp
using DotnetCqrs.Codegen;
using DotnetCqrs.Codegen.Generation;
using DotnetCqrs.Codegen.Mapping;

var doc = DocumentLoader.LoadFromFile("order-fulfillment.json");
var result = DocumentMapper.Map(doc, new MappingOptions
{
    // "notify-shipping-partner" declares no `aggregate` tag in the document,
    // so mapping needs an operator override to know which aggregate it
    // belongs to -- DocumentMapper.Map throws DomainValidationException
    // without one. Every other command in this document is tagged.
    AggregateOverrides = new Dictionary<string, string> { ["notify-shipping-partner"] = "ShippingNotification" },
});

foreach (var warning in result.Report.Warnings)
    Console.WriteLine($"warning: {warning}");

foreach (var domain in result.Domains)
    foreach (var file in CSharpGenerator.Generate(domain))
        File.WriteAllText(file.Name, file.Source);
```

The same thing is available from the command line, through
`DotnetCqrs.Codegen.Cli` (tool name `dotnetcqrs-codegen`):

```sh
dotnet run --project src/DotnetCqrs.Codegen.Cli -- generate \
  --input order-fulfillment.json --output generated \
  --aggregate-override notify-shipping-partner=ShippingNotification
```

Either way, this document produces fourteen warnings (uuid fields becoming
plain `text` columns, an automation whose read model the generated
reaction doesn't consult, and so on — each one names exactly what got
simplified) and six files across two aggregates, `order` and
`shippingNotification`. You don't have to run this yourself to see the
result — the actual output is already committed at
[`samples/OrderFulfillmentGenerated/`](../samples/OrderFulfillmentGenerated),
built as a real project in the solution so it's proven to compile, not
just prose.

Here's the heart of the generated decider —
[`OrderDecider.cs`](../samples/OrderFulfillmentGenerated/OrderDecider.cs):

```csharp
public sealed record OrderState(bool Exists, string? OrderId, string? CustomerId, Pii<string>? CustomerEmail, JsonElement? Items);

public static class OrderDecider
{
    public const string Aggregate = "order";
    // ...
    public static Decider<OrderState> Create() => new()
    {
        InitialState = () => new OrderState(false, null, null, null, null),
        Decide = (state, cmd) =>
        {
            switch (cmd.Name)
            {
                case "PlaceOrder":
                {
                    if (state.Exists) throw new AlreadyExistsException("order already exists");
                    var payload = JsonSerializer.Deserialize<OrderPlacedPayload>(cmd.Payload, JsonOptions)!;
                    return [NewEvent.Of(OrderEvents.OrderPlaced, payload)];
                }
                case "ShipOrder":
                {
                    if (!state.Exists) throw new DoesNotExistException("order does not exist");
                    return [new NewEvent(OrderEvents.OrderShipped, "{}")];
                }
                // ...
            }
        },
        // Evolve omitted here -- see the real file
    };

    private sealed record OrderPlacedPayload(string OrderId, string CustomerId, Pii<string>? CustomerEmail, JsonElement Items);

    public sealed class PiiProtector(IKmsClient kms, ISubjectStatus? subjects = null, PiiRevealCache? cache = null) : IPiiProtector
    {
        // encrypts CustomerEmail under CustomerId's key after Decide; see the real file
    }
}
```

This is a real, compilable `Decider<OrderState>` — the create-guard
(`if (state.Exists) throw ...`), the existence check on `ShipOrder`, the
event names, all generated straight from the document's slices. The two
refusals are typed, `AlreadyExistsException` and `DoesNotExistException`
(both `CommandRejectedException`s carrying a `Reason`), so the gateway can
tell a caller which one it was without the caller reading the words (see
[the gateway's answers](#the-command-gateways-answers)). Since 0.50.0 every
refusal a generated decider writes is a `CommandRejectedException`, and the
decider declares `TypedRejections = true`: anything else escaping its `Decide`
(a null reference, a broken invariant) is a fault the gateway answers `500`,
not a refusal. A hand-written decider refuses the same way once it sets
`TypedRejections`; until then anything its `Decide` throws is a refusal.
**A change for hand-written hooks:** a hook a generated decider calls (an outcome's
condition, its repeated items) runs inside that typed decider, so a refusal it
throws must be a `CommandRejectedException`; anything else it throws is now a
`500`, and a reactor sending the command retries it rather than dropping it (for an hour by default, then keeps it as
a dead letter: see "When a reaction keeps failing"). Because
`customerEmail` is personal data, it is typed `Pii<string>` rather than
`string`, and the decider comes with a `PiiProtector`. Register the two
together:

```csharp
var store = await SqliteEventStore.OpenAsync(":memory:");
var kms = new InMemoryKmsClient(); // a stand-in: see "Personal data" below
var registry = new DeciderRegistry(store);
registry.Register(OrderDecider.Aggregate, OrderDecider.Create(),
    new OrderDecider.PiiProtector(kms, new SubjectStatus(store)));
registry.RegisterDataSubjects();
```

A decider without personal data registers exactly like a hand-written one:
`registry.Register(aggregate, decider)`.

## Running it — including the collision

```csharp
var placed = await registry.HandleAsync("order", "order-1",
    new Command("PlaceOrder", """{"customerId":"cust-1","customerEmail":"alice@example.com","items":[{"sku":"WIDGET-1","qty":2}]}"""));
Console.WriteLine($"PlaceOrder -> {placed[0].Type}: {placed[0].Data}");

try
{
    await registry.HandleAsync("order", "order-1",
        new Command("PlaceOrder", """{"customerId":"cust-1","items":[]}"""));
}
catch (InvalidOperationException ex)
{
    Console.WriteLine($"PlaceOrder again -> rejected: {ex.Message}");
}

var shipped = await registry.HandleAsync("order", "order-1", new Command("ShipOrder", "{}"));
Console.WriteLine($"ShipOrder -> {shipped[0].Type}: {shipped[0].Data}");
```

Real output:

```
PlaceOrder -> OrderPlaced: {"orderId":null,"customerId":"cust-1","customerEmail":{"$pii":{"s":"cust-1","c":"inmem:cust-1:ImFsaWNlQGV4YW1wbGUuY29tIg=="}},"items":[{"sku":"WIDGET-1","qty":2}]}
PlaceOrder again -> rejected: order already exists
ShipOrder -> OrderShipped: {}
```

The collision is exactly what you'd want: the second `PlaceOrder` for the
same id is refused, no second `OrderPlaced` in the log, same shape as the
rejection you saw against the hand-written domain in
[Getting started](getting-started.md#the-rejection).

The email did not reach the log as plaintext. The event carries a
`{"$pii":…}` envelope instead: the subject it belongs to (`s`) and a
ciphertext (`c`). That's the protector at work, and the next-but-one
section covers it.

## Where the generated code needs your judgment

Look again at that first line: `orderId` came back **null**. This is not a
bug in the demo — it's the document's own field mismatch surfacing for
real. `OrderDecider`'s `PlaceOrder` case deserializes the incoming command
payload into a type shaped by the *event's* declared fields. `customerId`
and `items` are in both, so they carry through. `orderId` is the event's id
field, and no command field supplies it. The stream id (`order-1`) is the
obvious source, but nothing in the document says so.

`customerEmail` shows the same reshaping from the other side. The
document's `place-order` command doesn't declare it at all, yet it reached
the event, because the caller sent it and the event's shape has a slot for
it. Leave it out and the event records `null`. Every generator doc comment
in this codebase says a version of the same thing:

> THE SHAPE IS RIGHT, THE RULES ARE YOURS.

The generated code is a correct, compiling starting point — registration,
dispatch, the create-guard, encryption of personal data, the event log —
never a finished domain. Fixing this one is a few lines: hand-edit
`OrderDecider.cs`'s `PlaceOrder` case to set `OrderId` from the stream id
and to decide where the email really comes from, same as you'd fill in any
other stub. The generator's job stopped at "this compiles and the wiring is
correct"; the mapping from a real command to a real event's fields is
domain knowledge only you have.

The document can say part of that mapping itself (schema 6.4.0). A value the
stream already holds, or a command field under another name, is an outcome's
`set` copy: `{"state": "label"}` puts the aggregate's `label`, as folded
before the command, on the event, and `{"command": "carrier"}` puts the
command's `carrier` there under the event's own name for it. The generated
decider copies it; the mapper refuses a copy of a field that does not exist,
of another type than the event field (a `number` is not a `decimal`), or of
personal data at either end. A state field with no value is left out of the event.

It can also count (schema 6.8.0): `{"state": "left", "plus": 1}` puts one more
than the aggregate's `left` on the event, and `"minus": 1` one fewer, by any
whole amount written in the document. There a state field no event has set
counts as 0, while a condition still reads it as unset. Nothing stops at 0: a
rule that may not go below it refuses first. Both fields are `integer` or
`long`. Anything else computed is still yours.

A field an event leaves out stays as it was, in the state and in every read
model; one it names as `null` is cleared (schema 6.9.0, dotnetcqrs 0.69.0). So
the generated decider leaves out of the event what the command left out, and
writes `null` only for a field the command itself names as `null`. A form that
sends only what changed is safe, and one that clears a field sends `null`. A
repeated event's hook has to give every field, so a `null` from it is left out
too, unless the command names that field as `null`. **Upgrading from before 0.69.0:** a field a command left out was recorded as
`null` and cleared. If a screen relied on that to clear something, make it send
`null`, then generate again. Events already recorded keep what they say.

The same caveat applies to generated projections — a read-model column
only gets populated if some event literally carries that JSON key. See
`samples/OrderFulfillmentGenerated/OrderSummaryProjection.cs` for a
concrete case: its `status` column is never set, because no event in this
document carries a literal `status` field. That's not a bug either — it's
the same "shape is right, rules are yours" boundary, one level up.

## Personal data

A field marked `"pii": true` is stored so that it can later be **erased**
without editing the log. The mechanism is crypto-shredding: each value is
encrypted under a key belonging to one person (the *data subject*, named by
the field's `piiSubject`), and erasing that person destroys their key. The
events stay in the log, but their personal data can never be read again.

What the generator does with a pii field:

- **The type is `Pii<T>`, not `T`.** A value arriving in a command is
  plaintext, and `Decide` can read it (to validate it, say). After `Decide`,
  the generated `PiiProtector` encrypts it under the subject's key, before
  anything is appended. A `Pii<T>` that was never encrypted refuses to
  serialize, so forgetting the protector fails closed rather than leaking.
  Without one, the same command fails:

  ```
  no protector -> InvalidOperationException: Refusing to serialise an unencrypted Pii<String> -- the aggregate has no IPiiProtector registered, or Decide produced a fresh value the protector did not encrypt.
  ```

  A command that carries no personal data (no email) still succeeds, since
  there is nothing to protect.

- **Stored values are revealed only when something needs them.** When
  `Decide` reads a stored `Pii<T>`, the registry reveals it (decrypting every
  pii value in the state, one batched call per person) and runs `Decide`
  again. A
  decision that never looks at personal data costs nothing extra.
- **Read models keep the envelope, not the plaintext.** A projection copies
  the `{"$pii":…}` envelope into its column. The generated query route
  reveals the page's pii cells just before responding, one batched call per
  person, with warm values served from an in-process cache. An erased
  person's cell comes back as `{"$redacted":true}`, which callers can tell
  apart from a value that was never set. A pii column can't be used as a
  query filter (the route answers 400), because encryption is randomized and
  equality can never match.
- **Erasure is a command.** `registry.RegisterDataSubjects()` adds a
  built-in `dataSubject` aggregate. `EraseSubject` on it records
  `SubjectErased`, and a `SubjectKeyDestroyer` consumer destroys the key when
  that event lands:

  ```csharp
  await registry.HandleAsync(DataSubject.Aggregate, "cust-1", new Command(DataSubject.EraseSubjectCommand, "{}"));
  var engine = new ConsumerEngine(store, store);
  engine.Register(new SubjectKeyDestroyer(kms));
  await engine.RunOnceAsync();
  ```

  Revealing the stored email before and after, then trying to store a new
  one for the same person:

  ```
  before erasure: Known alice@example.com
  after erasure: Redacted
  PlaceOrder for cust-1 again -> refused: data subject 'cust-1' has been erased; a returning subject needs a new id, not this one.
  ```

- **Erasure is terminal.** A person who comes back is a *new* subject with a
  new id and a new key. So subject ids must be opaque and never reused: never
  an email address or anything else derived from personal data. The mapper
  warns when a `piiSubject` field's name looks like one. Over HTTP, the
  refusal above is a `410 Gone` from the gateway, so a client can tell it
  from a rejected command (`400`) or a retryable conflict (`409`).

`InMemoryKmsClient`, used above, is **not encryption** — its "ciphertext" is
the plaintext in base64, as the output shows. It exists for tests and for
the scenario verifier. A real host uses `KmsClient` against the
key-management facade, which holds each subject's key in Vault and never
lets it out.

## Searching: `match` filters

A read model declares which fields can be searched, and how, in its
`filters` (schema 3.1.0):

```json
"filters": [
  {"param": "nameSearch", "field": "name", "kind": "match", "mode": "contains", "normalize": "personName"},
  {"param": "emailSearch", "field": "email", "kind": "match", "mode": "contains", "normalize": "email"},
  {"param": "emailExact", "field": "email", "kind": "match", "mode": "exact", "normalize": "email"}
]
```

`mode` is `exact`, `prefix` or `contains`. `normalize` says how both the
stored value and the search term are cleaned before comparing: `caseFold`
(the default) ignores case and surrounding space, `personName` also ignores
accents and repeated spaces, `email` is `caseFold`, `phone` keeps a leading
`+` and the digits, and `none` compares exactly. A query then passes the
term as that param: `GET /api/query/customers?nameSearch=nunez` finds
"José Núñez".

How the generator serves it depends on the field:

- **An ordinary field** gets a normalized copy (a *shadow column*) kept
  beside it by the projection, searched with plain SQL. It never appears in
  query responses.
- **A personal field** (`pii`) holds ciphertext, so it is searched through a
  separate index in its own file, `search.db`. That file is deleted from
  when a person is erased, must be left out of backups, and is rebuilt from
  the log whenever it's missing (it keeps its own position inside itself,
  so it can never be silently half-built). What the index holds depends on
  the mode:
  - `contains` keeps normalized **plaintext**, and the mapping report flags
    every such index.
  - `exact` and `prefix` keep **keyed hashes** (HMACs) computed by the key
    service, never the value itself. A search hashes its term the same way,
    one call per search. `prefix` stores a hash of every prefix from
    `minPrefixLength` characters up, so it must declare `minPrefixLength`.
    The report warns about it: anyone who can call the key service's
    `hmac` endpoint can confirm a guessed prefix and extend it one character
    at a time, so a prefix index is only as private as access to that
    endpoint.

  Hashes survive crypto-shredding, which is why the host deletes a person's
  hashed rows on erasure as well as their plaintext ones.

The host uses one hashing key per application, named by `KMS_INDEX_KEY`
(default: the project name) and created at startup. If operations rotates
that key, the next start notices, rebuilds the hashed indexes with the new
version in the background while searches keep using the old one, and
switches over when the rebuild has caught up. A host that isn't restarted
keeps working on the version it has. If the key service is down, a hashed
search answers 503.

A search returns the matching rows with their personal values revealed as
usual. Searches and scenario checks run the same SQL.

**Since 0.48.0** every query route also answers a `POST` at the same path,
its terms a JSON object body whose keys and values are exactly the query
string's, so a search by a personal field never has to be in a URL, where
access logs, proxies and browser history keep it:

```sh
curl -X POST http://localhost:5000/api/query/customers \
  -H 'Content-Type: application/json' -d '{"emailExact":"alice@example.com"}'
```

It runs the same query as the `GET`: the same access rules, the same rows,
the same refusals. A value is a string or a number; an empty body is no
terms. Anything else is a 400 (a body that is not one JSON object, a value
that is null, a boolean, an array or an object, a key given twice, a query
string on the `POST`), and a body over 1 MiB is a 413. A route searching a
personal field takes `refusePersonalTermsInUrl` (default `false`); the
generated host reads it from `Cqrs:RefusePersonalTermsInUrl`. When on, a
`GET` whose query string carries such a search is a 400 telling the caller
to use `POST`. Turn it on once every caller has moved. The live route stays
`GET` only (a browser's `EventSource` cannot `POST`) and is not affected.

## Running it as a host

`generate --host` writes a complete runnable ASP.NET Core project for the
whole document instead of just the domain code: every decider registered,
every projection running, the command gateway
(`POST /api/cqrs/{aggregate}/{id}/{command}`) and one query route per read
model (`GET /api/query/{collection}`, or `POST` with the terms in a JSON body):

```sh
dotnet new tool-manifest          # once, in your own repository
dotnet tool install JamesTryand.DotnetCqrs.Codegen.Cli --version 0.70.0
dotnet tool run dotnetcqrs-codegen generate \
  --input order-fulfillment.json --output OrderFulfillment --host \
  --aggregate-override notify-shipping-partner=ShippingNotification
```

The project lives in your repository, not in dotnetcqrs's. Its `.csproj`
references the dotnetcqrs packages (`JamesTryand.DotnetCqrs`, `.Host`,
`.Codegen`, `.Crypto`, `.Postgres`, `.Telemetry.Nats`) at the version of the
tool that generated it, and the tool manifest pins that tool at the same
version, so one version pins both the generator and the libraries its code is
written against (0.37.0 is the first release that generates this way). The
manifest is the one `dotnet tool` itself finds, the nearest at or above the
project folder (here, the one `dotnet new tool-manifest` made); only this
tool's entry in it changes. With none, the project gets its own
`.config/dotnet-tools.json`. `--dotnetcqrs-version` names a different
published version.

**Changing the model:** edit the document and run the same `generate`
command again (`dotnet tool restore` first on a fresh clone).
**Upgrading:** `dotnet tool update JamesTryand.DotnetCqrs.Codegen.Cli
--version <new>`, then `generate` again: the `.csproj` and the manifest move
to the new version together. Regenerating rewrites the generated files, so
keep your own code in files of your own, and commit what is generated.

`--dotnetcqrs-project <checkout>/src/DotnetCqrs/DotnetCqrs.csproj` references
a dotnetcqrs checkout's projects instead, and writes no manifest. It is only
for trying a version that is not yet published; this repository's own tests
use it to build against the code under test.

When the document has personal data, the host needs the key-management
facade. It reads the facade's base URL from `KMS_FACADE_URL`, and refuses to
start without it rather than failing on the first request:

```sh
KMS_FACADE_URL=https://kms.example.internal/ dotnet run --project OrderFulfillment
```

It then wires everything from the previous section: each protector (with the
erased-subject guard and the reveal cache), the `dataSubject` aggregate, the
key destroyer and the cache evictor. Erasing a person is an ordinary command
through the gateway: `POST /api/cqrs/dataSubject/{subjectId}/EraseSubject`.
Who may call it is your authorization decision: like every command it needs a
service token (next section), and on top of that the `dataSubject` commands
stay refused until you wire a policy saying who may send them.

### Who may send commands: service tokens

A writer takes a command only from a caller it knows: `Authorization: Bearer <token>`,
where the token is one the host issued itself. No identity provider is involved, so an
outside caller (a webhook receiver, a scheduler, another system) can be given one directly:

```sh
dotnet run --project OrderFulfillment -- --issue-token payments --role payments
# dcq_...   (printed once, on standard output)
```

Each token belongs to one service account: a name and one role. The name is the `actor`
stamped on the events its commands produce. The role is issued under the claim named by
`Cqrs:RoleClaim` (default `role`), the claim the document's command permissions read (see
[the end of this tutorial](#checking-a-documents-own-scenarios-automatically)). The host keeps
only a SHA-256 of each token, in `DOTNETCQRS_TOKENS_PATH` (default `data/service-tokens.json`
beside the build output, owner-only on Unix). The token itself is shown once and never logged;
keep it as a secret. `--revoke-token payments` removes an account, and `--list-tokens` lists
them (name, role, date issued; never a token). Both work beside a running host, which sees the
change on its next request. To rotate a token without a gap, issue one under a new name, move
the caller over, then revoke the old one. A host whose `data/` does not survive a restart or a redeploy
(a container with no volume, a fresh publish folder) loses its accounts with it, and every
caller gets `401`: point `DOTNETCQRS_TOKENS_PATH` at storage that persists.

No token, a header that is not `Bearer`, or a token never issued or since revoked: `401`
with `WWW-Authenticate: Bearer`. A token whose role may not send that command: `403`. A
reader forwards the header to its writer, which decides. The query and live routes are not
part of this and behave as before.

A host you wire by hand gets the same scheme from `DotnetCqrs.Host`:

```csharp
var tokens = new ServiceTokenStore(tokensPath);
if (ServiceTokenCommand.Handles(args))                 // --issue-token, --revoke-token, --list-tokens
    return ServiceTokenCommand.Run(args, tokensPath, Console.Out, Console.Error);
builder.Services.AddAuthentication(ServiceTokenDefaults.Scheme).AddServiceTokens(tokens);
builder.Services.AddAuthorization();
// ...
app.MapCqrsGateway().RequireAuthorization();
```

### The command gateway's answers

The gateway answers as the command gateway HTTP contract shared by both stacks (v0.1) says,
so a caller written for pocketcqrs works against dotnetcqrs unchanged.

- **`200`, decided:** `{"events":[...]}`. Each event is
  `{position, id, aggregate, aggregateId, sequence, type, data, metadata, created}`, with
  `data` and `metadata` as JSON objects. A command that produced nothing answers
  `{"events":[]}`.
- **Every other status** is an RFC 9457 problem body (`application/problem+json`) with
  `status`, `title` and `detail`.
- **`400`, refused or malformed:** a refusal's `detail` is the decider's message exactly as
  the decider wrote it. The two generated refusals add `reason`:
  - `does-not-exist`: the stream the command needs is not there yet, so sending it again
    later may succeed;
  - `already-exists`: a create sent to a stream that exists, which is final.

  A caller decides on `reason`, never on the words. A body that is not one JSON object is a
  `400` too (an empty body means `{}`), as is an `Idempotency-Key` over 200 characters. So
  is, where the gateway is given `requests:` (the generated host's is), a request without a field
  the document needs, or naming another id than the one in the address.
- **`401` and `403`:** the caller (above).
- **`404`:** an unknown aggregate.
- **`409`:** the command lost a race for the stream and nothing was applied; send it again.
- **`410`:** the subject was erased.
- **`422`:** an `Idempotency-Key` reused for a different request.
- **`503`:** not taken, nothing applied (a dependency down before the decision, a reader with
  no writer). It carries `Retry-After` in seconds.
- **`500`, `502` and `504`:** it may or may not have been applied; send it again with the
  same `Idempotency-Key`. Since 0.53.1 a store that fails while appending the decided events is
  a `500` titled "outcome unknown" (it was a `503`, which promised nothing applied).

**`Idempotency-Key`** is an optional header, at most 200 characters. The same key with the
same aggregate, id, command and body replays the first `200`, byte for byte, without
deciding again. Nothing else is replayed: a `409` is decided again, and a `400`, `401`,
`403`, `404`, `410` or `503` is never recorded, so a `does-not-exist` refusal sent again
under the same key succeeds once the stream exists. The key is checked after the caller is,
so a replay never skips the role check, and duplicates arriving together are decided once.
A writer keeps the answers beside its event log (`data/idempotency.db`, or the
`cqrs_idempotency` table on Postgres) for `DOTNETCQRS_IDEMPOTENCY_RETENTION_DAYS` (default
`7`, the least the contract allows; a smaller or non-numeric value refuses to start). A host
wired by hand registers an `IIdempotencyStore` (`SqliteIdempotencyStore`,
`PostgresIdempotencyStore`); without one, the gateway keeps answers in memory, which a
restart loses.

**Since 0.49.0** the gateway meets that contract. Before it, the accepted body was a bare
array whose `data` and `metadata` were strings holding JSON, a refusal had no `reason`,
`Idempotency-Key` was ignored, a 503 had no `Retry-After`, a body that did not parse was a
`500` when command permissions were wired, and an id holding a `/` reached the decider still
encoded as `%2F`. And the generated host signed no one in: a command declaring no permission
was open to anyone, and one declaring a permission was refused to everyone. Now every command
to a generated writer needs a service token. A caller that reads the accepted body, or sends
commands to a generated host without a token, has to change.

Every host also has a node identity, the same on dotnetcqrs and pocketcqrs: a
`node_id` that survives restarts and tells several nodes on one machine
apart. The host logs it once at startup and registers it in DI as
`NodeIdentity`. To keep it across restarts, give the host a node-local state
directory, which is never the replicated `data/`:

```sh
CQRS_STATE_DIR=/var/lib/orderfulfillment/node dotnet run --project OrderFulfillment
```

The first boot writes a new id to `node-id` in that directory and every later
boot reads it back. An orchestrator that knows the workload and replica can
assign one instead with `CQRS_NODE_ID` (1–64 letters, digits, `_` or `-`; the
host refuses to start on anything else), and the stored file is then left
alone. With neither set, the id is new on every start and the log says so. A
deployment whose state directory doesn't survive a restart, such as a
container with no volume, should set `CQRS_NODE_ID`.

The log line also names the node: `instance` is the project name unless
`CQRS_INSTANCE` sets another (same format as the id), and `host` is the
hostname, or `unknown` if it can't be read.

Every host also binds an **ops port** first, before it reads any other setting, so an
orchestrator gets an answer while the node boots: `CQRS_OPS_PORT` (default `10056`),
serving `GET /healthz` with the same identity (its fields are `null` until identity is
resolved). It is separate from the traffic port and unauthenticated, so keep it off any
ingress. `CQRS_OPS_BIND` sets the address it binds (default every interface;
`127.0.0.1` keeps it local). Several hosts on one machine must each set their own port; a host that can't bind it
refuses to start.

`GET /readyz` on the same port says whether to route traffic here: `503` with reason
`starting` while booting, `503` `catching_up` once the traffic port listens and the
projections are catching up, then `200` `ready` when every read model is within
`DOTNETCQRS_LAG_THRESHOLD_SECONDS` (default `5`). A projection that later falls behind or
blocks shows up as `projection_behind` / `projection_blocked`; on this host, the writer, that
is `200` `degraded` rather than `503`, so the only write authority never leaves the pool. For
the same reason a writer still catching up after `DOTNETCQRS_CATCHUP_DEADLINE_SECONDS`
(default `60`) serves anyway.

`/readyz` also lists the host's required dependencies under `checks.dependencies`: the event
store, and the key-management facade when the domain has personal data. Each is checked every
`DOTNETCQRS_DEPENDENCY_CHECK_SECONDS` (default `5`) and counts as down after
`DOTNETCQRS_DEPENDENCY_FAILURES` (default `3`) failures in a row. The event store down is
`event_store_unavailable`; the key service down is `dependency_unavailable`. On this host, the
writer, both are `degraded` rather than `503`.

A host can also **push** its metrics to a message bus, so a monitor on the bus sees a mixed estate
without scraping every node. Set `CQRS_TELEMETRY_URL` to the bus's address (`nats://host:4222`; the
scheme selects the transport, NATS being the one this host ships, and unset means no push) and,
optionally, `CQRS_TELEMETRY_INTERVAL` (seconds, default `15`). Each snapshot is JSON, the same
figures `/metrics` returns, published to the subject `cqrs.telemetry.metrics.<node_id>`: once the
node is up, then on the interval, and once more as draining begins. It is best-effort and never a
dependency: a snapshot the bus cannot take within a second is dropped, never queued, and an
unreachable bus changes nothing in `/healthz` or `/readyz`. A bad setting, or a scheme with no
transport, refuses to start. The NATS client lives in `DotnetCqrs.Telemetry.Nats`, so a host that
does not push carries no bus client.

On `SIGTERM` or Ctrl+C the host **drains** rather than just stopping: `/readyz` goes `503`
`draining` first, so whatever routes to this node stops, then in-flight requests finish, then
each consumer finishes the event it is applying and stops (the next start resumes from the next
event; it does not catch up first). The ops port keeps answering until the process exits.
`DOTNETCQRS_DRAIN_DEADLINE_SECONDS` (default `30`) bounds all of it; past that the consumers
are cancelled mid-event, which the next start redoes, and the log says so.

`GET /metrics` on the same port serves the contract's `cqrs_` series in the Prometheus text
format, every one present from the first scrape: identity, readiness, commands by outcome
(`accepted`, `rejected`, `conflict`, `unavailable`, `error`) with a duration histogram, events
appended, each consumer's lag and state, and the dead-letter depth.

### When a reaction keeps failing

A reaction its target refuses is said and passed: the refusal is the target's answer. One that fails for any other
reason (the key service down, a stream that cannot be loaded, a decide that throws a fault) is retried by the engine
with growing gaps, 1 second doubling to 5 minutes, for `DOTNETCQRS_REACTION_RETRY_SECONDS` (default `3600`). Then it is
kept as a **dead letter**, and the log says so. A reaction for an erased data subject is kept at once, since no retry can
succeed. The retry is written to the event log at the first failure (0.58.0), so the reactor goes on at once, and a
restart forgets neither the retry nor its time, which counts from the first failed try, never from the event's age. Projections never set an event aside: a read model that skipped one would be wrong for good.

Reactions bound for one stream run in the order of their events, whichever reactor makes them (0.58.0): the engine takes
its reactors through the log together, one event at a time. A failing reaction holds the streams its event had not yet
reached, and only later reactions to those wait; every other stream goes on. One waiting behind a reaction still being
retried counts no attempts and goes in the same pass that settles it. One behind a kept letter is kept behind it at
once, naming it ("waits behind dead letter #3"). Reactions from the same event never wait on each other, and a refusal
holds nothing back. A reactor added later, starting at the beginning of the log, catches up before the others go on.

What is being retried is shown only in the log, not by `--dead-letters` or a metric, and its reactor reads `current`. An
event with several reactions is retried whole: those applied are skipped, one its target refused is sent again. A reactor
that fails before naming a target (its own `React` throws) holds nothing.

Once the cause is mended, replay the dead letters through their reactor. Listing and dismissing run beside a live
writer, touching only its event log; a replay asks the running writer over HTTP:

```sh
dotnet run -- --dead-letters [--all]          # pending (with --all, resolved too), with what each holds
dotnet run -- --retry-dead-letter <id|all>    # the running writer replays them now, by event position, and answers
dotnet run -- --dismiss-dead-letter <id>      # marks one handled without a replay; it is kept, resolved
```

The replay route is `POST /api/cqrs/deadletters/{id}/retry` (or `/api/cqrs/deadletters/retry` for every pending
letter) on the writer's traffic port, open only to a service token whose account has the role `cqrs-operator`
(`--issue-token ops --role cqrs-operator`; not `operator`, which a model may use for a role of its own).
`--retry-dead-letter` reads that token from `DOTNETCQRS_OPERATOR_TOKEN`, never from an argument or a file, and the
writer's address from `DOTNETCQRS_WRITER_URL`, else the first address of `ASPNETCORE_URLS` (a wildcard host is read
as localhost), else the first port of `ASPNETCORE_HTTP_PORTS` (what .NET's container images set). A replay that applies, or that the target refuses, resolves the letter; one that still fails, or that
waits behind an earlier letter to the same stream still pending, records another attempt and keeps it. A letter
nothing on the writer can replay (an outbound caller's, or one whose reactor is gone) is left as it was, its cause
kept, and answered `notReplayed`. Each outcome is printed, and the command exits 1 while one still fails. An embedder of `ConsumerEngine` sets `DeadLetters` (the
event store) and `RetryFor`, and maps `MapDeadLetterReplay(engine, store)` on the writer; without `DeadLetters` a
failing reaction is retried every pass, for ever. A reactor consumer of its own asks `ReactionHolds.HeldAsync` before
each reaction and wraps a failure in `ReactionHolds.Hold`, as `ReactorConsumer` does.

A writer also keeps a **heartbeat**: one row beside the event log
(`writer_heartbeat`, never an event), upserted every `DOTNETCQRS_HEARTBEAT_INTERVAL_SECONDS`
(default `1`) with its node id and `CQRS_OPS_URL` (the ops port's address as other nodes reach it,
default `http://<hostname>:<ops port>`, or the `CQRS_OPS_BIND` address when that names one). A read
replica measures its lag from that row's age; once
it is older than `DOTNETCQRS_STALE_THRESHOLD_SECONDS` (default `5`) the replica asks the writer's
`/healthz` whether the writer is up (`ReplicationMonitor` in `DotnetCqrs.Host`).

### Running a reader

The same generated host runs as a **reader** with `DOTNETCQRS_ROLE=reader` (the default is
`writer`; anything else refuses to start). One writer and any number of readers make the
single-writer/multi-reader topology:

- **The event log is the writer's.** On SQLite the reader opens `DOTNETCQRS_EVENTS_PATH` read-only:
  the writer's `events.db` as it reaches this host, typically inside a LiteFS mount (see
  [cross-host replication](cross-host-replication.md); a writer can set the same variable to put its
  own `events.db` inside the mount). The file must already exist. On Postgres it reads
  `DOTNETCQRS_POSTGRES`, the writer's database.
- **Everything else is the reader's own**, in SQLite under its `data/` whichever backend the log is
  on: its read models, search indexes, and its consumers' checkpoints and dead letters
  (`checkpoints.db`). It runs every projection and search index, so its query routes answer from
  local data.
- **Side effects happen once, on the writer.** A reader runs no reactors and never destroys a
  key; it still empties its own reveal cache when a subject is erased.
- **Commands go to the writer.** With `DOTNETCQRS_WRITER_URL` (the writer's traffic port) a reader
  forwards each command there, with its `Authorization` and `Idempotency-Key`, where it is
  authenticated, decided and counted; a writer that can't be reached
  gives `502`, one that times out `504`. Without it every command is refused with `503`, counted
  on the reader as `unavailable`.
- **Health.** `/healthz` and `/readyz` say `role: reader`. The reader measures the writer's
  heartbeat (`replication_stale`, `replication_unknown`), requires the writer as a dependency
  (`writer` in `dependencies`, found through the heartbeat's `CQRS_OPS_URL`), and does not serve
  until its read models have caught up, however long that takes.

```sh
# the reader, beside a writer whose traffic port is writer-host:8080
DOTNETCQRS_ROLE=reader DOTNETCQRS_EVENTS_PATH=/litefs/events.db \
  DOTNETCQRS_WRITER_URL=http://writer-host:8080 dotnet run
```

## Checking a document's own scenarios automatically

You don't have to write demo code like the above by hand to check a
document's claims — `order-fulfillment.json` declares its own
given/when/then scenarios, and `ScenarioVerifier.VerifyAsync(doc, result, ...)`
runs every one of them against the generated code for you (compiling a
small fixed harness alongside it in memory and running it in-process,
against the dotnetcqrs the tool ships with, so no source checkout or
`dotnet build` is needed). From the command line, that's `dotnetcqrs-codegen verify`;
a generated host has the same check built in as `dotnet run -- --verify`.
After a small change, run only what it affects: `--slice <id>` runs one slice's
scenarios and `--scenario <id>` one scenario (either takes the exact name too),
on both commands. A name the document doesn't have is an error, never a run of
nothing. A host whose `Program.cs` was generated before this option passes
`ScenarioSelection.Parse(args[1..]).Apply(document)` to `VerifyAsync` to get it.

A message not worked out yet can stand in the document as a **question** (schema 6.5.0) wherever an event would start an
automation or build a read model. The generator leaves out each automation an open question starts, builds the read model
without it, and prints a warning naming both; the rest is generated and verified. Once answered, `replacedBy` names the
events that took its place, and naming the question anywhere is an error. `dotnetcqrs-codegen verify --release` fails
while one is open: an unfinished flow is stopped there, never in running code.

An automation can send its command once for every matching row of a read model (schema 6.5.0 `forEach`): "when a club
closes, end every membership of that club". `match` pairs a row's field with the trigger's, and `targetIdField` is then a
field of the row. The generated reactor (`IRowReactor`, `ForEachRows`) makes the rows from the events before the
trigger, by the read model's own rules, and never reads the read model, which lags. It is refused over a read model with
personal data, a hand-written projection or `rowsPerListItem`, and over a row field that is worked out (a toggle, count or
sum). A scenario of kind `automation` lists every command sent for its last given event; `verify` checks it. An
automation with only such scenarios may send a command another slice already defines, if its `resultEventIds` are that
slice's `eventIds`.

A condition can ask whether a text is usable in a web address (schema 6.5.0 `is: webName`, `is: notWebName`): 1 to 63
characters, `a` to `z`, `0` to `9` and `-`, no `-` first or last. An unset value is neither. It is refused over a field
that is not a text, and over personal data.

A link between two systems is tested in code only too, one end at a time, with
no server or carrier:

```sh
dotnetcqrs-codegen link send --input sender.json --architecture links.architecture.json \
    --out messages.json --edge member-becomes-borrower
dotnetcqrs-codegen link receive --input receiver.json --architecture links.architecture.json \
    --in messages.json --edge member-becomes-borrower
```

`send` runs the sender's scenarios that record the edge's event and writes each
event as the message it is published as. `receive` turns each message into the
edge's command, checks its values against the command's declared fields, and
decides it from the given events of each of the receiver's own `stateChange`
scenarios of that command: one of them must record the kinds of event its
scenario says. Without `--edge`, every edge at that end is checked. The file is
a JSON array of `edgeMessage`, which pocketcqrs's `schema link` reads and
writes too, so either end may be a pocketcqrs system. The command runs the
generated code; a host checks its own deciders from a test, passing
`LinkCheck.SendAsync` or `ReceiveAsync` the `VerifyAsync` call with its
`HostDeciders` (`LinkCheckTests.cs`).

`test/DotnetCqrs.Tests/Codegen/ScenarioVerifierTests.cs` is a full worked
call site. It's how the `status`-column gap above was originally found:
the document's own view scenario expects `"status": "placed"`, the verifier
runs it against the real generated projection, and reports the mismatch
instead of a passing test lying to you.

What a command scenario's events carry is compared too (0.56.0): each field a
`then` event names must equal what the generated decider wrote, a field named
`null` must be unset (left out, or null), and a field it does not name is not
compared, so a scenario stating data the code never writes fails ("OrderPlaced:
orderId expected "order-1", got nothing"). Before 0.56.0 only a host's own
deciders were compared so; the generated code was checked by event type alone.
To say which of the two, name the field in `unset` beside `data` (schema 6.10.0,
dotnetcqrs 0.70.0): `"unset": {"left": "cleared"}` when the event names it as
`null`, `"leftOut"` when it does not mention it. The same goes on a command an
automation sends.
A view scenario's given events go on their own streams, the value of their
aggregate's id field (0.56.0), so a read model keyed by stream that needs a
`rowKeyField` fails its scenarios; before, each event's stream was the read
model's own key, which hid that. pocketcqrs's verify does both since v0.38.0.

`rowKeyField` may list several fields (schema 6.7.0) that name a row together,
such as a member and a book, so that what one member does never reaches
another's row. The read model marks a field of its own with `idAttribute` to
hold the key: the values joined by `:` in the order listed (`%` written `%25`,
`:` written `%3A`). No event may carry a field of that name, each part must be
required plain text, and the read model may have no `count`, `sum` or `groupBy`,
which find a row by one field.

Rows named by something that leaves out the id of the event's own stream are
shared: a second record carrying the same value writes over the first one's
row. The read model says why that is right in `rowsSharedBecause` (schema
6.10.0, dotnetcqrs 0.70.0). The generator refuses a document of 6.10.0 or later
that says nothing, and warns for an earlier one. It refuses a reason nothing
needs, too.

A read model whose table has rows can't change its key: the host refuses to
start, naming both keys, and touches nothing. Give it a new name, and it is
filled from the events. A table with no rows is made again with the new key.

Scenarios state personal data in plaintext. The verifier encrypts it on the
way in and reveals it on the way out, using `InMemoryKmsClient`, so a view
scenario is compared with what a caller would actually see. No facade is
needed to verify.

Checked against the generated code (`dotnetcqrs-codegen verify`), a command
scenario runs the generated `CommandAuthorization` before the decider, as the
gateway does, over the read models it reads (a
`requiredOwnership.via`, a `scope`), built from the scenario's given events.
A scope that refuses the scenario's `when.actor` refuses the command, with the
scope's `message` (schema 4.0.0) when it declares one; the gateway's 403
carries the same message. A scenario may also name the role its actor holds
(`when.role`, schema 4.1.0): the role declarations (`requiredRole`,
`fieldGatedRole`) must admit it, refusing with "not authorized" otherwise, and
a `requiredOwnership.via` or `scope` whose `bypassRoles` name it is skipped.
Without a role, the actor holds the command's required roles and none of its
bypass roles.

A `stateChange` scenario whose `then.events` is empty (schema 6.2.0) is an
assertion too: it passes, as "accepted, nothing recorded", only when the
command is accepted and records no events, so a forgotten event or a refusal
fails it. A `then` with no `events` at all is refused by the schema. It is the
scenario of an outcome whose `eventIds` is empty: a message that means nothing
to its receiver is accepted this way rather than refused.

An automation scenario runs on the stream its trigger names (schema 5.0.0):
every automation started by an event has `targetIdField`, a field of each
trigger event whose value is the id of the stream its command acts on, and
the command declares that field with `idAttribute: true`. The generated
reactor sends to that stream and nowhere else (it used to derive the id from
the trigger's own stream, which could never reach an existing stream named by
a field, such as a customer's from a payment's `customerId`). A scenario
whose command carries another value for the field fails, as does one that
shows no trigger event: before, such a scenario passed with its command going
to the wrong stream. The generator refuses an automation without the field,
or whose field a trigger event or the command lacks, and (0.41.0) one whose
trigger and command declare a field of one name with different types: the
reaction copies fields by name, and no scenario would show the mismatch.

**The boundary (schema 6.0.0, 0.42.0).** A document names messages, never
their sources, so the parts that cross the edge are read and only their model
is generated. A `stateChange` slice started by an ingress (`ingressId`)
generates its command; the ingress generates nothing (how its message arrives
is surface tooling's). One with neither a screen nor an ingress (schema 6.1.0,
0.44.0) is sent by another of your systems over a coordinating document's
edge: its command must be `public`, is generated like any other, and the
report names it. An automation with a delay generates its command, and
one with an effect its answer and give-up commands, but no reaction: firing
them is their source's. The answer and the give-up may each begin the stream
(0.43.0: several commands may), and whichever comes first does: the other is
refused as "already exists", so a call has exactly one outcome. An output
generates nothing; the
generator checks each field it says leaves is on its trigger events. Each is
named in the report.

**A system's edges (0.45.0).** Given a coordinating document (eventmodelschema's
`architecture.schema.json`, 0.2.0) and this document's system in it,
`generate` and `verify` also read its edges: `--architecture
model/landing-pages.architecture.json --system commerce`. `generate` writes
`Edges.g.cs`, two tables, `Generated.SystemEdgeTables.In` (the internal edges
into this system) and `.Out` (the public events it publishes, with the fields
each event's public marker lists, schema 6.2.0, or else only the fields some
edge maps). An edge reading a field its event's marker does not list is
refused, as is a personal field in the list; a listed field the event does
not declare is refused by the mapping, so the system's own document says what
leaves it. `DotnetCqrs.Edges` is what they mean: `Edges.Publish`
makes an `EdgeMessage` of an event, `EdgeIn.Translate` the command it becomes.
Each edge's `examples` run against that code, and one that fails refuses the
run. pocketcqrs (v0.28.0) writes the same tables and reads and sends the same
message, so a system on either runtime can be on either end of an edge. No
carrier is named in the document or the generated code. A document's
`expects` (schema 6.2.0), what its system relies on from others, is read and
generates nothing: an expected event is never this system's own. The mapping
refuses `expects` naming the document's own id.

**A target id of several fields, and derived fields (0.56.0, coordinating
document 0.4.0).** An edge's `targetId` may list several of the source event's
fields: the stream id is their values, each with `%` written `%25` and `:`
written `%3A`, joined by `:` (`Edges.JoinTarget`, as pocketcqrs and
eventmodelschema's checker join), so two sets of values never make one id; one
field stays its value, unescaped. `"derived": { "usageId": "targetId",
"statement": "sequence" }` puts the target id the edge makes (a string field),
or the source event's position in its own stream (an integer field), into the
command. `EdgeMessage.Sequence` carries that position (`Event.Sequence`, never
the store's `Position`), and `Edges.Publish` fills it. A message without one,
on an edge deriving it, is not translated: `EdgeIn.Translate` throws
`EdgeSequenceMissingException`, and the NATS ingest keeps the message as a dead
letter, never sending the command without it. An edge using neither is
generated as before, and a table generated by an older release still compiles.

**A system in several coordinating documents (0.53.0).** `--architecture` is
repeatable: a system linked in more than one view gets its edges from all of
them (`ArchitectureEdges.ForViews`), the edges in, the events published (their
fields together) and every example. `--system` is given once for all, once per
document in order, or left out, when the system in each is the one that is this
document (by its release's id, or its path). Two views giving one edge id
different ends or translations are refused, naming the edge and both views, as
eventmodelschema's checker refuses them; pocketcqrs v0.34.0 reads them the same.

**A message names its sender by its document id (0.52.0, coordinating
document 0.3.1).** `SystemEdgeTables.System` and each `Out` entry's system are
this document's `id`, never the name a view gives it, and each `In` entry's
sender is the sender's document id, read from its document or its release. A
system the view names by release generates too, when the document given is the
one whose `id` the release names; an edge from a placeholder is refused, since
it has no id yet. This is a change on the wire where a view named a system
otherwise: regenerate both ends and deploy them together, since the carrier
names the sender's stream by it. **With no coordinating document**, `generate`
writes `Edges.g.cs` when some public event's marker lists its fields: those
events with exactly those fields, and no edges in, so a sender is built from
its own document alone. An event whose marker lists nothing publishes nothing
then. **Since 0.52.1** the same holds with a coordinating document: every event
whose marker lists its fields is in `Out`, whether or not an edge in that
document starts from it, since a link in another view may read it.

**Carrying an edge over NATS (0.46.0).** `JamesTryand.DotnetCqrs.Edges.Nats`
carries the tables over NATS JetStream, wire-compatible with
pocketcqrs-extensions' `federation` (the same subjects, stream, durable consumer
and command ids), so a dotnetcqrs system and a pocketcqrs one share an edge either
way. The host wires it by hand, from its own configuration, never from the
document: the carrier is a source, surface tooling's to configure.

```csharp
var js = new NatsJSContext(EdgesNatsConnection.Open(url, user, password, "my-system"));
// the sending side: a consumer of its own log
var publisher = new EdgePublisher(js, "personal-data", Generated.SystemEdgeTables.Out);
engine.Register(publisher);
_ = publisher.EnsureStreamUntilAsync(TimeSpan.FromSeconds(2), Console.WriteLine, stopping);
// the receiving side: one ingest per peer, its dead letters in the host's own store
foreach (var peer in Generated.SystemEdgeTables.In.Select(e => e.FromSystem).Distinct())
    _ = new EdgeIngest(js, peer, Generated.SystemEdgeTables.In.Where(e => e.FromSystem == peer).ToList(),
        registry, deadLetterStore).RunAsync(stopping);
```

The publisher waits for the server's acknowledgement before its checkpoint moves,
and publishes again under the event's id after a crash (the stream drops the
duplicate). The ingest applies a message and then acknowledges it, with a command
id from the message and the edge, so a redelivery is skipped. A refusal by the
decider is acknowledged (the domain's answer), except one because what the command
needs does not exist yet (0.64.0: a refund that arrives before its sale). That one, a
conflict, or a failure around the decision is redelivered after a pause and
dead-lettered once its deliveries are used up, and an aggregate the system does not
have is dead-lettered. A message whose dead letter could not be written stays with the
carrier and is offered again (0.64.0).
**Since 0.47.0** a newer version of an event the system has edges for than any of
them names is held (offered again after `EdgeRetry.Hold`, 30 s by default) until
a receiver that names it reads it, then applied once; the deliveries it spent
held do not count against the retry budget. So a version change can deploy its
sender first. An older version, or an event no edge names, is skipped: keep the
old version's edge in the coordinating document while a version changes, or a
receiver deployed first skips what the old sender still sends. Both start while
the carrier is down and carry once it is back.
Tested against a real `nats-server` (`DOTNETCQRS_NATS_SERVER`), including kill
tests that fail against a publisher that does not wait and an ingest that
acknowledges first.
The value has to be on the event: a command sent directly puts its stream's id
in its body too (`orderId` in `PlaceOrder`'s), or the reaction has no target
and is dropped, and logged.

A host that verifies against its own deciders (`ScenarioVerifier.VerifyAsync(doc,
mapped, new HostDeciders(register))`) runs the same check when it hands over its
generated authorization: `Authorization = Generated.CommandAuthorization.ActorRefusalAsync`.
The read models it reads are built by the host's own projections (those named in
`HostDeciders.Projections`, else the generated ones in the host's assembly).
Without it, a scenario whose command's authorization reads read models, or
whose role the command's role declarations would check, fails, saying so,
rather than passing a command the gateway would refuse.

In a command scenario, a given event's `stream` (schema 6.6.0) is the stream it was
recorded on, when that is not the command's own: a year that this one continues,
say. One that closes its stream leaves its state on the stream it names, as its
command would have (see [a stream that would never end](concepts.md#a-stream-that-would-never-end)).

The generated host enforces the same declarations at its gateway with nothing
to wire. When the document declares any command permission, `generate --host`
writes `Program.cs` to pass `Generated.CommandAuthorization.AuthorizeAsync` to
`MapCqrsGateway(authorize: ...)`, reading the caller's role from the claim
named by `Cqrs:RoleClaim` (default `role`) and their own subject id from
`Cqrs:SubjectClaim` (default `oid`, then the token's subject; a service account is
always its name). That id is the event's `actor` too, so an owner is the same
person to a read model's rows and to an aggregate that knows its owner
(`requiredOwnership.stateField`). A token without the claim you name owns
nothing. The id is in your events for good: settle the claim before real people
sign in, and pick one that names the person, never the application (`azp`). For
Entra ID set `JwtBearerOptions.MapInboundClaims = false`, so that `oid` is found:
its `sub` differs from application to application.

The gateway also refuses (`400`, nothing recorded) a request the document does not describe: a field neither
marked `optional` nor left out by a scenario that is accepted is absent or `null`, or the `idAttribute`
field is not the id in the address.
`generate --host` writes the table (`Generated.CommandRequests`) and passes it to
`MapCqrsGateway(requests: ...)`. It holds for every caller, and is checked after `authorize` and after an
`Idempotency-Key`'s saved answer. What the host sends itself (a reaction, a link, a call out's answer) is not
checked; what a `GatewayFollowUpDispatcher` in another program sends is, and one refused is kept there as a
dead letter. A hand-written route is not either, and can call `Generated.CommandRequests.All.Refusal(...)`.
**Upgrading from before 0.66.0:** first look for a caller that leaves out a field the document does not call
`optional`, and mark it or send it. A `Program.cs` generated earlier checks nothing until it is generated again
or passes `requests:` itself.

**Upgrading from before 0.63.0:** the actor was the application for a person
whose token has an `azp` (or `appid`) and no `oid` that is found. It is the person
now, so what was recorded under the application's id is nobody's: its owners get
`403`. Service accounts, and Entra ID with `MapInboundClaims = false`, keep their
ids. A `Program.cs` generated earlier keeps its own wiring: generate again, or
pass `resolveActor` as the new one does.

A command that
declares nothing is allowed to any service account, and a document that
declares nothing generates no authorization hook at all. The policy is found whatever
the case of the request's aggregate and command. The `dataSubject` aggregate
keeps the refusal it has with no hook: who may erase whom is the host's own
delegate. The caller's role is its service token's (see
[who may send commands](#who-may-send-commands-service-tokens)): a token whose
role a command's declarations refuse gets `403`. Replace the line to resolve
roles some other way.

## Where next

- [Concepts](concepts.md) — the vocabulary this tutorial assumes (decider,
  aggregate, projection, reactor, crypto-shredding).
- [Getting started](getting-started.md) — the same domain shape, hand-written
  and running over HTTP.
- `src/DotnetCqrs.Codegen/` — `DocumentLoader`, `DocumentMapper`,
  `CSharpGenerator`, `HostProjectGenerator`, `ScenarioVerifier`, if you want to
  go past what this tutorial called.
- `src/DotnetCqrs.Crypto/` — `Pii<T>`, `KmsClient`, the reveal buffer and
  cache, and the data-subject lifecycle.
- [`eventmodelschema`](https://github.com/jamestryand/eventmodelschema) — the
  schema itself, for writing your own documents.
