using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using DotnetCqrs.Deciders;
using DotnetCqrs.Edges;
using DotnetCqrs.Edges.Nats;
using DotnetCqrs.EventStore;
using Json.Schema;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;

namespace DotnetCqrs.Tests.Edges;

/// <summary>
/// The NATS carrier for a system's internal edges (<c>DotnetCqrs.Edges.Nats</c>) against a real JetStream
/// <c>nats-server</c>: what leaves is the coordinating document's <c>edgeMessage</c> with only the mapped fields, a
/// message as pocketcqrs-extensions' federation writes it is read, a redelivery is applied once, each outcome is the
/// one federation gives, and a receiver started while the carrier is down receives once it is up. Runs when
/// <c>DOTNETCQRS_NATS_SERVER</c> names a <c>nats-server</c> binary; skipped otherwise, like the telemetry tests.
/// </summary>
public class EdgesNatsTests
{
    private static string? Server => Environment.GetEnvironmentVariable("DOTNETCQRS_NATS_SERVER") is { Length: > 0 } p && File.Exists(p) ? p : null;

    // the landing-pages edge, by hand: personal data's contact-captured v2 starts commerce's lead
    private static readonly EdgeOut Out = new("ContactCaptured", "personal-data", "contact-captured", 2, ["contactId", "siteId", "utmSource"]);

    private static readonly EdgeIn In = new("contact-starts-lead", "personal-data", "contact-captured", 2, "lead", "StartLead", "contactId",
        new Dictionary<string, string> { ["leadId"] = "contactId", ["siteId"] = "siteId", ["utmSource"] = "utmSource" });

    private static Decider<bool> LeadDecider() => new()
    {
        InitialState = () => false,
        Decide = (started, command) => command.Name switch
        {
            "StartLead" when started => throw new InvalidOperationException("lead already exists"),
            "StartLead" => [new NewEvent("LeadStarted", command.Payload)],
            _ => throw new InvalidOperationException($"unknown command {command.Name}"),
        },
        Evolve = (started, ev) => started || ev.Type == "LeadStarted",
    };

    // a decider that appends on every StartLead: only the command id can keep a redelivery from applying twice
    private static Decider<int> CountingLeadDecider() => new()
    {
        InitialState = () => 0,
        Decide = (_, command) => [new NewEvent("LeadStarted", command.Payload)],
        Evolve = (n, _) => n + 1,
    };

    // ready once JetStream itself answers, not just the port: under load the gap is seconds (as federation's natsReady)
    internal static void WaitForJetStream(string url)
    {
        var until = DateTime.UtcNow.AddSeconds(30);
        while (true)
        {
            try
            {
                using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                var nats = new NatsConnection(new NatsOpts { Url = url });
                try { new NatsJSContext(nats).GetAccountInfoAsync(cts.Token).AsTask().GetAwaiter().GetResult(); return; }
                finally { nats.DisposeAsync().AsTask().GetAwaiter().GetResult(); }
            }
            catch (Exception) when (DateTime.UtcNow < until) { Thread.Sleep(100); }
        }
    }

    private sealed class NatsServer : IDisposable
    {
        private Process? _process;
        private readonly string _store = Path.Combine(Path.GetTempPath(), "edges-nats-" + Guid.NewGuid().ToString("N"));
        public int Port { get; } = FreePort();
        public string Url => $"nats://127.0.0.1:{Port}";

        public void Start()
        {
            _process = Process.Start(new ProcessStartInfo(Server!, ["-js", "-sd", _store, "-a", "127.0.0.1", "-p", Port.ToString()])
            {
                RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false,
            })!;
            _process.OutputDataReceived += (_, _) => { };
            _process.ErrorDataReceived += (_, _) => { };
            _process.BeginOutputReadLine();
            _process.BeginErrorReadLine();
            var until = DateTime.UtcNow.AddSeconds(15);
            while (DateTime.UtcNow < until)
            {
                try { using var c = new TcpClient(); c.Connect(IPAddress.Loopback, Port); EdgesNatsTests.WaitForJetStream(Url); return; }
                catch (SocketException) { Thread.Sleep(50); }
            }
            throw new TimeoutException("nats-server did not start");
        }

        public void Dispose()
        {
            if (_process is { HasExited: false }) { _process.Kill(); _process.WaitForExit(5000); }
            try { Directory.Delete(_store, true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
        }

        private static int FreePort()
        {
            var l = new TcpListener(IPAddress.Loopback, 0);
            l.Start();
            var port = ((IPEndPoint)l.LocalEndpoint).Port;
            l.Stop();
            return port;
        }
    }

    private static async Task<Event> CaptureAsync(SqliteEventStore store, string contactId, string? correlationId = null)
    {
        var data = new JsonObject
        {
            ["contactId"] = contactId, ["siteId"] = "s1", ["email"] = "person@example.test", ["utmSource"] = "newsletter",
        }.ToJsonString();
        var meta = correlationId is null ? "{}" : new JsonObject { ["correlationId"] = correlationId }.ToJsonString();
        await store.AppendAsync("contact", contactId, 0, [new NewEvent("ContactCaptured", data, meta)]);
        return (await store.LoadStreamAsync("contact", contactId))[0];
    }

    private static async Task<IReadOnlyList<byte[]>> StoredAsync(INatsJSContext js, string system)
    {
        var stream = await js.GetStreamAsync(EdgesNats.StreamName(system));
        var found = new List<byte[]>();
        for (ulong seq = 1; seq <= stream.Info.State.LastSeq; seq++)
        {
            var m = await stream.GetAsync(new StreamMsgGetRequest { Seq = seq });
            found.Add(m.Message.Data.ToArray());
        }
        return found;
    }

    private static async Task<IReadOnlyList<Event>> EventuallyAsync(SqliteEventStore store, string aggregate, string id, int want, int seconds = 20)
    {
        var until = DateTime.UtcNow.AddSeconds(seconds);
        IReadOnlyList<Event> stream = [];
        while (DateTime.UtcNow < until)
        {
            stream = await store.LoadStreamAsync(aggregate, id);
            if (stream.Count >= want) return stream;
            await Task.Delay(100);
        }
        return stream;
    }

    private static EdgeIn InAt(int version) => In with { FromVersion = version };

    private static async Task<NatsJSContext> StreamAsync(NatsConnection nats)
    {
        var js = new NatsJSContext(nats);
        await js.CreateOrUpdateStreamAsync(new StreamConfig(EdgesNats.StreamName("personal-data"), [EdgesNats.SubscribeSubject("personal-data")]));
        return js;
    }

    private static Task SendVersionAsync(INatsJSContext js, string id, int version) =>
        js.PublishAsync(EdgesNats.PublishSubject("personal-data", "contact", id),
            Encoding.UTF8.GetBytes(new JsonObject { ["id"] = id, ["system"] = "personal-data", ["event"] = "contact-captured", ["version"] = version, ["data"] = new JsonObject { ["contactId"] = id } }.ToJsonString()),
            headers: new NatsHeaders { ["Nats-Msg-Id"] = id }).AsTask();

    // Its sender deployed first: a newer version than the receiver names is held, not skipped, while sixty held
    // messages do not stop one of the version it names; once the receiver names the new version, each held message
    // is applied, once.
    [SkippableFact]
    public async Task A_newer_version_is_held_until_a_receiver_names_it_and_does_not_block_others()
    {
        Skip.If(Server is null, "DOTNETCQRS_NATS_SERVER is not set");
        using var server = new NatsServer();
        server.Start();
        await using var nats = new NatsConnection(new NatsOpts { Url = server.Url });
        var js = await StreamAsync(nats);
        for (var i = 0; i < 60; i++) await SendVersionAsync(js, $"new-{i}", 3);
        await SendVersionAsync(js, "known", 2);

        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var registry = new DeciderRegistry(store);
        registry.Register("lead", CountingLeadDecider());
        var log = new List<string>();
        var retry = new EdgeRetry(Hold: TimeSpan.FromMilliseconds(300));
        using (var stop = new CancellationTokenSource())
        {
            var run = new EdgeIngest(js, "personal-data", [InAt(2)], registry, store, retry, l => { lock (log) log.Add(l); }).RunAsync(stop.Token);
            Assert.Single(await EventuallyAsync(store, "lead", "known", 1)); // not stuck behind the held ones
            await Task.Delay(1500); // each held message offered again several times meanwhile
            stop.Cancel();
            await run;
        }
        Assert.Empty(await store.LoadStreamAsync("lead", "new-0"));
        Assert.Empty(await store.ListDeadLettersAsync());
        lock (log) Assert.Equal(60, log.Count(l => l.Contains("held until one names it"))); // the first delivery only

        using (var stop = new CancellationTokenSource())
        {
            // the receiver upgraded: its edge names version 3
            var run = new EdgeIngest(js, "personal-data", [InAt(3)], registry, store, retry).RunAsync(stop.Token);
            // a message delivered to the stopped receiver and not yet answered comes back only after JetStream's ack
            // wait (30 s by default): a delay, not a loss, so these waits are longer
            for (var i = 0; i < 60; i++) Assert.Single(await EventuallyAsync(store, "lead", $"new-{i}", 1, 45));
            await Task.Delay(1000);
            stop.Cancel();
            await run;
        }
        for (var i = 0; i < 60; i++) Assert.Single(await store.LoadStreamAsync("lead", $"new-{i}"));
        Assert.Empty(await store.ListDeadLettersAsync());
    }

    // A message that arrived before what it needs (a refund before its sale) is offered again, and applied once that is
    // there; one that never finds it is kept as a dead letter. Any other refusal is the domain's answer, and finished.
    [SkippableFact]
    public async Task A_message_for_something_not_there_yet_is_tried_again_then_kept()
    {
        Skip.If(Server is null, "DOTNETCQRS_NATS_SERVER is not set");
        using var server = new NatsServer();
        server.Start();
        await using var nats = new NatsConnection(new NatsOpts { Url = server.Url });
        var js = await StreamAsync(nats);
        foreach (var id in new[] { "early", "orphan", "refused" }) await SendVersionAsync(js, id, 2);
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var tries = new System.Collections.Concurrent.ConcurrentDictionary<string, int>();
        var registry = new DeciderRegistry(store);
        registry.Register("lead", new Decider<int>
        {
            InitialState = () => 0,
            Decide = (_, c) =>
            {
                var id = JsonNode.Parse(c.Payload)!["leadId"]!.GetValue<string>();
                var nth = tries.AddOrUpdate(id, 1, (_, n) => n + 1);
                return id switch
                {
                    "refused" => throw new InvalidOperationException("a rating is at least 1"),
                    "early" when nth == 3 => [new NewEvent("LeadStarted", c.Payload)],
                    _ => throw new DoesNotExistException("lead does not exist"),
                };
            },
            Evolve = (n, _) => n + 1,
        });
        using var stop = new CancellationTokenSource();
        var run = new EdgeIngest(js, "personal-data", [InAt(2)], registry, store, new EdgeRetry(MaxAttempts: 4, Backoff: TimeSpan.FromMilliseconds(100))).RunAsync(stop.Token);
        Assert.Single(await EventuallyAsync(store, "lead", "early", 1));
        for (var i = 0; i < 100 && (await store.ListDeadLettersAsync()).Count == 0; i++) await Task.Delay(100);
        await Task.Delay(500); // and nothing more comes of any of them
        stop.Cancel();
        await run;
        var letter = Assert.Single(await store.ListDeadLettersAsync());
        Assert.Equal("orphan", letter.Event.Id);
        Assert.Contains("lead does not exist", letter.Error);
        Assert.Equal((3, 4, 1), (tries["early"], tries["orphan"], tries["refused"]));
    }

    private sealed class LettersFailOnce(IDeadLetterStore inner) : IDeadLetterStore
    {
        private int _left = 1;
        public Task AddDeadLetterAsync(string consumer, Event ev, string error, CancellationToken ct = default) =>
            Interlocked.Decrement(ref _left) >= 0 ? throw new IOException("database unreachable") : inner.AddDeadLetterAsync(consumer, ev, error, ct);
        public Task<IReadOnlyList<DeadLetter>> ListDeadLettersAsync(bool includeResolved = false, CancellationToken ct = default) => inner.ListDeadLettersAsync(includeResolved, ct);
        public Task ResolveDeadLetterAsync(long id, CancellationToken ct = default) => inner.ResolveDeadLetterAsync(id, ct);
    }

    // A dead letter that could not be written leaves the message with the carrier: it was acknowledged, and gone.
    // Of a message on two edges, only what is not finished is tried again.
    [SkippableFact]
    public async Task A_message_is_not_let_go_until_its_dead_letter_is_written()
    {
        Skip.If(Server is null, "DOTNETCQRS_NATS_SERVER is not set");
        using var server = new NatsServer();
        server.Start();
        await using var nats = new NatsConnection(new NatsOpts { Url = server.Url });
        var js = await StreamAsync(nats);
        await SendVersionAsync(js, "c-1", 2);
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var refusals = 0;
        var registry = new DeciderRegistry(store);
        registry.Register("lead", new Decider<int>
        {
            InitialState = () => 0,
            Decide = (_, _) => { Interlocked.Increment(ref refusals); throw new InvalidOperationException("refused"); },
            Evolve = (n, _) => n,
        });
        using var stop = new CancellationTokenSource();
        var run = new EdgeIngest(js, "personal-data", [InAt(2), InAt(2) with { Id = "to-nowhere", Aggregate = "nowhere" }], registry,
            new LettersFailOnce(store), new EdgeRetry(Backoff: TimeSpan.FromMilliseconds(100))).RunAsync(stop.Token);
        for (var i = 0; i < 100 && (await store.ListDeadLettersAsync()).Count == 0; i++) await Task.Delay(100);
        await Task.Delay(500);
        stop.Cancel();
        await run;
        Assert.Equal("c-1", Assert.Single(await store.ListDeadLettersAsync()).Event.Id);
        Assert.Equal(1, refusals);
    }

    // The deliveries a message spent held do not count against the retry budget: held many times, then failing once
    // when it can first be applied, it is retried, not dead-lettered at once.
    [SkippableFact]
    public async Task Deliveries_spent_held_do_not_use_up_the_retry_budget()
    {
        Skip.If(Server is null, "DOTNETCQRS_NATS_SERVER is not set");
        using var server = new NatsServer();
        server.Start();
        await using var nats = new NatsConnection(new NatsOpts { Url = server.Url });
        var js = await StreamAsync(nats);
        await SendVersionAsync(js, "late", 3);
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var retry = new EdgeRetry(MaxAttempts: 3, Backoff: TimeSpan.FromMilliseconds(200), Hold: TimeSpan.FromMilliseconds(100));

        var held = new DeciderRegistry(store);
        held.Register("lead", CountingLeadDecider());
        using (var stop = new CancellationTokenSource())
        {
            var run = new EdgeIngest(js, "personal-data", [InAt(2)], held, store, retry).RunAsync(stop.Token);
            await Task.Delay(1500); // held about ten times
            stop.Cancel();
            await run;
        }

        // the first try once it can be applied fails around the decision (not a refusal), then succeeds
        var failures = 1;
        var registry = new DeciderRegistry(store);
        registry.Register("lead", new Decider<int>
        {
            InitialState = () => Interlocked.Decrement(ref failures) >= 0 ? throw new IOException("store unreachable") : 0,
            Decide = (_, c) => [new NewEvent("LeadStarted", c.Payload)],
            Evolve = (n, _) => n + 1,
        });
        using (var stop = new CancellationTokenSource())
        {
            var run = new EdgeIngest(js, "personal-data", [InAt(3)], registry, store, retry).RunAsync(stop.Token);
            Assert.Single(await EventuallyAsync(store, "lead", "late", 1, 45)); // after the stopped one: up to the 30 s ack wait
            stop.Cancel();
            await run;
        }
        Assert.Empty(await store.ListDeadLettersAsync());
    }

    [SkippableFact]
    public async Task What_leaves_is_one_edgeMessage_per_event_with_only_the_mapped_fields()
    {
        Skip.If(Server is null, "DOTNETCQRS_NATS_SERVER is not set");
        using var server = new NatsServer();
        server.Start();
        await using var nats = new NatsConnection(new NatsOpts { Url = server.Url });
        var js = new NatsJSContext(nats);
        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var publisher = new EdgePublisher(js, "personal-data", [Out]);
        await publisher.EnsureStreamAsync(CancellationToken.None);

        var ev = await CaptureAsync(store, "c-1", "corr-1");
        await publisher.ApplyAsync(ev, CancellationToken.None);
        await publisher.ApplyAsync(ev, CancellationToken.None); // a redelivery after a crash before the checkpoint

        var stored = await StoredAsync(js, "personal-data");
        Assert.Single(stored);
        using var doc = JsonDocument.Parse(stored[0]);
        var schema = JsonSchema.FromText(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Edges", "edgeMessage.schema.json")));
        Assert.True(schema.Evaluate(doc.RootElement).IsValid, Encoding.UTF8.GetString(stored[0]));
        Assert.Equal(["id", "system", "event", "version", "data", "correlationId", "sequence"],
            doc.RootElement.EnumerateObject().Select(p => p.Name));
        // the source event's position in its own stream (coordinating document 0.4.0), never the store's
        Assert.Equal(ev.Sequence, doc.RootElement.GetProperty("sequence").GetInt64());
        Assert.Equal(1, ev.Sequence);
        Assert.Equal(["contactId", "siteId", "utmSource"], doc.RootElement.GetProperty("data").EnumerateObject().Select(p => p.Name));
        Assert.Equal(ev.Id, doc.RootElement.GetProperty("id").GetString());
        Assert.Equal("corr-1", doc.RootElement.GetProperty("correlationId").GetString());
    }

    [SkippableFact]
    public async Task A_message_as_federation_writes_it_starts_the_lead_once_however_often_it_is_delivered()
    {
        Skip.If(Server is null, "DOTNETCQRS_NATS_SERVER is not set");
        using var server = new NatsServer();
        server.Start();
        await using var nats = new NatsConnection(new NatsOpts { Url = server.Url });
        var js = new NatsJSContext(nats);
        await js.CreateOrUpdateStreamAsync(new StreamConfig(EdgesNats.StreamName("personal-data"), [EdgesNats.SubscribeSubject("personal-data")]));
        // exactly the bytes Go's json.Marshal of edges.Message writes (fields in struct order, data keys sorted)
        var goBytes = Encoding.UTF8.GetBytes(
            """{"id":"ev-1","system":"personal-data","event":"contact-captured","version":2,"data":{"contactId":"c-9","siteId":"s1","utmSource":"newsletter"},"correlationId":"corr-9"}""");
        // the same message stored twice, as a publisher that lost its acknowledgement and outlived the dedup window
        // would leave it: the receiver's command id, not the carrier and not the decider (which here accepts a
        // repeat), keeps the lead to one
        await js.PublishAsync(EdgesNats.PublishSubject("personal-data", "contact", "c-9"), goBytes, headers: new NatsHeaders { ["Nats-Msg-Id"] = "a" });
        await js.PublishAsync(EdgesNats.PublishSubject("personal-data", "contact", "c-9"), goBytes, headers: new NatsHeaders { ["Nats-Msg-Id"] = "b" });

        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var registry = new DeciderRegistry(store);
        registry.Register("lead", CountingLeadDecider());
        using var stop = new CancellationTokenSource();
        var ingest = new EdgeIngest(js, "personal-data", [In], registry, store);
        var run = ingest.RunAsync(stop.Token);

        var lead = await EventuallyAsync(store, "lead", "c-9", 1);
        await Task.Delay(1000); // the second delivery is handled by now
        stop.Cancel();
        await run;

        lead = await store.LoadStreamAsync("lead", "c-9");
        Assert.Single(lead);
        var payload = JsonNode.Parse(lead[0].Data)!;
        Assert.Equal("c-9", (string?)payload["leadId"]);
        Assert.Equal("newsletter", (string?)payload["utmSource"]);
        var meta = JsonNode.Parse(lead[0].Metadata)!;
        Assert.Equal(EdgesNats.CommandId("personal-data", "ev-1", "contact-starts-lead"), (string?)meta["commandId"]);
        Assert.Equal("corr-9", (string?)meta["correlationId"]);
        Assert.Empty(await store.ListDeadLettersAsync());
    }

    [SkippableFact]
    public async Task Each_outcome_is_the_one_federation_gives()
    {
        Skip.If(Server is null, "DOTNETCQRS_NATS_SERVER is not set");
        using var server = new NatsServer();
        server.Start();
        await using var nats = new NatsConnection(new NatsOpts { Url = server.Url });
        var js = new NatsJSContext(nats);
        await js.CreateOrUpdateStreamAsync(new StreamConfig(EdgesNats.StreamName("personal-data"), [EdgesNats.SubscribeSubject("personal-data")]));
        async Task Send(string id, string json) =>
            await js.PublishAsync(EdgesNats.PublishSubject("personal-data", "contact", id), Encoding.UTF8.GetBytes(json),
                headers: new NatsHeaders { ["Nats-Msg-Id"] = id });

        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var registry = new DeciderRegistry(store);
        registry.Register("lead", LeadDecider());
        await registry.HandleAsync("lead", "c-refused", new Command("StartLead", "{}")); // already started, by hand

        var toNowhere = In with { Id = "to-nowhere", Aggregate = "nowhere" };
        await Send("v1", """{"id":"v1","system":"personal-data","event":"contact-captured","version":1,"data":{"contactId":"c-v1"}}""");
        await Send("refused", """{"id":"refused","system":"personal-data","event":"contact-captured","version":2,"data":{"contactId":"c-refused"}}""");
        await Send("no-target", """{"id":"no-target","system":"personal-data","event":"contact-captured","version":2,"data":{"siteId":"s1"}}""");
        await Send("junk", "not json");
        await Send("ok", """{"id":"ok","system":"personal-data","event":"contact-captured","version":2,"data":{"contactId":"c-ok"}}""");

        using var stop = new CancellationTokenSource();
        var log = new List<string>();
        var ingest = new EdgeIngest(js, "personal-data", [In, toNowhere], registry, store, log: l => { lock (log) log.Add(l); });
        var run = ingest.RunAsync(stop.Token);
        await EventuallyAsync(store, "lead", "c-ok", 1);
        await Task.Delay(1000);
        stop.Cancel();
        await run;

        // a version no edge names: skipped, not a dead letter, no lead
        Assert.Empty(await store.LoadStreamAsync("lead", "c-v1"));
        // a refusal: the domain's answer, acknowledged, nothing more appended
        Assert.Single(await store.LoadStreamAsync("lead", "c-refused"));
        Assert.Single(await store.LoadStreamAsync("lead", "c-ok"));
        var letters = await store.ListDeadLettersAsync();
        // an aggregate this system does not have, once per message on that edge (ok, refused); and the junk message
        Assert.Equal(3, letters.Count);
        Assert.Equal(2, letters.Count(l => l.Error.StartsWith("edge to-nowhere:")));
        Assert.Single(letters, l => l.Error == "not an edge message");
        Assert.All(letters, l => Assert.Equal(EdgesNats.ConsumerName("personal-data"), l.Consumer));
        Assert.Contains(log, l => l.Contains("no-target") && l.Contains("dropped"));
        // an older version than the edges name is skipped (acknowledged), never held: nothing here will ever apply it
        Assert.Contains(log, l => l.Contains("message v1 ") && l.Contains("skipped"));
        Assert.DoesNotContain(log, l => l.Contains("held"));
    }

    // What becomes of a message, case by case: the table pocketcqrs-extensions' carrier is held to
    // (federation/outcomes_test.go). A case added here is added there. Each runs beside a good message sent after it,
    // which must be applied whatever became of the first.
    [SkippableFact]
    public async Task What_becomes_of_a_message_case_by_case()
    {
        Skip.If(Server is null, "DOTNETCQRS_NATS_SERVER is not set");
        const string good = """{"id":"ev-1","system":"personal-data","event":"contact-captured","version":2,"data":{"contactId":"c-1"}}""";
        var numbered = In with { Id = "contact-ordered", Derived = new Dictionary<string, string> { ["order"] = global::DotnetCqrs.Edges.Edges.DerivedSequence } };
        var after = good.Replace("ev-1", "ev-after").Replace("c-1", "c-after").Replace("}}", "},\"sequence\":2}");
        (string Name, string Message, EdgeIn[] Links, bool Fails, int Sent, int Letters)[] cases =
        [
            ("understood", good, [In], false, 1, 0),
            ("not a message", "not json", [In], false, 0, 1),
            ("empty", "{}", [In], false, 0, 1),
            ("null", "null", [In], false, 0, 1),
            ("with no id", good.Replace("ev-1", ""), [In], false, 0, 1),
            ("with no data", good.Replace(",\"data\":{\"contactId\":\"c-1\"}", ""), [In], false, 0, 1),
            ("of an event no link names", good.Replace("contact-captured", "contact-lost"), [In], false, 0, 0),
            ("of a newer version", good.Replace("\"version\":2", "\"version\":3"), [In], false, 0, 0),
            ("with no target", good.Replace("\"c-1\"", "null"), [In], false, 0, 0),
            ("that cannot be translated", good, [numbered], false, 0, 1),
            ("that cannot be translated, a field given twice", good.Replace("\"contactId\":\"c-1\"", "\"contactId\":\"c-1\",\"contactId\":\"c-1\""), [In], false, 0, 1),
            ("failing to the end", good, [In], true, 3, 1),
            ("on two links, one never, one given up", good, [numbered, In], true, 3, 2),
        ];
        using var server = new NatsServer();
        server.Start();
        await using var nats = new NatsConnection(new NatsOpts { Url = server.Url });
        var js = new NatsJSContext(nats);
        var wrong = new List<string>();
        for (var n = 0; n < cases.Length; n++)
        {
            var (name, message, links, fails, sent, letters) = cases[n];
            var peer = $"peer-{n}";
            await js.CreateOrUpdateStreamAsync(new StreamConfig(EdgesNats.StreamName(peer), [EdgesNats.SubscribeSubject(peer)]));
            foreach (var body in new[] { message, after })
                await js.PublishAsync(EdgesNats.PublishSubject(peer, "contact", "c"), Encoding.UTF8.GetBytes(body));
            await using var store = await SqliteEventStore.OpenAsync(":memory:");
            var tried = 0;
            var registry = new DeciderRegistry(store);
            registry.Register("lead", new Decider<int>
            {
                InitialState = () => 0,
                Decide = (_, c) =>
                {
                    if (c.Payload.Contains("c-after")) return [new NewEvent("LeadStarted", c.Payload)];
                    Interlocked.Increment(ref tried);
                    return fails ? throw new DoesNotExistException("lead does not exist") : [new NewEvent("LeadStarted", c.Payload)];
                },
                Evolve = (s, _) => s + 1,
            });
            using var stop = new CancellationTokenSource();
            var run = new EdgeIngest(js, peer, links, registry, store, new EdgeRetry(MaxAttempts: 3, Backoff: TimeSpan.FromMilliseconds(100))).RunAsync(stop.Token);
            for (var i = 0; i < 50 && ((await store.LoadStreamAsync("lead", "c-after")).Count == 0 || (await store.ListDeadLettersAsync()).Count < letters || tried < sent); i++)
                await Task.Delay(100);
            await Task.Delay(400); // and nothing more comes of it
            stop.Cancel();
            await run;
            var got = (Sent: tried, Letters: (await store.ListDeadLettersAsync()).Count, After: (await store.LoadStreamAsync("lead", "c-after")).Count > 0);
            if (got != (sent, letters, true)) wrong.Add($"{name}: {got}, not {(sent, letters, true)}");
        }
        Assert.True(wrong.Count == 0, string.Join("\n", wrong));
    }

    // Coordinating document 0.4.0: an edge may derive a command field from the sender's position in its stream. A
    // message without one (a sender older than 0.4.0) is never sent without it and never dropped: it is kept as a dead
    // letter, as pocketcqrs-extensions' federation keeps it.
    [SkippableFact]
    public async Task A_message_without_the_sequence_its_edge_derives_is_kept_as_a_dead_letter()
    {
        Skip.If(Server is null, "DOTNETCQRS_NATS_SERVER is not set");
        using var server = new NatsServer();
        server.Start();
        await using var nats = new NatsConnection(new NatsOpts { Url = server.Url });
        var js = new NatsJSContext(nats);
        await js.CreateOrUpdateStreamAsync(new StreamConfig(EdgesNats.StreamName("personal-data"), [EdgesNats.SubscribeSubject("personal-data")]));
        async Task Send(string id, string json) =>
            await js.PublishAsync(EdgesNats.PublishSubject("personal-data", "contact", id), Encoding.UTF8.GetBytes(json),
                headers: new NatsHeaders { ["Nats-Msg-Id"] = id });

        await using var store = await SqliteEventStore.OpenAsync(":memory:");
        var registry = new DeciderRegistry(store);
        registry.Register("lead", LeadDecider());
        var numbered = In with { Derived = new Dictionary<string, string> { ["capturedAt"] = global::DotnetCqrs.Edges.Edges.DerivedSequence } };
        await Send("old", """{"id":"old","system":"personal-data","event":"contact-captured","version":2,"data":{"contactId":"c-old"}}""");
        await Send("new", """{"id":"new","system":"personal-data","event":"contact-captured","version":2,"data":{"contactId":"c-new"},"sequence":3}""");

        using var stop = new CancellationTokenSource();
        var run = new EdgeIngest(js, "personal-data", [numbered], registry, store).RunAsync(stop.Token);
        var lead = await EventuallyAsync(store, "lead", "c-new", 1);
        await Task.Delay(1000); // the first message is handled by now
        stop.Cancel();
        await run;

        Assert.Equal(3, (long?)JsonNode.Parse(lead[0].Data)!["capturedAt"]);
        Assert.Empty(await store.LoadStreamAsync("lead", "c-old"));
        var letter = Assert.Single(await store.ListDeadLettersAsync());
        Assert.Contains("carries no sequence", letter.Error);
        Assert.Contains("capturedAt", letter.Error);
    }

    // The receiving side's retry is what this catches (without it the ingest gives up while the carrier is down).
    // The sending side has two defences, the connection's RetryOnInitialConnect and EnsureStreamUntilAsync's
    // retry, and the NATS client itself waits for its first connection, so removing either or both still passes
    // here (checked 2026-11-19): the property holds, but this test does not pin which defence gives it.
    [SkippableFact]
    public async Task Both_ends_start_while_the_carrier_is_down_and_the_lead_arrives_once_it_is_up()
    {
        Skip.If(Server is null, "DOTNETCQRS_NATS_SERVER is not set");
        using var server = new NatsServer(); // not started yet
        await using var sender = EdgesNatsConnection.Open(server.Url, null, null, "test-sender");
        await using var receiver = EdgesNatsConnection.Open(server.Url, null, null, "test-receiver");
        var senderJs = new NatsJSContext(sender);
        var receiverJs = new NatsJSContext(receiver);
        await using var pdStore = await SqliteEventStore.OpenAsync(":memory:");
        await using var cmStore = await SqliteEventStore.OpenAsync(":memory:");
        var registry = new DeciderRegistry(cmStore);
        registry.Register("lead", LeadDecider());
        using var stop = new CancellationTokenSource();

        var publisher = new EdgePublisher(senderJs, "personal-data", [Out]);
        var ensured = publisher.EnsureStreamUntilAsync(TimeSpan.FromMilliseconds(200), null, stop.Token);
        var run = new EdgeIngest(receiverJs, "personal-data", [In], registry, cmStore).RunAsync(stop.Token, TimeSpan.FromMilliseconds(200));
        await Task.Delay(1000);
        Assert.False(ensured.IsCompleted); // still waiting for the carrier, not failed

        server.Start();
        await ensured;
        var ev = await CaptureAsync(pdStore, "c-late");
        await publisher.ApplyAsync(ev, CancellationToken.None);

        var lead = await EventuallyAsync(cmStore, "lead", "c-late", 1);
        stop.Cancel();
        await run;
        Assert.Single(lead);
    }
}
