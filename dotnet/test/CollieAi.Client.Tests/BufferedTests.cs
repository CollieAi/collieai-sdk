using System.Net;
using CollieAi;
using Xunit;

namespace CollieAi.Client.Tests;

public class BufferedTests
{
    private static Func<RecordedRequest, int, ResponseSpec> Route(string inboundBody, string? outboundBody) => (rec, _) =>
    {
        if (rec.Path == "/v1/jobs" && rec.Method == HttpMethod.Post)
        {
            if (rec.Body.Contains("\"inbound_only\":true")) return ResponseSpec.Ok(Bodies.JobCreated("job_in"));
            if (rec.Body.Contains("message_output")) return ResponseSpec.Ok(Bodies.JobCreated("job_out"));
            return ResponseSpec.Error(HttpStatusCode.BadRequest, "bad_request");
        }
        if (rec.Path == "/v1/jobs/job_in" && rec.Method == HttpMethod.Get) return ResponseSpec.Ok(inboundBody);
        if (rec.Path == "/v1/jobs/job_out" && rec.Method == HttpMethod.Get) return ResponseSpec.Ok(outboundBody ?? "{}");
        return ResponseSpec.Error(HttpStatusCode.NotFound, "not_found");
    };

    [Fact]
    public async Task Input_block_returns_input_blocked_result_without_calling_provider()
    {
        var (client, _) = TestClient.Create(Route(Bodies.InboundBlocked("nope"), outboundBody: null));
        var factory = new CountingFactory("response text");

        var result = await client.Streaming.ProtectBufferedAsync(new ProtectBufferedRequest
        {
            Input = "prompt",
            RawStreamFactory = factory.Factory,
        });

        Assert.True(result.Blocked);
        Assert.True(result.InputBlocked);
        Assert.Equal("nope", result.BlockMessage);
        Assert.Equal(0, factory.Calls);
    }

    // The v24 fail-safe table on the buffered path (tech-debt #22): NOT
    // blocked requires an EXPLICIT allowed=true and no hard-block signal;
    // ambiguity resolves to blocked — same rows as CheckOutputAsync's table,
    // mirrored per-SDK. The first row is the #22 fix itself: an EMPTY
    // outbound_result used to fail-OPEN (Blocked=false).
    [Theory]
    [InlineData("completed", "{}", true)]
    [InlineData("completed", "{\"blocked\":false}", true)]                       // absent allowed
    [InlineData("completed", "{\"allowed\":false}", true)]                       // deny, blocked absent
    [InlineData("completed", "{\"allowed\":true,\"blocked\":false}", false)]     // explicit allow
    [InlineData("completed", "{\"allowed\":true,\"blocked\":true}", true)]       // inconsistent
    [InlineData("outbound_blocked", "{\"allowed\":true,\"blocked\":false}", true)] // status wins
    public async Task Buffered_verdict_table_is_fail_safe(string status, string outbound, bool expectBlocked)
    {
        string body = "{\"status\":\"" + status + "\",\"outbound_result\":" + outbound + "}";
        var (client, _) = TestClient.Create(Route(Bodies.InboundAllowed(), body));
        var factory = new CountingFactory("text");

        var result = await client.Streaming.ProtectBufferedAsync(new ProtectBufferedRequest
        {
            Input = "prompt",
            CheckInput = false,
            RawStreamFactory = factory.Factory,
        });

        Assert.Equal(expectBlocked, result.Blocked);
    }

    [Fact]
    public async Task Buffered_non_bool_allowed_is_a_typed_error_never_an_allow()
    {
        // Documented per-SDK divergence (sdk-plan contract notes): Python/Node
        // treat a non-bool `allowed` as not-true → blocked; .NET's typed DTO
        // fails deserialization → typed error. Both are fail-safe; what must
        // never happen is a silent allow.
        string body = "{\"status\":\"completed\",\"outbound_result\":{\"allowed\":\"yes\",\"blocked\":false}}";
        var (client, _) = TestClient.Create(Route(Bodies.InboundAllowed(), body));
        var factory = new CountingFactory("text");

        var exc = await Assert.ThrowsAsync<CollieApiException>(() =>
            client.Streaming.ProtectBufferedAsync(new ProtectBufferedRequest
            {
                Input = "prompt",
                CheckInput = false,
                RawStreamFactory = factory.Factory,
            }));
        Assert.Equal("invalid_response", exc.Code);
    }

    [Fact]
    public async Task External_result_is_a_trusted_client_reuse_no_inbound_job_no_claim()
    {
        // The positive wire pin of the buffered trusted-client contract
        // (round 10): an external allowed result — carrying a REAL JobId —
        // skips the input pass entirely and claims nothing. Provider runs
        // once, the ONLY job created is the message_output one, and
        // input_job_id is sent nowhere (the absence that lets the server
        // neither verify nor consume the result).
        var (client, handler) = TestClient.Create(Route(Bodies.InboundAllowed(), Bodies.OutboundCompleted("clean")));
        var factory = new CountingFactory("ok");
        var ir = new InputModerationResult
        {
            Allowed = true, Blocked = false, OriginalText = "prompt", JobId = "job_gate",
        };

        var result = await client.Streaming.ProtectBufferedAsync(new ProtectBufferedRequest
        {
            Input = "prompt",
            RawStreamFactory = factory.Factory,
            InputResult = ir,
        });

        Assert.False(result.Blocked);
        Assert.Equal(1, factory.Calls);
        var create = Assert.Single(handler.Requests,
            r => r.Path == "/v1/jobs" && r.Method == HttpMethod.Post); // no inbound moderation job
        Assert.Contains("message_output", create.Body);
        Assert.DoesNotContain("inbound_only", create.Body);
        Assert.DoesNotContain("input_job_id", create.Body);
    }

    [Fact]
    public async Task Completed_returns_filtered_text()
    {
        var (client, _) = TestClient.Create(Route(Bodies.InboundAllowed(), Bodies.OutboundCompleted("clean text")));
        var factory = new CountingFactory("raw ", "model ", "text");

        var result = await client.Streaming.ProtectBufferedAsync(new ProtectBufferedRequest
        {
            Input = "prompt",
            RawStreamFactory = factory.Factory,
        });

        Assert.False(result.Blocked);
        Assert.False(result.InputBlocked);
        Assert.Equal("clean text", result.FilteredText);
        Assert.Equal(1, factory.Calls);
    }

    [Fact]
    public async Task Success_carries_input_context_verdict()
    {
        // A monitored/degraded-but-allowed context is observable on the (output)
        // result, not only on a block (Slice 1f review).
        var (client, _) = TestClient.Create(Route(
            Bodies.InboundWithContext("degraded"), Bodies.OutboundCompleted("clean text")));
        var factory = new CountingFactory("raw");

        var result = await client.Streaming.ProtectBufferedAsync(new ProtectBufferedRequest
        {
            Input = "prompt",
            RawStreamFactory = factory.Factory,
            Context = new Dictionary<string, object> { ["a"] = "b" },
        });

        Assert.False(result.Blocked);
        Assert.NotNull(result.Context);
        Assert.Equal("degraded", result.Context!.Status);
        Assert.True(result.Context.InferenceDegraded);
    }

    [Fact]
    public async Task Outbound_result_with_null_triggered_rule_is_rejected()
    {
        var (client, _) = TestClient.Create(Route(
            Bodies.InboundAllowed(),
            "{\"status\":\"completed\",\"outbound_result\":{\"blocked\":false,\"filtered_content\":\"x\",\"triggered_rules\":[null]}}"));
        var factory = new CountingFactory("raw");

        var ex = await Assert.ThrowsAsync<CollieApiException>(() => client.Streaming.ProtectBufferedAsync(
            new ProtectBufferedRequest { Input = "p", RawStreamFactory = factory.Factory }));

        Assert.Equal("invalid_response", ex.Code);
    }

    [Fact]
    public async Task Output_block_returns_blocked_result()
    {
        var (client, _) = TestClient.Create(Route(Bodies.InboundAllowed(), Bodies.OutboundBlocked("bad output")));
        var factory = new CountingFactory("raw text");

        var result = await client.Streaming.ProtectBufferedAsync(new ProtectBufferedRequest
        {
            Input = "prompt",
            RawStreamFactory = factory.Factory,
        });

        Assert.True(result.Blocked);
        Assert.False(result.InputBlocked);
        Assert.Equal("bad output", result.BlockMessage);
    }

    // -- stand-ins: the reply is restored through a session that claims the
    // input check --------------------------

    private sealed class ClaimBackend
    {
        public readonly List<(string Method, string Path, int FactoryCalls, string? Origin)> Log = new();
        public CountingFactory Factory = new("Your e-mail is ", "lena@example.org");
        public ResponseSpec? ClaimError;
        public ResponseSpec? ResponseError;
        public bool OutputBlocked;

        public Func<RecordedRequest, int, ResponseSpec> Route => (rec, _) =>
        {
            Log.Add((rec.Method.Method, rec.Path, Factory.Calls, rec.Origin));
            if (rec.Path == "/v1/jobs" && rec.Method == HttpMethod.Post)
            {
                if (ClaimError is not null) return ClaimError;
                return rec.Body.Contains("\"input_job_id\"")
                    ? ResponseSpec.Ok(Bodies.JobCreated("job_claim"), requestId: "rid-claim")
                    : ResponseSpec.Ok(Bodies.JobCreated("job_out"));
            }
            if (rec.Path == "/v1/jobs/job_claim/response" && rec.Method == HttpMethod.Post)
                return ResponseError ?? ResponseSpec.Ok("{\"job_id\":\"job_claim\",\"status\":\"processing_outbound\"}");
            if (rec.Path is "/v1/jobs/job_claim" or "/v1/jobs/job_out" && rec.Method == HttpMethod.Get)
                return ResponseSpec.Ok(OutputBlocked
                    ? Bodies.OutboundBlocked()
                    : Bodies.OutboundCompleted(rec.Path.EndsWith("job_claim") ? "Your e-mail is anna@example.com" : "unrestored"));
            return ResponseSpec.Error(HttpStatusCode.NotFound, "not_found");
        };
    }

    private static InputModerationResult StandInResult(int? pseudonymized = 1, string? jobId = "job_gate") => new()
    {
        Allowed = true,
        Blocked = false,
        OriginalText = "My e-mail is anna@example.com",
        FilteredText = "My e-mail is lena@example.org",
        JobId = jobId,
        Pseudonymized = pseudonymized,
    };

    private static ProtectBufferedRequest StandInRequest(ClaimBackend backend, InputModerationResult inputResult) => new()
    {
        Input = "My e-mail is anna@example.com",
        RawStreamFactory = backend.Factory.Factory,
        InputResult = inputResult,
    };

    [Fact]
    public async Task Stand_ins_claim_the_input_check_and_restore_on_response()
    {
        var backend = new ClaimBackend();
        var (client, handler) = TestClient.Create(backend.Route);
        var result = await client.Streaming.ProtectBufferedAsync(StandInRequest(backend, StandInResult()) with
        {
            ConversationId = "conv-1",
            CorrelationId = "corr-1",
        });

        Assert.False(result.Blocked);
        Assert.False(result.InputBlocked);
        Assert.Equal("Your e-mail is anna@example.com", result.FilteredText);
        Assert.Equal("job_claim", result.JobId);
        Assert.Equal("rid-claim", result.RequestId);
        // One create — the claim, with the gate's id and the original text —
        // BEFORE the provider ran; then the reply on that job's /response.
        Assert.Equal(("POST", "/v1/jobs", 0), (backend.Log[0].Method, backend.Log[0].Path, backend.Log[0].FactoryCalls));
        Assert.Equal(("POST", "/v1/jobs/job_claim/response", 1), (backend.Log[1].Method, backend.Log[1].Path, backend.Log[1].FactoryCalls));
        Assert.Equal(1, handler.CountWhere(r => r.Path == "/v1/jobs"));
        Assert.Equal(
            "{\"message_input\":\"My e-mail is anna@example.com\",\"conversation_id\":\"conv-1\",\"correlation_id\":\"corr-1\",\"input_job_id\":\"job_gate\"}",
            handler.Requests[0].Body);
        Assert.Equal("{\"response\":\"Your e-mail is lena@example.org\"}", handler.Requests[1].Body);
        Assert.Equal(1, backend.Factory.Calls);
        Assert.All(backend.Log, e => Assert.Equal("protect_buffered", e.Origin));
    }

    [Fact]
    public async Task Stand_ins_blocked_reply_is_a_blocked_result()
    {
        var backend = new ClaimBackend { OutputBlocked = true };
        var (client, _) = TestClient.Create(backend.Route);
        var result = await client.Streaming.ProtectBufferedAsync(StandInRequest(backend, StandInResult()));
        Assert.True(result.Blocked);
        Assert.False(result.InputBlocked);
        Assert.Equal("output blocked", result.BlockMessage);
        Assert.Equal("job_claim", result.JobId);
    }

    [Theory]
    [InlineData("input_gate_stale")]
    [InlineData("input_gate_unverifiable")]
    [InlineData("input_gate_claimed")]
    public async Task Stand_ins_claim_refusal_surfaces_before_the_provider(string code)
    {
        var backend = new ClaimBackend { ClaimError = ResponseSpec.Error(HttpStatusCode.Conflict, code) };
        var (client, handler) = TestClient.Create(backend.Route);
        var exc = await Assert.ThrowsAnyAsync<CollieApiException>(() =>
            client.Streaming.ProtectBufferedAsync(StandInRequest(backend, StandInResult())));
        Assert.Equal(code, exc.Code);
        Assert.Equal(0, backend.Factory.Calls);
        Assert.Single(handler.Requests);
    }

    [Fact]
    public async Task Stand_ins_refused_response_throws()
    {
        var backend = new ClaimBackend { ResponseError = ResponseSpec.Error(HttpStatusCode.BadRequest, "bad_request") };
        var (client, handler) = TestClient.Create(backend.Route);
        var exc = await Assert.ThrowsAnyAsync<CollieApiException>(() =>
            client.Streaming.ProtectBufferedAsync(StandInRequest(backend, StandInResult())));
        Assert.Equal(400, exc.StatusCode);
        Assert.Equal(0, handler.CountWhere(r => r.Method == HttpMethod.Get));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(null)]
    public async Task Without_stand_ins_the_output_only_job_is_kept(int? pseudonymized)
    {
        var backend = new ClaimBackend();
        var (client, handler) = TestClient.Create(backend.Route);
        var result = await client.Streaming.ProtectBufferedAsync(StandInRequest(backend, StandInResult(pseudonymized)));
        Assert.Equal("job_out", result.JobId);
        Assert.Equal("unrestored", result.FilteredText);
        Assert.Equal("{\"message_output\":\"Your e-mail is lena@example.org\"}", handler.Requests[0].Body);
        Assert.Equal(0, handler.CountWhere(r => r.Path.EndsWith("/response")));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    public async Task Stand_ins_without_a_job_id_are_refused_before_any_request(string? jobId)
    {
        var backend = new ClaimBackend();
        var (client, handler) = TestClient.Create(backend.Route);
        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.Streaming.ProtectBufferedAsync(StandInRequest(backend, StandInResult(1, jobId))));
        Assert.Empty(handler.Requests);
        Assert.Equal(0, backend.Factory.Calls);
    }

    [Fact]
    public async Task A_result_without_stand_ins_or_a_job_id_is_still_accepted()
    {
        var backend = new ClaimBackend();
        var (client, _) = TestClient.Create(backend.Route);
        var result = await client.Streaming.ProtectBufferedAsync(StandInRequest(backend, StandInResult(null, null)));
        Assert.Equal("job_out", result.JobId);
    }

    // The zero-argument factory closes over the original text: an own input
    // check that came back in stand-ins refuses, like a masked one, and
    // claims nothing.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Own_gate_with_stand_ins_refuses_before_the_provider(bool streaming)
    {
        const string standInBody =
            "{\"status\":\"completed\",\"inbound_result\":{\"allowed\":true,\"blocked\":false,\"triggered_rules\":[],"
            + "\"filtered_content\":\"My e-mail is lena@example.org\",\"pseudonymized\":1}}";
        var (client, handler) = TestClient.Create(Route(standInBody, outboundBody: null));
        var factory = new CountingFactory("never");
        var exc = await Assert.ThrowsAsync<MaskedInputException>(async () =>
        {
            if (streaming)
            {
                await foreach (var _ in client.Streaming.ProtectStreamAsync(new ProtectStreamRequest
                { Input = "My e-mail is anna@example.com", RawStreamFactory = factory.Factory })) { }
            }
            else
            {
                await client.Streaming.ProtectBufferedAsync(new ProtectBufferedRequest
                { Input = "My e-mail is anna@example.com", RawStreamFactory = factory.Factory });
            }
        });
        Assert.Contains("stand-ins", exc.Message);
        Assert.Equal(0, factory.Calls);
        Assert.Equal(1, handler.CountWhere(r => r.Path == "/v1/jobs"));
    }
}
