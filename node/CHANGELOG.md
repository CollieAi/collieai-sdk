# Changelog

All notable changes to the CollieAi Node SDK (`@collieai/sdk`).

## [2.4.0] — 2026-12-01

### Added

- **Stand-ins on the jobs API (preview — the deployment must enable pseudonymization).** `moderate.input({ prompt, history: [{ role, content }, ...] })` sends the earlier turns you will give your model (sent only when given; a copy); the result's `filteredHistory` holds them in stand-in form and `pseudonymized` counts the values replaced (`null` when no rule enforces stand-ins — then send your own turns). New type `HistoryTurn`. With `history`, a result without the `pseudonymized` field throws `HistoryUnsupported` (a `CollieApiError`, code `history_unsupported`: the server did not read the turns), and an allowed result that reports stand-ins without the turns sent, role for role, throws `CollieApiError` with code `invalid_response`.
- `protectBuffered({ ..., inputResult })` with stand-ins (`inputResult.pseudonymized` greater than 0) claims that input check — a job with `input_job_id`, created before the provider is called; its `input_gate_*` 409s surface to you — submits the whole reply to that job's `/response` and returns its result, with your values restored in `filteredText`. Without stand-ins it keeps its output-only job. Such a result without a `jobId` throws `TypeError` before any request.

### Changed

- `MaskedInputError`'s message names stand-ins as well as masks: the wrappers' own input check refuses an input with stand-ins, as it refuses a masked one.

## [2.3.0] — 2026-11-11

### Added

- **File analysis (preview — the deployment must enable it).** `collie.files.upload(content, { filename, contentType?, retain? })` (takes the bytes — the SDK stays dependency-free), `.get(id)`, `.delete(id)` with `FileObject`; `moderate.input({ prompt?, attachments })` — `prompt` may be omitted when there are attachments; the result's `fileResult` summarizes the files. With attachments the request carries `client_now` and `client_deadline_at` (`requestTimeoutS` plus `timeoutS`, computed before the job is created).
- `FileAnalysisUnavailable` (a `CollieApiError`): HTTP 422 `file_analysis_unavailable`, or an attachment job that finished without a `file_result` (code `file_result_missing`).
- `ModerationTimeout` (a `ModerationError`, with `jobId`): `moderate.input` / `moderate.output` throw it when `timeoutS` runs out. Existing `instanceof ModerationError` checks keep matching; the message is unchanged.

## [2.2.0] — 2026-10-06

No functional changes: the client behaves exactly as 2.1.0. The source
now lives in the public repository
[CollieAi/collieai-sdk](https://github.com/CollieAi/collieai-sdk).

### Changed

- License: MIT from 2.2.0 (Copyright (c) 2025 B25 B.V.). Earlier releases,
  up to and including 2.1.0, remain under Apache-2.0.
- Package metadata: new description and keywords; `repository` and `bugs`
  point to the public repository.
- README: a new first screen with installation, a quick start and links
  to the documentation.

## [2.1.0] — 2026-08-08

Backward compatible with one deliberate exception: the previously
accepted — and silently ignored — `inputResult` + `checkInput: false`
combination now throws (see Changed). Nothing removed;
`streaming.session({...})` gains one optional option. Against a 2.1 server `protectStream` DOES gain new
behavior: it may perform one extra `moderate.input` call (the stale
re-gate, billed like any gate call) and may surface the new
`input_gate_stale` / `input_gate_unverifiable` / `input_gate_claimed` error codes. Against older
servers the claim protocol is inert — but the masked-prompt fail-closed (see Changed) is client-side and applies against ANY server.

### Added

- The streaming session job now carries `input_job_id` — the id of the
  `moderate.input` gate that already filtered the prompt. A server
  implementing the claim contract verifies the reference and skips the
  session job's second inbound pass: one filtering pass and **one
  billed usage unit** per streaming turn instead of two (previously
  every `protectStream` turn double-filtered and double-billed). The
  claim is **single-use** server-side (an idempotent replay of the same
  create returns the existing session). `protectStream` forwards the id
  automatically (from its own gate call or a reused `inputResult`);
  `streaming.session({...})` exposes an optional `inputJobId` option
  for callers who gate themselves. Older servers ignore the field and
  behave exactly as before. NOTE for dashboards/quota alerts: recorded
  usage and inbound-check counts for streaming projects DROP by half on
  adoption — that is the overcount ending, not lost traffic. (The rare
  stale re-gate below adds one more billed gate call to a turn — the
  price of a current verdict.)
- The claim-refusal protocol in `protectStream` (all steps before your
  provider stream is started): on `409 input_gate_stale` (policy
  changed / gate aged out) the wrapper re-runs `moderate.input` ONCE —
  same context — and retries with the fresh verdict; a block by the
  current policy surfaces as an `input_blocked` event with zero
  provider spend; a SECOND stale on the retried create RAISES with
  zero provider calls (proven policy churn must never race the
  provider); only an `input_gate_unverifiable` on the retried create
  downgrades to a claimless session (the pre-2.1 behavior — two passes
  for that turn).
  On `409 input_gate_unverifiable` (a policy pin is missing
  server-side) it downgrades to the claimless session immediately —
  re-gating cannot help during a pin outage. Bounded, never a loop.
  `input_gate_claimed` (gate already consumed) always throws. With an
  EXTERNAL `inputResult` neither remedy is automatic — that result may
  have been produced with a context the wrapper cannot see, so the
  typed error surfaces and the caller re-gates with its own context.
  Manual `streaming.session({...})` users receive the typed errors and
  re-gate themselves — documented on the option.

### Changed

- **`protectStream` / `protectBuffered` FAIL CLOSED on a masked
  prompt.** When the wrapper's own input gate returns a `filteredText`
  differing from the input (including `""` — a full wipe), the wrappers
  now throw the new `MaskedInputError` BEFORE your provider factory
  runs. Previously they streamed anyway — sending the ORIGINAL
  (unmasked) prompt, PII included, to your model, against the
  documented promise that masked values never reach it. If your input
  policy masks: call `moderate.input` yourself, build the factory over
  `result.filteredText`, and pass `inputResult: result` (that path is
  exempt — you demonstrably hold the filtered text). Policies that
  never mask input are unaffected.
- **`inputResult` combined with `checkInput: false` now throws
  `TypeError`** in both `protectStream` and `protectBuffered`.
  Previously the result was silently ignored: in `protectStream` no
  claim was sent and the session re-filtered the prompt — the
  combination quietly kept the double pass 2.1 exists to remove; in
  `protectBuffered` the input pass was simply skipped, as if the
  result had never been passed. The validation runs before any
  provider or network side effect (`protectStream` throws before
  returning the iterable; `protectBuffered` rejects its promise).
  Pass the result with `checkInput` unset/true (the default), or drop
  one of the two.

### Fixed

- `protectBuffered` verdict gating is now fail-safe (the v24 table,
  same as `moderate.output`): a terminal job whose `outbound_result` is
  an empty object — or carries `allowed: false` with `blocked` absent —
  now resolves to `blocked: true`. Previously such an ambiguous verdict
  failed OPEN. Not-blocked requires an explicit `allowed: true` with no
  hard-block signal. Real CollieAi servers always send both fields, so
  well-formed responses are unaffected.

## [2.0.0] — 2026-08-05

Fully backward compatible for callers — the major matches the
cross-SDK version lockstep (the .NET SDK's interface change makes
2.0.0 there; the three SDKs release in step).

### Added

- `moderate.output(...)`: standalone OUTPUT moderation — check
  assistant text produced outside a protect wrapper (proactive
  notifications, escalations) against the project's OUTPUT-direction
  rules via a `message_output`-only job. Same fail-safe verdict
  resolution and error taxonomy as the input check; `filteredText` carries
  the masked output (send it, not the original). Deliberately no context
  parameter: context is an input surface (with context analysis enabled on the
  host, the server rejects an outbound-only job carrying one; with it
  off, raw-API context is ignored, never persisted).

## [1.2.0] — 2026-07-27

Releases together with the server-side monitor-mode streaming rollout.
Fully backward compatible: no signatures changed, nothing removed;
upgrading from 1.1.1 requires no code changes.

### Added

- `RuleCapability.executionRole` on the preflight response: which of four
  roles a rule plays in a streaming request — `enforce_streaming`,
  `enforce_postflight`, `stream_observed`, `postflight_observed`. This is
  what `streamingSupported` cannot express: it is `false` for every
  monitor rule, so a stream-capable observer and a full-context one look
  identical without this field. `null` when the rule cannot be planned
  at all.
- `ChunkResolutionUnavailable` — typed error for the server's 503
  `chunk_resolution_unavailable` (the server could not *resolve* the
  policy because a dependency was unreachable, as opposed to the policy
  being unable to stream). Retried exactly as before; when the outage
  outlasts the retry budget it is the `cause` of the
  `ChunkRetryExhausted` the SDK throws.
- `ChunkRetryExhausted` now carries the last classified error as its
  `cause` (previously absent), matching the Python (`__cause__`) and
  .NET (`InnerException`) SDKs.

### Changed

- Against servers with monitor-mode streaming deployed, monitor policies
  now stream: preflight answers `mode: "streaming"` and monitor rules
  report `executionRole: "stream_observed"` or `"postflight_observed"`;
  their findings appear in the CollieAi audit log only, never on the
  wire. Against older servers nothing changes — they still answer
  `mode: "buffered"`, `reason: "monitor_mode"`, and the SDK handles both.

## [1.1.1] — 2026-07-24

- Poll Backoff Contract (server-paced polling via `retry_after` hints,
  strict retry ceilings, idempotent chunk replay hardening).
