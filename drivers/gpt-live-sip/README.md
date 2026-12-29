# srw.gpt-live-sip/v1

A standing service driver for one phone-line connector. The orchestrator hands
it accepted-job session metadata; it claims a session lease, accepts the call,
holds the OpenAI sideband, journals events, and exposes the job-scoped HTTP/SSE
API. Credentials stay in the pod. Only the Go standard library is used.

Run `go test ./...`, `go test -race ./...`, and `go vet ./...` from this directory.
Build with `CGO_ENABLED=0 go build .`; the binary takes `serve` or `version`.
The request and identity files default to `/run/srw/request.json` and
`/run/srw/identity`. The four `SRW_*` overrides in the launcher contract are
supported. The exchange's credential response supplies the authoritative API
and WebSocket endpoints; connector `api_host`/`api_port` and catalog `model`
are parsed but do not override those endpoints or the handoff's model.

The tests use `httptest.Server` with a `net.Pipe` listener and a fake clock.
They exercise real HTTP parsing, connection hijacking, masked WebSocket frames,
and SSE without needing permission to open listening sockets. Production uses
ordinary TCP and verified TLS. Clipping fixtures were generated directly from
`contract.py` using Python and compare by Unicode code points. No test requires OpenAI or an SRW deployment.

## Implementation choices

- Admission has a shared 12-second deadline, including lease and credential
  requests. Its result is stored even if the initiating HTTP client disconnects.
  Accept itself is never retried. A handoff may bring a `backup` (`model` and
  `accept`, another voice for the same line): when the engine refuses the call's
  own voice, the call is accepted once with that one, in the same 12 seconds, and
  the answer has `backup`, the refusal of the first (`status`, `code`). When both
  are refused, the answer is the first refusal, with the second as its `backup`.
  A call that is gone or was decided already gets no second accept. Exchange state writes happen in the background
  and are ordered before the session's journal rows.
- REST refusals preserve a bounded, validated error code but use a fixed message.
  Upstream REST messages can echo credentials or caller data. Transport failures
  have status `0`, code `transport_error`. Engine event messages remain in the
  specified journal/SSE shapes and never enter logs.
- An omitted voice defaults to `marin`, as in the Python client. A voice of one's
  own is `{"id": …}`. An empty greeting
  or fallback suppresses that recorder append; the driver invents no call text.
- An instructions append that arrives before the call's audio is running is taken
  as context, and the voice waits for the caller. So the greeting append
  (`srw_greeting_{session}`) waits for `session.started` (live or replayed; a
  transcript of either side counts too) and for a settle delay after accept,
  `greeting_delay_ms`. The sideband replays only 3 seconds, so if the driver never
  sees `session.started`, the greeting goes out 4 seconds after accept anyway.
  If no assistant transcript arrives within `greeting_retry_ms` (default 2500;
  0 turns the retry off), the driver re-sends the same text once, as
  `srw_greeting_retry_{session}`, on the same sideband. Both settings are
  optional `connector.config` keys (delay 0..10000, retry 0..30000).
- Without `greeting_delay_ms` the model that speaks decides (the backup's, when it
  took the call): 1500 for `gpt-live-1` and its dated snapshots, which stay silent
  until they are told to speak, and 0 for every other. `gpt-live-1.2` begins by
  itself: with 1500 the greeting made it begin again in 4 of 4 calls, with 0 in
  none of 5 (27 December 2026). `gpt-live-1.1` was not tried by phone.
- The greeting goes out at most once per session, and so does the retry. A
  reconnect or adoption never greets again: adoption restores
  `sent_event_ids`. If the sideband changes during the retry window, the retry
  is dropped, because assistant speech in the gap may have been missed. Log
  events (without call text): `greeting_sent` (`after_accept_ms`, `started`),
  `greeting_retry_sent`, `greeting_retry_skipped` (`assistant_spoke` or
  `sideband_changed`), and `greeting_skipped` (`already_sent`).
- A question before the job is there: the journal keeps it, and the job reads it
  there and answers it when it joins. Until then `no_job_fallback_s` (default 8,
  1..120) is when the voice first says something about an open question, and
  after how long it may say the next thing. What it says depends on the job:
  - It is on its way: the handoff's `waiting_instruction`, as an instructions
    append with the question's delegation id (`srw_waiting_{session}_{delegation}`,
    journal kind `instruction`), once, in a pause of at least a second. It settles
    nothing: the question stays open, and the caller may ask other things.
  - It is over, or not there 90 seconds after the talk began: `texts.fallback`,
    as commentary (`srw_fallback_{session}_{delegation}`, journal kind
    `fallback`). This settles the question. The job does not answer it in the talk
    any more, and its report names it as a follow-up. A job that has a workspace
    to start joined after 39 to 60 seconds in our tests; 90 is half as long again.
  - The lease's answer (every 10 seconds) says whether the job is over:
    `job_over`. An older orchestrator does not send it, and sends no
    `waiting_instruction` either: then the fallback comes after
    `no_job_fallback_s`, as before.
  - One sentence concerns all questions that are open. It has the id of the latest;
    for a fallback the journal has a row for each (`said_with` names the latest).
  - After an adoption the new process does not know the questions asked before and
    says nothing about them. The job still answers them.
- The quiet-line nudge: once the voice has spoken, if nothing happens on the
  line for `idle_nudge_ms` (default 8000; 0 turns it off) while no delegation
  waits for its answer, the driver sends the handoff's `idle_instruction` as
  an instructions append (`srw_idle_{session}_{n}`). GPT-Live may say that it
  is checking without delegating, and the line then stays silent. "Something
  happens" means a transcript delta of either side (GPT-Live streams both with
  the audio), a delegation, or an append. A commentary or thinking append for a
  delegation settles it, the no-job fallback included; an instructions append
  does not, so nobody is asked whether they are still there while a question
  waits for the job. At most `idle_nudge_max` nudges (default 2, 0..5) go out
  until the caller speaks again. Both are optional `connector.config` keys; an
  empty `idle_instruction` (an older orchestrator) sends nothing. Log event:
  `idle_nudge_sent` (`nudge`, the count since the caller last spoke).
- The end after silence: with `idle_hangup_s` set (0..600; default 0, never),
  the driver hangs up once nothing has happened on the line for that long and
  no question is open. It journals `srw_idle_hangup_{session}` with
  `{"reason": "idle"}`, and the session's close reason is `idle` (`raw_reason`
  keeps the engine's word). A refused hang-up is tried again. Beside the nudge:
  - A nudge counts as something that happens, and so do the voice's words after
    it. A shorter `idle_nudge_ms` therefore asks first, up to `idle_nudge_max`
    times, and the time runs from the last of them. If both fall due at once,
    the line hangs up without asking.
  - It does not need the voice to have spoken. A line nobody uses ends too,
    counted from the greeting (or from the accept without one), never before
    the greeting went out.
  - The latest delegation decides whether a question is open: the job answers
    earlier ones together with it. The nudge still waits for every delegation.
  - After a sideband reconnect the time starts again. After an adoption it
    starts with the first sign of life, because the new process does not know
    which questions are open.
  Log event: `idle_hangup`.
- A page talk (`transport: "webrtc"` with `accepted_at`): a page has the talk
  with the engine directly, the orchestrator created it, and the driver joins
  one that is running. It attaches as to a phone call and does the same work,
  except:
  - There is no accept, and the first greeting is in the create. The handoff has
    it too (`greeting_instruction`): when neither side has a transcript 6 seconds
    after `session.started` (or `greeting_retry_ms`, if that is longer; 0 turns it
    off), the driver sends it once, as `srw_greeting_retry_{session}`, with the
    log event `greeting_retry_sent`. It does not after a sideband reconnect or an
    adoption, because words may have been missed.
  - The handoff leaves `accept.instructions` empty. A driver from before page talks
    needs them for a phone call and answers `invalid_handoff`, so it never accepts
    a page talk. A driver of today refuses a transport it does not know, and
    `/readyz` lists those it takes (`transports`).
  - It ends with `session.close` on the sideband, for the maximum duration, the
    end after silence and the job's hang-up (409 `not_active` while there is no
    sideband). A close without effect goes out again on the next sideband and
    after 10 seconds, not at every tick.
  - The end after silence is always on: 60 seconds when `idle_hangup_s` is 0.
  - It cannot be transferred: 400 `missing_target`, whatever the line's target.
  - The engine repeats a talk's settings, instructions included, in
    `session.started`. The journal and the event stream keep only `id`, `model`
    and `expires_at` of them.
  Log event: `page_talk`.
- The 8 MiB WebSocket limit and 1 MiB exchange limit conflict for oversized
  individual journal rows. Such a row becomes a `kind: error` row with code
  `journal_event_too_large`, original kind, serialized byte size, and SHA-256
  digest. Its event ID is preserved (an ID larger than 1024 bytes gets a stable
  digest ID). The full event remains available through SSE. Rows are otherwise
  mapped without truncation; batches contain at most 50 rows and fit within
  1 MiB.
- SSE subscribers buffer 1024 events each, have a 10-second write deadline, and
  recheck their job lease every 30 seconds. Duplicate in-flight
  append event IDs return 400 instead of replacing another acknowledgement waiter.
  ID lines containing CR, LF, or NUL
  are omitted to preserve SSE framing; JSON still includes the original ID.
- The WebSocket client sends ping every 20 seconds and permits 60 seconds
  without a received frame before reconnecting. It rejects binary frames,
  unsolicited extensions, masked server frames, invalid UTF-8, and malformed
  fragmentation/control frames. Detach attempts a masked normal-close frame
  for at most 100 ms before closing the transport.
- Normal closed sessions keep renewing ownership until all events and the final
  state have been posted or finally refused. Lease loss stops all actions and
  writes without reporting an ended state. An active recorder that lost its
  lease may later be replaced through adoption, never by repeating accept.
  Retired recorders also expire from local memory after 15 minutes.
- SIGTERM cancels call actions, gives each journal up to 10 seconds to drain,
  and releases successfully drained leases. A failed drain is logged without
  call contents; its lease is left to expire for adoption. The process has a
  15-second total shutdown deadline and never hangs up during shutdown.
