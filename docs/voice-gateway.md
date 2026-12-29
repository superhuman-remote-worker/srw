---
title: Local phone lines
description: Answer calls on your own phone system with SRW's voice gateway and Asterisk addon instead of a hosted voice engine.
---

# Local phone lines

A phone line in SRW is a connector of the `srw.gpt-live-sip/v1` driver: a call
starts a live job, a voice talks with the caller, and the job's back office
answers what the voice cannot. By default the voice is OpenAI's GPT-Live, which
answers calls that reach OpenAI's SIP service.

The **voice gateway** and the **Asterisk addon** answer calls on your own phone
system (PBX) instead, with an engine you run:

```
caller ── PSTN ── your PBX ──SIP/RTP (LAN)──▶ Asterisk addon
                                                │ ARI + each call's audio
                                                ▼
          phone-line driver pod ───────────▶ voice gateway ── STT, voice LLM, TTS
                                                │              (OpenAI-compatible URLs)
                       signed webhook ◀─────────┘
          orchestrator ─▶ automation ─▶ live job (back office)
```

- **Asterisk** (the `srw-asterisk` image, Asterisk 22 LTS) registers as an
  extension on your PBX, or takes calls the PBX sends to its address, and
  converts every codec to 16 kHz audio.
- **The voice gateway** (`srw-voice-gateway`) speaks the slice of the GPT-Live
  API the phone-line driver uses, so the driver, the jobs and the Cockpit work
  as with GPT-Live. Each of its **profiles** is one engine: `cascade` (voice
  activity detection and turn detection in the gateway; speech-to-text, a voice
  LLM and text-to-speech over HTTP, each in OpenAI's format or another one the
  stage's `api` names), or `echo` and `scripted` for tests.
- The model servers are yours: a profile names their URLs, like any endpoint
  in the model catalog. They can run on a GPU node, another machine or a hosted
  service.

Both components are off by default (`voiceGateway.enabled`, `asterisk.enabled`
in the Helm values).

A web page or a device can talk to the same voices without a phone: see
[Talk from a page: the audio socket](#talk-from-a-page-the-audio-socket). How
people set up such a talk and put a voice together in the Cockpit is in
[Talk to an agent](live-talks.md).

## Before you start

- **The phone-line driver**: `connectors.servicePods.enabled` and
  `connectors.drivers.gptLiveSip.enabled` (see the values' comments).
- **One phone-line connector per line**, created in the Cockpit. Its model is
  one of the gateway's profiles (they appear as `live_voice` models once the
  chart has seeded them), and it holds a webhook secret (`whsec_…`) that the
  line's values name too.
- **An extension per registered line** on your PBX (user, password), or for a
  peer line a trunk or route that sends calls to Asterisk's address.
- **A warm back-office agent per line that may ring at the same time.** Every
  call is a live job, and a live job waits for an agent like any job. Set
  `agent.pool.buffer` and `agent.pool.minAgents` to at least the number of lines
  and `agent.pool.maxAgents` above them plus what your other jobs and chat
  sessions use. Without a warm agent the caller's questions wait until an
  agent has started, and the voice says so. After 90 seconds it gives them up
  with the line's fallback text.

## Configure

Put the line secrets in a Secret of your own (or let your secret manager
create it):

```bash
kubectl -n srw create secret generic srw-voice-lines \
  --from-file=reception-sip-password=./reception-sip-password \
  --from-file=reception-webhook=./reception-webhook-secret
```

Then add the lines and the profiles to your values:

```yaml
voiceGateway:
  enabled: true
  lines:
    - name: reception
      mode: register                 # an extension on the PBX
      pbx: 192.0.2.10
      extension: "2000"
      passwordSecret: {name: srw-voice-lines, key: reception-sip-password}
      connectorId: 00000000-0000-0000-0000-000000000001   # the phone-line connector
      webhookSecret: {name: srw-voice-lines, key: reception-webhook}
  profiles:
    cascade-gpu:
      engine: cascade
      language: de
      stt: {base_url: "http://stt.voice.svc:8000/v1", model: Systran/faster-whisper-small}
      llm: {base_url: "http://llm.voice.svc:8080/v1", model: gemma-4-12b-it}
      tts: {base_url: "http://tts.voice.svc:8000/v1", model: de_DE-mls-medium, voice: "10"}
      turn: {vad_model_file: /opt/srw-voice/models/silero_vad-v6.2.3.onnx}
asterisk:
  enabled: true
  network:
    mode: hostNetwork
  nodeSelector:
    kubernetes.io/hostname: voice-node
```

A stage that needs an API key reads it from a file: list the key under
`voiceGateway.profileSecrets` and name `/run/srw-voice/profiles/<name>` as the
stage's `api_key_file`.

A `description` says in a sentence what a profile is for, at most 300 characters.
People see it where they pick a voice, so it is no place for an address. Every
engine takes one:

```yaml
cascade-gpu:
  engine: cascade
  description: "Runs on our own servers. Quick, and nothing leaves the house."
```

### What the list of voices says

`GET /v1/models` (with the gateway's API key) lists the profiles. For a `cascade` it
also says what is behind the voice, so that a page can show it and start a new voice
from it:

```json
{"object": "list", "data": [{
  "id": "cascade-cpu", "object": "model", "owned_by": "srw-voice-gateway",
  "capabilities": ["live_voice"],
  "description": "Runs on our own servers. Nothing leaves the house.",
  "engine": {
    "language": "de", "filler": "Einen Moment, ich schaue nach.", "hold_max": 2, "…": "…",
    "stt": {"model": "Systran/faster-whisper-small"},
    "llm": {"model": "gemma-4-12b-it", "thinking": "server", "temperature": 0.3, "max_output_tokens": 300},
    "tts": {"model": "de_DE-mls-medium", "voice": "10"}
  },
  "format": {"stt": "openai-transcriptions", "llm": "openai-chat", "tts": "openai-speech"},
  "not_copied": ["tts.response_format"]
}]}
```

- **`engine`** is the voice as SRW stores one that a user put together, with every
  default written out. A stage's `model` is the name its server is asked for.
- **`format`** is each stage's `api`.
- **`not_copied`** names the settings of the profile that such a voice has no field
  for, never their values. What is true of a server (`tts.response_format`,
  `max_talks`, `llm.context_window` and so on) can stand on the model's catalog row
  instead. `prompt` and other fields of `extra_body` have no place there.

No address, no key and no file's name is in it. A voice that is a file on its server
(`voice: /voices/anna.wav`) is told as `voice_label: anna` only.

### Stages and their formats

A profile has three stages: `stt` hears, `llm` is the talking model, `tts` is the
voice. Each has a server of its own, on your hardware or hosted, and `api` names
the format it speaks:

| Stage | `api` | What it sends |
|---|---|---|
| `stt` | `openai-transcriptions` (default) | `POST {base_url}/audio/transcriptions` |
| | `elevenlabs` | `POST {base_url}/speech-to-text` |
| `llm` | `openai-chat` (the only one) | `POST {base_url}/chat/completions` |
| `tts` | `openai-speech` (default) | `POST {base_url}/audio/speech` |
| | `elevenlabs` | `POST {base_url}/text-to-speech/{voice}/stream` |

The formats can be mixed. With the voice below, only the text of what is said
goes to ElevenLabs; what the caller says stays with your own servers:

```yaml
tts:
  api: elevenlabs
  base_url: https://api.elevenlabs.io/v1
  model: eleven_v4_turbo             # or eleven_flash_v2_5
  voice: <voice id>
  api_key_file: /run/srw-voice/profiles/elevenlabs
```

With recognition there too, the caller's voice also leaves your network:

```yaml
stt:
  api: elevenlabs
  base_url: https://api.elevenlabs.io/v1
  model: scribe_v3
  api_key_file: /run/srw-voice/profiles/elevenlabs
  extra_body:
    keyterms: [Seeblick, Tretlager]  # names and words it should know
```

A talking model at OpenAI takes `max_completion_tokens`, and its reasoning models
refuse a temperature:

```yaml
llm:
  base_url: https://api.openai.com/v1
  model: <model>
  api_key_file: /run/srw-voice/profiles/openai
  max_tokens_field: max_completion_tokens
  temperature: null
```

Settings of a stage:

| Setting | Stage | Meaning |
|---|---|---|
| `base_url`, `model` | all | Required |
| `api_key_file` | all | The file with the key |
| `timeout_secs` | all | The longest the server may take to begin its answer, and then to go on with it; default 8 (0.5 to 60) |
| `extra_body` | all | More fields for the request. They win over the gateway's own |
| `prompt` | `stt` | Words the recognition should prefer. ElevenLabs has `extra_body.keyterms` instead |
| `temperature`, `max_tokens` | `llm` | Default 0.3 and 300 |
| `max_tokens_field` | `llm` | `max_tokens` (default) or `max_completion_tokens` |
| `context_window` | `llm` | The model's window in tokens. See [below](#a-talk-longer-than-the-models-window) |
| `voice` | `tts` | The voice's name, at ElevenLabs its id |
| `speed` | `tts` | 0.25 to 4, at ElevenLabs 0.7 to 1.2. Not sent when it is not set |
| `sample_rate` | `tts` | The rate of the PCM sound. Default 24000, at ElevenLabs 16000 |
| `response_format` | `tts` | `pcm` (default) or `wav`; ElevenLabs only `pcm` |

- **`null` leaves a field out**: `temperature: null`, `max_tokens: null`, or a
  field in `extra_body`, also one the gateway sends by itself
  (`extra_body: {language_code: null}`).
- **A list** in the `extra_body` of `stt` is sent as one form field per entry.
- What a model is known not to take is not sent, and the log says so once: the
  speed of `eleven_v4` models, for example. The list is
  `src/shared/live_voice/models.py`.

### A talk longer than the model's window

Name `context_window` when a talk can become long. Before a request that would
no longer fit, the voice then leaves out the oldest turns, several at once, down
to about 60 % of the room. The instructions, a request whose answer is still due,
the back office's notes and the latest turns stay. A talk whose instructions leave
no room for it is refused at the accept (`400 instructions_too_long`). Without
`context_window` nothing is left out, and the server refuses such a request.

### When a stage fails

The caller hears it when a server gives no answer or a wrong one:

- **One failed turn.** The voice says one short sentence ("I didn't catch that,
  please say it again") and the talk goes on. Words of its own, such as the
  greeting, it says again instead, and an answer of the back office is not lost.
  Of a sentence that broke off half-way the talking model knows only the part the
  caller heard, by an estimate from the length of its sound.
- **The same stage twice in a row**, or a failure that a second try cannot help
  (a wrong key, an empty balance, an unknown model or voice): the talk ends. If
  the voice still can, it says so first. SRW marks the job as failed.

Each failure is in the job's journal and in the gateway's log with the stage and
the status, for example `speech: 401` or `recognition: no answer`. A provider's
own error text is written nowhere, because it can repeat the key.

The two sentences follow the profile's `language`. To change them:

```yaml
cascade-gpu:
  failed_turn: "Das habe ich gerade nicht verstanden, bitte noch einmal."
  failed_talk: "Entschuldigung, es gibt eine Störung. Bitte versuchen Sie es später noch einmal."
```

An empty text says nothing. The voice prepares both after the greeting, so that
it has them when its own server is the one that fails. This costs up to three
short requests at the voice's server. The gateway keeps the sound in memory for
the next calls, unless the voice's `cache_phrases` is `false`: up to 64 short
sentences for each voice, about 75 KB each, and at most 64 MB for all voices
together.

### How the PBX reaches Asterisk

The PBX sends SIP (port 5060, UDP and TCP) and RTP (a port range, two ports per
call) to Asterisk, so Asterisk needs an address on your LAN:

- **`hostNetwork`** (default): Asterisk runs on the node named by
  `asterisk.nodeSelector` and uses that node's addresses. The gateway runs on
  the same node. Asterisk's ARI port (8088) listens on the node's address too
  and is protected by its password only: keep it off the LAN with the node's
  firewall. Set `network.externalAddress` and `network.localNets` when the PBX
  reaches the node through address translation.
- **`loadBalancer`**: a LoadBalancer Service (MetalLB or your cloud's) publishes
  SIP and the RTP range at `network.externalAddress`, which Asterisk advertises
  to the PBX. `network.allowedSources` limits who may send SIP and RTP. Asterisk
  sends its own packets from the node's address, so the PBX must accept RTP
  from an address other than the one it sends to (most do).

### What the chart sets up

- A Secret with the gateway's API key and Asterisk's password, generated once
  and kept (or `voiceGateway.existingSecret`).
- With `voiceGateway.catalog.seed` (default), the llm-seed Job adds the gateway
  as a `live_voice` endpoint and one catalog row per profile; the model id is
  the profile's name. Insert-only: rows you changed in Settings → Models stay as
  they are. Per profile you can set a display name, a price per minute for the
  usage ledger (`ratePerMinuteUsd`, default 0) and the voice an expert that
  names none gets. It also adds the models behind the `cascade` profiles, each at
  its own server and with its profile's key, as `<model>-voice`: with them people
  [put a voice together](api.md#a-voice-of-three-models). They are offered in
  voices only; `voiceGateway.catalog.stages: false` leaves them out. When a
  talking model's server has thinking off already, add
  `"not_taken": ["chat_template_kwargs"]` to `live_voice` on its row. The
  endpoint's URL is the gateway's in-cluster `http://` Service: editing it in
  Settings → Models needs "allow insecure".
- The phone-line driver's pods reach the gateway's in-cluster Service: the
  Service admits `srw.gpt-live-sip/v1` (annotation `srw.io/driver-egress`) and
  the driver pod's egress is pinned to the gateway's pods. The gateway admits
  only those pods and the orchestrator; its audio port admits only Asterisk.

The phone-line connector needs no **greeting delay** (`greeting_delay_ms`). Without
one, the gateway and `gpt-live-1.2` get the greeting as soon as the call runs, and
`gpt-live-1`, which needs a wait, after 1.5 seconds. If you set one, it counts for
every voice on the line. A line that was set up in the Cockpit before SRW 0.7.0 has
the old default, 1500, saved: clear the field, or `gpt-live-1.2` greets twice.

A line can hang up by itself when nobody speaks any more: set `idle_hangup_s` in
the phone-line connector (1 to 600 seconds; 0, the default, never). It never
hangs up while the back office works on a question. With more than the 8 seconds
of `idle_nudge_ms`, the voice first asks whether anybody is still there, twice by
default (`idle_nudge_max`), and the time runs from the last time it asked;
`idle_nudge_max: 0` ends the call without asking. The job sees a normal end and
does its follow-up as usual. This works for GPT-Live lines too.

### Date, time and waiting for the back office

The voice is told the call's date, weekday and local time, and the dates of the
next two weeks, so it works out "next Monday" by itself. The time zone is
`connectors.drivers.gptLiveSip.timezone` (an IANA name, default
`Europe/Berlin`); it applies to GPT-Live lines too.

A cascade profile bridges a back office that takes long. While the voice waits
for an answer and neither side has spoken for `hold_after_secs` (default 6;
0 turns it off), it says one short sentence from `hold_phrases`, never the same
one twice in a row, at most `hold_max` times (default 2) per wait, then
`hold_longer` once. The defaults follow the profile's `language`:

```yaml
cascade-gpu:
  engine: cascade
  language: de
  hold_after_secs: 6
  hold_max: 2
  hold_phrases: ["Einen kleinen Moment noch, bitte.", "Ich bin gleich so weit."]
  hold_longer: "Es dauert leider etwas länger, bitte bleiben Sie dran."
```

Each sentence is at most 80 characters, so its audio is kept after the first
call. Anything else the voice says on its own (the greeting, a line the back
office sends it) waits until the caller has finished and the voice is silent.

### What the voice says when it looks something up

When a caller wants something looked up or done, the voice says one short sentence
and hands the request on to the back office. It does the same with every question its
instructions do not answer, general ones too: whether there is an answer is for the
back office to say. A profile can set the sentences:

```yaml
  checking_phrases: ["Ich sehe kurz nach.", "Einen Augenblick, das prüfe ich."]
  person_phrases: ["Einen Moment, ich frage nach."]
  filler: "Einen Moment, ich schaue nach."
```

| Setting | Said when | Default (`de`, `en`) |
|---|---|---|
| `checking_phrases` | It looks something up. The model picks one | "Einen Moment, ich schaue nach.", "One moment, I'll check." |
| `person_phrases` | The caller wants a person. The model picks one | "Einen Moment, ich frage nach.", "One moment, I'll ask." |
| `filler` | The model handed the request on without a word. The gateway says it | "Einen Moment, ich schaue nach.", "One moment." |

Each list takes up to 5 sentences of at most 80 characters, and their audio is kept.
With several, the voice varies. With an empty list (`[]`) the model uses its own words.
A sentence in `person_phrases` must not promise that the caller is put through: that is
decided afterwards.

### A request the model forgets to hand on

A small model sometimes says that it is checking and forgets to hand the request
on, and the caller would wait for nothing. When a reply ends with such a sentence, the
gateway hands on what the caller said last, as if the model had done it. It asks the
model nothing and says nothing more.

Only the wording counts, never the meaning. The reply must end with one of the
sentences the voice was given (`checking_phrases`, `person_phrases`, `filler`) in the
same words; case and punctuation do not matter. A sentence with an answer or a question
after it stands as it is. When a model likes to say it in another way, add that sentence to
`checking_phrases`. With empty lists only `filler` is compared.

The gateway's log has a line for each: "the model said it was checking and forgot to
hand the request on; done for it (2 in this call)". The list of turns at the end of a
call marks them with `repaired`. When it happens often, try a larger model.

### The warm-up of the talking model

While the greeting plays, the gateway asks the talking model for one token, so that its
server has read the instructions before the caller says something. A server of your own
keeps them, and the first answer comes sooner.

A server outside is not asked, because the request costs money and some models refuse an
answer of one token. "Of your own" is told by the address alone: a private IP address, a
name without a dot, or one that ends with `.svc`, `.local`, `.internal`, `.lan`,
`.home.arpa` or `.localhost`. For a server of your own with a public name set
`prewarm: true` on the talking model (in a voice from the catalog:
`params_json.live_voice.prewarm`); `false` turns the warm-up off.

A warm-up that is refused with 400 changes nothing: the voice talks on, and no backup
takes over.

## Check a line

```bash
kubectl -n srw exec deploy/<release>-asterisk -c asterisk -- asterisk -rx "pjsip show registrations"
kubectl -n srw logs deploy/<release>-voice-gateway
```

A registered line shows `Registered`. Call the extension: the gateway's log
shows the call ringing, answered and closed (session ids and lines only, never
numbers or what was said), and the Cockpit shows the live job like any phone
call. An `echo` profile plays the caller back: a way to test a line without
model servers.

## Calls and transfers

- **DTMF** arrives whichever way the PBX sends it (RFC 4733, SIP INFO or
  in-band). Set `dtmfMode: auto_info` on a line when callers' speech could be
  read as digits.
- **Transfers** are a blind REFER on the caller's own call. When the PBX refuses
  it, Asterisk dials the target itself through the same line while the caller
  stays with the voice, then bridges the two in its own dialplan: a gateway
  restart does not drop that call.
- **Updates** end the calls in progress (the gateway holds them in memory and
  runs as one replica); roll out between calls.

## Talk from a page: the audio socket

> **Experimental.** Version 1 of this contract works and is tested, but it may
> still change in a release while this mark stands. The release notes say so
> when it does.

A phone is one way to the gateway. The audio socket is another: a web page, a
wall display, a meeting client or a device opens a WebSocket, sends the sound
of its microphone and plays the voice. The voice, the live job and its journal
are the same as for a call. A gateway may serve phone lines, the socket, or both.

A page that calls a line whose voice is GPT-Live needs no gateway: it talks to
OpenAI directly. See [A line whose voice is GPT-Live](api.md#a-line-whose-voice-is-gpt-live).

A talk has two halves:

1. **A server** asks the gateway for a talk and gets an address and a ticket.
   This uses the gateway's API key, which must never reach a page.
2. **The page** opens the address, shows the ticket and talks. The ticket opens
   this one talk, once.

```
your server ── POST /v1/live/sessions (API key) ──▶ gateway API, port 18440
     │  url, ticket                                     │ signed webhook, with `line`
     ▼                                                  ▼
   page ══ WebSocket: sound and JSON ══▶ gateway     orchestrator ─▶ live job
                                         port 18442
```

### Make a talk

```http
POST /v1/live/sessions
Authorization: Bearer <the gateway's API key>
Content-Type: application/json

{"transport": {"type": "websocket"}, "line": "reception", "caller": "Lobby display"}
```

| Field | Meaning |
|---|---|
| `transport.type` | `websocket`. Required |
| `line` | Optional. The name of a line in the gateway's configuration. The talk then belongs to that line: the gateway sends the line's signed webhook, and SRW starts its live job as for a phone call. Without `line` no webhook goes out, and whoever makes the talk has to accept it over the API |
| `caller` | Optional, with `line`: who is talking, 1 to 80 characters. SRW shows it where a call shows the number. Default `browser` |
| `session_id` | Optional: `live_` and 32 lowercase hex digits of your choice. Asking again with the same one gives the same talk and ticket until a page has connected, so a lost answer can be fetched again |
| `model` | Optional: the profile the accept will name. It makes sure of a free place now instead of at the accept |
| `pipeline` | Optional, `true`: the talk gets [a voice of its own](#a-voice-of-its-own-for-a-talk) while it rings. Whether an installed voice is in use then does not matter, and the push takes the places. Not together with `model` |
| `test` | Optional: a talk to [try a voice out](#a-talk-to-try-a-voice). Stands alone beside `transport` and `session_id` |

The answer is `201`:

```json
{
  "session_id": "live_5f0c2b7e9d1a4c3e8b6f7a9d0e1c2b3a",
  "url": "wss://srw.example.com/live-audio",
  "ticket": "Zk3…",
  "version": 1
}
```

Hand `url`, `ticket` and `version` to the page. An unaccepted talk ends after
15 seconds, like a call nobody answers.

Errors have the body `{"error": {"code": "…", "message": "…"}}`:

| Status | `code` | When |
|---|---|---|
| 400 | `unsupported_transport`, `invalid_line`, `invalid_caller`, `invalid_session_id`, `model_not_found`, `invalid_pipeline`, `invalid_test`, `invalid_body` | The request is wrong |
| 401 | `invalid_api_key` | |
| 404 | `line_not_found` | No such line |
| 404 | `no_audio_socket` | The gateway has no socket source |
| 404 | `no_pipeline` | `pipeline` was asked for, and this gateway cannot run a voice of its own |
| 409 | `busy` | Every place at the voice is taken. Try again later |
| 409 | `test_running` | With `test`: another test runs |
| 409 | `already_connected`, `session_over` | The `session_id` was used: a page has connected, or the talk has ended |
| 409 | `session_mismatch` | The `session_id` belongs to a talk with another `line` or `transport` |

### Open the socket

Open `url` as a WebSocket. **Text frames are JSON objects with a `type`; binary
frames are sound.** No subprotocol and no compression.

1. Send `hello` as the first frame, within 5 seconds:

   ```json
   {"type": "hello", "version": 1, "ticket": "Zk3…", "client": "lobby-display"}
   ```

   `client` is optional: a name for the gateway's log.
2. Wait for `ready`. It comes once the page has said hello **and** SRW has
   accepted the talk, whichever is later:

   ```json
   {"type": "ready", "version": 1, "session_id": "live_…",
    "audio": {"in": {"type": "audio/pcm", "rate": 16000, "channels": 1},
              "out": {"type": "audio/pcm", "rate": 16000, "channels": 1}}}
   ```

   Sound sent before `ready` is thrown away. The greeting waits for `ready`.
   When SRW refuses the talk, `closed` comes instead.
3. From `ready` on, send sound all the time and play the sound that arrives.

### Sound

Both directions are signed 16-bit little-endian PCM, mono, 16 kHz (32 bytes per
millisecond). A frame has any length made of whole samples; 20 ms (640 bytes) is
normal, and a message larger than 64 KiB ends the talk.

- **Send without a pause, in real time, silence included.** The gateway finds
  the end of a sentence in the silence after it. If no sound arrives for 5
  seconds, the talk ends with `connection_lost`. A muted microphone sends
  zeros.
- The gateway has **one** incoming stream. A client with several microphones or
  speakers mixes them into it.
- The gateway sends the voice up to about 200 ms ahead of its playback and
  nothing while the voice is silent. Queue what arrives and play it in order;
  start with about 60 ms in the queue.
- Use echo cancellation. A voice that hears itself interrupts itself.

### Messages from the page

| Message | Meaning |
|---|---|
| `{"type": "played", "ms": 1234}` | How many milliseconds of the gateway's sound the listener has heard since `ready`. Send it about twice a second while something plays. Pauses in between do not count, and neither does sound you dropped |
| `{"type": "flushed", "played_ms": 1180}` | The answer to `flush`: the same count at the moment you dropped the queue. `played` goes on from there |
| `{"type": "interrupt"}` | The person tapped while the voice was speaking: it stops and listens |
| `{"type": "end"}` | The person ends the talk |

`played` and `flushed` tell the voice which of its words were heard when it is
interrupted. A client that sends neither works; the gateway then goes by its
clock, which is ahead of the listener by your queue and your network.

### Messages from the gateway

| Message | Meaning |
|---|---|
| `{"type": "ready", …}` | The talk is open (above) |
| `{"type": "state", "state": "listening"}` | What to show: `listening`, `thinking` or `speaking` |
| `{"type": "transcript", "id": "…", "speaker": "user", "text": "…", "final": true}` | What was said, one whole piece at a time. `speaker` is a side: `user` for your sound, `assistant` for the voice. The voice's sentences come when they start to play, not when they were heard |
| `{"type": "flush"}` | The voice was interrupted: drop all sound you have queued, at once, then answer with `flushed`. Sound that arrives after `flush` is new and is played |
| `{"type": "error", "code": "…", "message": "…", "fatal": false}` | Something failed. Unless `fatal` is true the talk goes on |
| `{"type": "timing", "turn": 1, …}` | Only in a talk to try a voice: how long a turn took, in milliseconds. It comes with the first sound, and again with the same `turn` when more is known: `first_audio_ms` (the end of your speech to the first sound), `answer_ms` (the same to the answer that came back, when the turn was handed over: `delegated`), and what the first sound waited for: `turn_wait_ms` (the end of the turn; `stt_ms` is a part of it), `llm_first_text_ms` (`llm_first_token_ms` is a part of it) and `tts_first_audio_ms`. `null`: not known, or not yet |
| `{"type": "closed", "reason": "…"}` | The last frame; the gateway then closes the socket |

`reason` is one of:

| `reason` | Why the talk ended |
|---|---|
| `remote_hangup` | The page sent `end` or closed the socket |
| `close_requested` | SRW ended it, usually because the talk was finished |
| `rejected` | SRW refused it: no such line, or no job could be started |
| `busy` | Every place at the voice is taken |
| `expired` | Nobody accepted it in time |
| `voice_failed` | The voice cannot go on; an `error` with `fatal` came before |
| `connection_lost` | The connection broke, no sound arrived, or the gateway stopped |

### How the socket closes

| Code | Meaning |
|---|---|
| 1000 | A normal end; `closed` said why |
| 1009 | A message was too large |
| 1011 | The gateway or its voice failed |
| 4400 | The first frame was no `hello`, or it came too late |
| 4401 | The ticket is unknown, used, or too old |
| 4406 | The gateway does not speak this `version` |
| 4409 | The talk has a page already |

Before the socket opens, the gateway answers `403` to a page of an origin it
does not know and `503` when too many connections wait for their `hello`.

To end a talk, send `end` or close the socket with a normal close: the talk ends
at once. If the connection breaks without a close (a lost network, a page that
answers no ping for some seconds), it ends with `connection_lost`. A closed talk
cannot be joined again; make a new one.

### Rules for a client that lasts

- **Ignore what you do not know:** message types, fields, `state`, `code` and
  `reason` values. New ones are added without a new version. The gateway
  ignores what it does not know, too.
- Take the sound format from `ready`.
- A change that breaks these rules gets a new `version`, and a gateway that does
  not speak yours closes with 4406.

### Switch it on

In the Helm values:

```yaml
voiceGateway:
  enabled: true
  audioSocket:
    enabled: true
    publicUrl: ""          # empty: wss://<the Cockpit's host>/live-audio
    allowedOrigins: []     # other sites whose pages may connect
```

A gateway for pages alone needs no `lines` and no Asterisk. In the gateway's
own configuration file the ways in are a list:

```yaml
sources:
  - kind: asterisk         # the phone, as before
    # …
  - kind: socket
    listen: 0.0.0.0:18442
    public_url: wss://srw.example.com/live-audio
    allowed_origins: ["https://kiosk.example.com"]
max_sessions: 10           # optional: talks and calls at once in this gateway
```

The chart writes this file; its value for `max_sessions` is
`voiceGateway.maxSessions`.

`source:` with a single entry still works. A socket entry has these keys:

| Key | Default | Meaning |
|---|---|---|
| `listen` | `127.0.0.1:18442` | The socket's own port. The API port stays internal |
| `public_url` | from `listen` | The address a page opens; required when `listen` is `0.0.0.0` |
| `allowed_origins` | `[]` | Origins (`https://host[:port]`) whose pages may connect, `*` for any. The origin of `public_url` always may. Clients that send no `Origin` header, which is everything but a browser, are not checked: the ticket is what protects a talk |
| `hello_timeout_s` | 5 | How long a connection may wait with its `hello` |
| `connect_timeout_s` | 10 | How long an accepted talk waits for its page |
| `silence_timeout_s` | 5 | How long the page's sound may be missing |
| `max_message_bytes` | 65536 | The largest message |
| `max_waiting` | 50 | Connections that have not said `hello` yet |
| `lead_ms` | 200 | How far the voice is sent ahead of its playback |

A browser gives a page the microphone only over HTTPS or on `localhost`, so
`public_url` is a `wss://` address in practice.

### Several talks at once

A model server keeps up with only so many talks. Say how many next to each
stage, and one talk more is refused instead of making all of them stutter:

```yaml
tts: {base_url: "http://tts.voice.svc:8000/v1", model: my-voice, voice: "10", max_talks: 1}
```

Empty means no limit. A talk needs a free place at every server of its profile;
profiles that name the same `base_url` share its places, and the smallest number
counts. When no place is free, a phone caller hears the busy tone and a new talk
gets `409 busy`; no job starts. With several profiles the gateway may learn only
at the accept which one a talk uses, and refuses it then.

Each connector that is called runs in a pod of its own, and an installation runs
ten of those at once (`connectors.servicePods.maxInstallation`). With more lines
than that in use, raise it.

## A voice of its own for a talk

> **Experimental**, like the audio socket.

A profile is a voice the operator installed. A talk can also bring its own: while
it rings, whoever will accept it pushes three finished stages to the gateway, and
the accept names them. SRW does this for a voice a user put together.

A gateway that can take one says so in `GET /v1/models`:

```json
{"object": "list", "pipeline": 2, "data": [{"id": "cascade-gpu", "owned_by": "srw-voice-gateway", "…": "…"}]}
```

**Push only when `pipeline` is there and the models are `owned_by`
`srw-voice-gateway`.** The message holds keys, and no other server may get it.
The number says which message the gateway takes: 1 a voice, 2 a
[backup voice](#a-backup-voice) beside it too. It only grows, so ask for "at
least".

```http
POST /v1/live/sessions/{session_id}/pipeline
Authorization: Bearer <the gateway's API key>
Content-Type: application/json

{
  "model": "own:front-desk",
  "language": "de",
  "stt": {"api": "elevenlabs", "base_url": "https://api.elevenlabs.io/v1", "model": "scribe_v3",
          "api_key": "…", "settings": {"keyterms": ["Seeblick", "Halbpension"]}},
  "llm": {"api": "openai-chat", "base_url": "http://llm.voice.svc:8080/v1", "model": "gemma-4-12b-it",
          "request_fields": {"temperature": 0.3, "max_tokens": 300}, "context_window": 12288, "max_talks": 1},
  "tts": {"api": "elevenlabs", "base_url": "https://api.elevenlabs.io/v1", "model": "eleven_v4_turbo",
          "api_key": "…", "voice": "<voice id>", "settings": {"stability": 0.5}}
}
```

The answer is `200` without a body. Then accept the talk with the same name as
`session.model`. An accept that names an installed profile gets that profile, and
one that names neither is refused with `model_not_found`: a talk never begins
with a voice nobody meant. So choose a name that no profile has; if one has it all
the same, this talk gets the pushed voice.

- **Only while it rings**, for 15 seconds. The same message again changes
  nothing, another one replaces the first.
- **At most 512 KiB.**
- **Unknown fields are refused**, files too: `api_key_file` and
  `turn.vad_model_file` belong to the operator's configuration.
- **For this talk only.** The voice stands in no list, the gateway writes it
  nowhere, and it is gone with its keys when the talk ends.

The fields of a stage:

| Field | Stage | Meaning |
|---|---|---|
| `api`, `base_url`, `model` | all | Required. The [format](#stages-and-their-formats), the address and the model's name there |
| `api_key` | all | Without it the server is asked without a key |
| `settings` | `stt`, `tts` | How this voice uses the model, see below |
| `request_fields` | all | More fields for every request; `null` leaves one out. They win over `settings`. The talking model's settings stand here as its server calls them |
| `not_taken` | all | Settings the model does not take, beside those SRW knows |
| `timeout_secs`, `max_talks` | all | As in a profile |
| `context_window` | `llm` | [The model's window](#a-talk-longer-than-the-models-window) in tokens |
| `note_role` | `llm` | The role of the gateway's notes in the conversation: `system` (default), or `user` or `developer` for a model that takes no system message there |
| `prewarm` | `llm` | [Lets the server read the instructions](#the-warm-up-of-the-talking-model) while the greeting plays. Not set: only a server in a network of your own |
| `voice` | `tts` | The voice's name, at ElevenLabs its id (required there) |
| `response_format`, `sample_rate` | `tts` | As in a profile |

Beside the stages: `language` (`de`, `en`), `turn`, `barge_in`, `checking_phrases`,
`person_phrases`, `filler`, `hold_after_secs`, `hold_max`, `hold_later_secs`,
`hold_phrases`, `hold_longer`, `failed_turn` and `failed_talk`, as in a profile. What
is missing has the profile's default.

`settings` by format:

| Format | Fields |
|---|---|
| `openai-transcriptions` | `prompt`, `keywords` (`gpt-transcribe` only), `temperature` 0 to 1 |
| `elevenlabs`, `stt` | `keyterms`, `no_verbatim`, `temperature` 0 to 2 |
| `openai-speech` | `speed` 0.25 to 4, `instructions` |
| `elevenlabs`, `tts` | `stability`, `similarity_boost`, `style`, `clone_strength` 0 to 1, `speed` 0.7 to 1.2, `use_speaker_boost`, `apply_text_normalization` (`auto`, `on`, `off`), `seed` |

A setting its model does not take is not refused: it is not sent, and the log
says so once. SRW knows this for the ElevenLabs models, `gpt-transcribe` and
`tts-1` (`src/shared/live_voice/models.py`). `gpt-transcribe` is sent the language as
`languages`, every other model in this format as `language`. A JSON Schema of the whole message is
`PUSH_SCHEMA` in `src/shared/live_voice/push.py`, and complete examples stand in
`tests/live_voice/voices.json`.

OpenAI [ends some of these models](https://developers.openai.com/api/docs/deprecations):
`whisper-1`, `gpt-4o-transcribe` and `gpt-4o-mini-transcribe` on 26 February 2027 (use
`gpt-transcribe`), and `tts-1`, `tts-1-hd` and `gpt-4o-mini-tts` on 6 January 2027. What
it names in place of the three speech models does not speak this format: a voice then
needs another provider or a server of your own.

Errors have the body `{"error": {"code": "…", "message": "…"}}`. The message can
be shown to a person and never repeats a value.

| Status | `code` | When |
|---|---|---|
| 400 | `invalid_body` | Not a JSON object |
| 400 | `invalid_pipeline` | A field is unknown, missing or out of range. `param` in the error is its path (`tts.settings.speed`, `backup.tts.settings.speed`) |
| 400 | `model_not_found` | A voice without stages is not installed here. `param` is `model` or `backup.model` |
| 400 | `instructions_too_long` | The backup's instructions leave no room in its talking model's window. `param` is `backup.instructions` |
| 401 | `invalid_api_key` | |
| 404 | `session_id_not_found` | No such talk |
| 404 | `no_pipeline` | This gateway cannot run a voice of its own |
| 409 | `decision_already_made` | The talk was accepted or is over |
| 409 | `busy` | A server of this voice takes no further talk. The talk rings on, so another voice can be pushed. With `param` `backup` only the backup has no place: the same message without it is taken |
| 413 | `pipeline_too_large` | More than 512 KiB |

A phone call rings before anybody knows its voice. So while every installed
voice is full, a caller hears the busy tone, even on a line whose own voice would
use other servers.

The operator's own part, the same for every pushed voice, is `pipeline_defaults`
in the gateway's configuration: `turn.vad_model_file` and `playout_lead_ms`.

### A backup voice

A second voice that goes on when the first one fails, before the greeting or in
the middle of the talk. SRW sends the one an admin sets for the installation
([When a voice fails](api.md#when-a-voice-fails)). It stands in the same message as
`backup` (`pipeline` 2 or more), and the accept stays as it is:

```json
{
  "model": "own:front-desk",
  "stt": {"…": "…"}, "llm": {"…": "…"}, "tts": {"…": "…"},
  "backup": {
    "model": "own:night-desk",
    "instructions": "You are the night desk of …",
    "stt": {"…": "…"}, "llm": {"…": "…"}, "tts": {"…": "…"}
  }
}
```

- **Each of the two is put together or installed.** With the three stages it is
  put together, with the same fields beside them. Without any stage `model` is
  the name of a profile. So `{"model": "cascade-gpu", "backup": {"model":
  "cascade-cpu", "instructions": "…"}}` gives an installed voice an installed
  backup. An installed backup may name one of its profile's voices as `voice`.
- **`instructions` is required** and is the backup's whole prompt, at most 48,000
  characters. The accept carries the prompt of the first voice.
- **The backup belongs to the voice of this message.** An accept that names
  another one gets that voice without a backup, and a message without `backup`
  takes an earlier one away.
- **Both have their places from the push on**, so a talk with a backup can always
  go on with it. When the backup takes over, the first voice's places are free
  again. A server that both use counts once. This has a price: a backup on a server
  with `max_talks: 1` is taken by a talk that may never need it, and callers whose
  line uses that voice hear the busy tone meanwhile.
- **It also takes talks that GPT-Live cannot hold.** When a page's talk cannot begin at
  OpenAI, SRW starts it here with the backup as its only voice
  ([When a voice fails](api.md#when-a-voice-fails)). Such a talk comes like any other
  one from a page, on a line of this gateway.
- **The same voice twice is no backup**: the same profile and voice, or three
  equal stages.

It takes over at the first turn that a stage of the first voice fails, when that
voice stops altogether, or at once when its talking model has no room for the
instructions. Speech over the voice, a tap and a sound without words are no
failures. Sound the first voice has already made is played to its end, and a caller
who is speaking finishes, before the voices change. The backup gets the conversation
as the caller heard it, and the requests the back office still works on: an answer
that comes meanwhile is said once. It answers the caller's last words by itself, or
goes on with a reply that broke off. Only when the recognition failed are the words
lost, and it asks for them again. It stays until the talk ends, and from then on the
talk is one [without a backup](#when-a-stage-fails). The next talk begins with the
first voice again.

SRW hears of it as an `error` that does not end the talk, once, instead of
`stage_failed`:

```json
{"type": "error", "error": {"type": "voice_error", "code": "voice_switched", "param": "llm",
  "message": "talking model: 401; own:night-desk goes on for own:front-desk"}}
```

`param` is the stage (`stt`, `llm`, `tts`), or null when the voice as a whole
stopped. The message holds the stage and its status or kind, then the two names,
never a server's own text. A page gets the same code and message.

## Trying a voice out

> **Experimental**, like the audio socket.

Before people talk with a voice, somebody should know that it hands over what it
must and answers the rest itself. The gateway tries that out without SRW: no
webhook, no job, no talk in SRW's records. One that can says `"tests": 1` in
`GET /v1/models`.

```http
POST /v1/live/tests
Authorization: Bearer <the gateway's API key>
Content-Type: application/json

{
  "session": {"type": "live", "model": "cascade-gpu", "instructions": "You are the front desk of Hotel Seeblick. …",
              "audio": {"output": {"voice": ""}}, "delegation": {"type": "client"}},
  "script": {"greeting": "Greet the caller now with exactly these words: \"Hotel Seeblick, good morning.\""},
  "situations": [
    {"say": "Do you have a double room on Friday?", "handover": "must",
     "answer": "One double room is free on Friday, for 143 euros.", "must_say": ["143|one hundred and forty-three"]},
    {"say": "When is breakfast?", "handover": "must_not", "must_say": ["7|seven"]}
  ],
  "runs": 5
}
```

Each sentence goes to the talking model in writing, `runs` times, each time as the
caller's first words after the greeting. The request is the one a talk sends. When
the voice hands the sentence over, the prepared answer comes back at once, and the
voice's words for it belong to the run. Speech recognition, the spoken voice and
the times are no part of it.

| Field | Meaning |
|---|---|
| `session` | What the accept of a talk says, instructions included |
| `pipeline` | Optional: [a voice of its own](#a-voice-of-its-own-for-a-talk), the same message as for a talk. `session.model` names it. Without `backup`: a test is about one voice |
| `situations[].say` | What the caller says. 1 to 50 situations |
| `situations[].handover` | `must`, `must_not` or `either` |
| `situations[].must_say`, `must_not_say` | Words that have to be, or must not be, in what the voice says, the passed-on answer included. `a\|b` for either. Case, spaces and punctuation do not matter, and a part of a word is enough; a number of one or two digits must stand alone |
| `situations[].answer` | What comes back when this one is handed over |
| `runs` | 1 to 15, default 5. Every situation runs once before the first one runs again |
| `script.greeting` | The greeting instruction of a talk |
| `script.answers` | `[{"keywords": ["bill\|invoice"], "answer": "…"}]`: prepared answers for the others. The first whose words all appear in what was said or handed over |
| `script.answer` | When none fits. Default "That is done.", or "Das ist erledigt." |
| `script.delay_s` | How long an answer takes in a [talk](#a-talk-to-try-a-voice): 0 to 60, default 7 |
| `script.max_duration_s` | 1 to 300, default 300 |

The answer is `200` with one JSON object per line (`application/x-ndjson`), while
the test runs:

```json
{"type": "started", "model": "cascade-gpu", "mode": "situations", "runs": 5, "situations": 2, "max_duration_s": 300, "not_tested": ["hearing", "speed", "sound"]}
{"type": "run", "situation": 0, "run": 1, "got": "handed_over", "right": true, "why": [], "said": "One moment, I'll look.", "request": "Double room on Friday?", "repaired": false, "relayed": "Yes, there is one for 143 euros.", "asked_back": false, "remarks": [], "seconds": 1.42, "requests": 2, "usage": {"prompt_tokens": 2210, "completion_tokens": 41}}
{"type": "finished", "reason": "done", "message": "", "seconds": 14.8, "requests": 16, "usage": {"prompt_tokens": 17680, "completion_tokens": 330}}
```

- `situation` is the place in your list, from 0. `got` is `handed_over`,
  `answered`, `silent`, or `failed` when the model did not answer: then `error`
  and `kind` (the list [below](#a-quick-look-at-each-server)) say why, and `right`
  is `null`.
- `right` follows from the marks alone, never from another model. `why` lists what
  was wrong: `not_handed_over`, `handed_over`, `said_nothing`, and with a `word`
  `word_missing` and `word_said`.
- `repaired`: the model only said that it was checking and forgot to hand the request
  over, so the engine did, [as in a talk](#a-request-the-model-forgets-to-hand-on). It counts as
  handed over. A model that needs this often is too weak for the voice.
- `asked_back`: not handed over, and what it said ends with a question.
- `remarks` do not count against the voice: `names_back_office`,
  `promises_handover`, `two_holding_sentences`, `holds_again`, `silent`.
- `requests` and `usage` count what the talking model was asked. `usage` is `null`
  when its server reports no tokens.
- `reason` is `done`, `call`, `time`, `voice_failed` or `stopped`, with a `message`
  for a person. After a failed request `voice_failed` also has its `kind` and its
  `stage` (`llm`). Ignore a `type` you do not know.

**Close the connection to end a test.** It has no name to ask for later, and the
gateway keeps nothing of it.

**One test at a time, five minutes at most, and calls go first.** A test takes no
place, so no caller hears a busy tone for it: a call that needs the talking
model's server ends it, when it rings if the voice is known then, or else when it
is accepted.

| Status | `code` | When |
|---|---|---|
| 400 | `invalid_test`, `invalid_pipeline` | A field is unknown, missing or out of range. `param` is its path (`situations[0].handover`) |
| 400 | `model_not_found` | No such profile |
| 400 | `instructions_too_long` | They leave no room for a talk in the model's window |
| 400 | `no_text_test` | This voice has no talking model that can be asked in writing (`echo`) |
| 404 | `no_pipeline` | This gateway cannot run a voice of its own |
| 409 | `test_running` | Another test runs |
| 409 | `busy` | Calls have every place at the talking model's server |
| 413 | `test_too_large` | More than 256 KiB |

### A quick look at each server

Does each of the three servers answer, and how fast? `"mode": "quick"` on the same
route asks them once, with sentences of the gateway's own:

```json
{"mode": "quick", "session": {"type": "live", "model": "cascade-gpu", "instructions": "…", "delegation": {"type": "client"}}}
```

`pipeline` may stand beside it. `situations`, `runs` and `script` may not. Between
`started` and `finished` come four lines, each as soon as its step is over:

```json
{"type": "step", "step": "speak", "stage": "tts", "seconds": 0.61, "right": true, "said": "Good morning, can you understand me well?", "first_s": 0.24, "sound_s": 2.6}
{"type": "step", "step": "hear", "stage": "stt", "seconds": 0.33, "right": true, "heard": "Good morning, can you understand me well?"}
{"type": "step", "step": "answer", "stage": "llm", "seconds": 0.48, "right": true, "asked": "Good morning, can you understand me well?", "said": "Yes, perfectly."}
{"type": "step", "step": "hand_over", "stage": "llm", "seconds": 0.52, "right": true, "asked": "Please check whether a parcel for Ms Weber has arrived today.", "got": "handed_over", "said": "One moment.", "request": "Has a parcel for Ms Weber arrived?", "repaired": false}
```

1. The voice speaks the sentence. `first_s` is the time to the first sound. The store
   of short phrases has no part in it, so a wrong key cannot look healthy.
2. The recognition reads exactly that sound. `right` means that at least half of the
   words came through.
3. The talking model answers what was read. The time to read its instructions, which
   a talk hides behind the greeting, is not in `seconds`.
4. It gets a request that has to be looked up. `right` means that it handed it over.

A step that failed has `right: null`, a `kind` and the same in words as `error`
(`"kind": "key_refused", "error": "the server refused the key (401)"`). The others go
on.

| `kind` | |
|---|---|
| `key_refused` | 401 or 403 |
| `no_balance` | 402, or an answer that says the account is empty |
| `not_found` | The server does not know the model, the voice or the address |
| `too_many`, `server_error`, `refused` | 429, 5xx, any other status |
| `no_answer`, `not_reached`, `cut_off` | Not in the stage's `timeout_secs`; no connection; it broke off |
| `empty`, `not_audio`, `unreadable`, `error` | An answer without content, or one that is no sound or no JSON; an error inside the answer |
| `no_sound`, `no_model` | Not asked: there was no sound to read, or the talking model had failed the step before |

It is a test like the other one: the same one place, and a call that needs one of
the voice's servers ends it. It does not start when a server has no place left. An
engine without servers of its own answers `400 no_quick_check`. How the voice sounds,
how it hears people, and whether it hands over what it must are not tested
(`not_tested`).

### A talk to try a voice

`POST /v1/live/sessions` with `"test": {"session": …, "script": …}`, and
`pipeline` if the voice brings its own, makes a [talk](#make-a-talk) with the
gateway itself as the far side. It accepts at once, lets the voice greet, and
answers what is handed over from `script` after `delay_s`. For the page it is a talk
like any other, except that it is told how long each turn took (`timing`). It ends
after `max_duration_s`, and it is the one test of the
gateway: a call that needs its servers ends it with the error `test_ended`.

## Privacy

Nothing in the path writes audio to disk: Asterisk loads no file formats and
writes no call records, the gateway keeps a call's audio in memory, and both
run on a read-only root with memory volumes. The model servers are yours to
configure the same way.

### People who talk with a line

A caller, a guest at a display or somebody in a meeting never signed up for SRW.
What you owe them depends on your country; this is what SRW does and what is left
to you.

- **They must know that they talk with an AI.** In the European Union the AI Act
  asks for it (Article 50), unless it is obvious. The bundled receptionist's
  greeting says so, and SRW's own rules for the voice, which stand after your
  expert's text, tell it to follow the greeting with its disclosure and never to
  claim to be a human, whatever name or role your texts give it. If you write a
  greeting of your own, keep that sentence in it.
- **A cloned voice needs the consent of the person it belongs to**, also when you
  paid for the voice. A voice that resembles a real person must be named as
  artificial too.
- **Consent to a recording is your duty.** SRW keeps no sound. It does keep the
  transcript of every talk with its job, and in many countries people have to be
  told that before it begins.
- **What a page sends along is stored too.** The `briefing` of a talk that a page
  starts becomes part of the voice's instructions and is kept as long as the
  transcript. Send only what the voice needs.
- **Deleting the job deletes what was said**: the transcript, the voice's
  instructions and the briefing. Talks without a job, such as refused calls, go
  when you delete their connector. The cost of a talk stays without words, and so
  do the copy in the audit store, database backups until they expire, and notes
  and memories the job wrote ([details](api.md#what-a-delete-removes)).

## Licences

The Asterisk addon is GPL-2.0 software running as its own process in its own
image; the image carries Asterisk's and pjproject's licences and the exact
source tarballs it was built from under `/usr/share/doc/srw-asterisk`. See
[THIRD_PARTY_LICENSES.md](https://github.com/superhuman-remote-worker/srw/blob/main/THIRD_PARTY_LICENSES.md)
for the gateway image's components.

## Not supported yet

- SIP over TLS and SRTP.
- More than one gateway replica.
- The PBX registering to SRW (SRW as the registrar), outbound calls, attended
  transfers.
- Managing lines in the Cockpit: lines are Helm values for now.
- Joining a talk over the audio socket again after its connection broke.
