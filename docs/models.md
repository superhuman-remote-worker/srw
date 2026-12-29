---
title: Models
description: The four model roles SRW needs before jobs and sessions can start, how to choose an embedding model, the one-key OpenRouter setup and a fully self-hosted one.
---

# Models

SRW keeps its models in a catalog in its database. Each catalog row names a
model, the provider or endpoint that serves it, and the roles (capabilities) it
fills. Until four roles each have an enabled model and a default, SRW refuses
to create jobs and sessions: `POST /api/jobs` and `POST /api/persistent/threads`
answer `503` with `system_not_ready`, and the Cockpit shows what is missing.

No particular provider is required. Every role can be served by your own
OpenAI-compatible server, so SRW can run without any cloud model provider (see
[Fully self-hosted models](#fully-self-hosted-models)).

The shortest way to satisfy all four is one [OpenRouter](https://openrouter.ai)
API key. The local development overlay ships with that setup. You only paste the
key.

## The four required roles and optional picture search

| Role | What SRW uses it for | What the model must do |
| --- | --- | --- |
| `chat` | The model an expert works with in jobs and sessions: the conversation, tool calls and code. | Any chat model with tool calling. |
| `auxiliary` | Background work on its own budget: extracting memories, curating knowledge, naming sessions, and summarizing a conversation that has grown too long. If a separate auxiliary model is unreachable, SRW falls back to the main model. | Any chat model. The same row can serve `chat` and `auxiliary`. |
| `embedding` | Vectors for memory recall, knowledge-base search and citations. | Return vectors with 1 to 4,096 numbers (see below). |
| `rerank` | Reorders recalled memories by relevance before they reach the model. | Serve a Cohere-shaped `POST <base_url>/rerank` that takes `{model, query, documents}` and returns `results[].index` and `results[].relevance_score`. |
| `media_embedding` (optional) | [Picture search](#search-in-pictures) in knowledge bases. | Read a picture and a question into the same vector space. May share a row with `embedding` only. |

Rerank is required for the same reason embedding is. The memory pipeline always
runs the reranker, and a reranker that cannot reach its endpoint fails every
turn. SRW therefore refuses to start work without one. The same check also
wants an application default expert for jobs and one for sessions. SRW seeds
both at startup.

Other roles are optional:

- `vision` describes images. Configure this role for tools that need a separate
  vision model. A chat model that can see images can also read them directly.
- `whisper` (speech to text) and `tts` (read aloud). The audio features stay off
  until these exist. At an ElevenLabs endpoint, **Discover available models**
  lists the account's models that speak, plus their speech recognition, and adds
  all or some of them. A recognition added this way is offered only where a
  voice is put together: dictation does not speak ElevenLabs' format.
- `live_voice` and `live_voice_fallback` are the voice that live jobs speak with
  when nobody chose one, and the backup voice that goes on when a voice fails. Each
  is a live voice model or a stored voice
  ([When a voice fails](api.md#when-a-voice-fails)). Set neither and every line keeps
  the voice of its own model.
- `search` and `fetch` are web research providers, not language models. The
  chart registers the bundled SearXNG (and Crawl4AI, when enabled) by itself.
  **Test** on those two asks the service's own health route. It does not cover
  hosted services such as Tavily or ElevenLabs.
- `image_generation` is the model behind the agents' `generate_image` tool.
  Pin it on the **Defaults** tab. Without it, or without a model that
  can look at the result (a chat model that sees images, or a `vision` model),
  agents have no image tool. An image model from an OpenAI or Gemini key makes
  the size, quality and number of images an agent asks for, and each job or
  Session may make 20 of them (**Paid images per job or Session**; 0 switches
  the cap off). An image model through an AI subscription spends the
  subscription's shared quota instead and stops at the **Subscription
  threshold** (80 % by default), so chat keeps the rest. ChatGPT then decides
  more than the agent does:
  - The size sets only the shape. SRW writes the shape into the prompt, and
    each shape comes at a fixed size of about 1 to 1.6 megapixels, for example
    1024×1536 for 2:3 and 1672×941 for 16:9.
  - Quality has no effect.
  - Each request makes one image. SRW sends one request per image, and one
    tool call makes at most two.
  - Every subscription image model draws with the same model, which the reply
    names (`gpt-image-2-codex`).

  The tool tells the agent what came back next to what it asked for, and each
  image's provenance file records the model that drew it. Use a key-based image
  model when exact sizes or many images matter.

## Choosing an embedding model

Choose a model that returns **1 to 4,096 numbers** per text without a
`dimensions` parameter. For example, Qwen3 Embedding 8B returns 4,096 and
OpenAI's `text-embedding-3-large` returns 3,072. SRW fills shorter vectors
with zeros. This preserves cosine similarity and uses the same storage space.
A small model generally finds relevant notes less well than a large one.

In **Admin → Models**, use **Test** on the model row. Testing it or setting it
as the default sends a short text (or the picture test below) and saves the vector
length. SRW refuses more than 4,096 numbers. If the server is offline, you can
still set the default. SRW keeps the saved length or assumes 4,096 if the row
has none. Test again when the server is ready. A Helm seed can give the length
in advance with `params: {embedding: {dimensions: 768}}` on the model row.

SRW recognizes Qwen3 Embedding, EmbeddingGemma and Gemini Embedding 2 by
name. It adds their instructions to questions and, for the Gemma recipe, to
stored text. For an alias, set `params_json.embedding.recipe` to `qwen3`,
`gemma` or `none`. Omit it for automatic selection.

**Update SRW first. Change the model only after all agents run the new
version.** Only knowledge-base notes and citation sources carry an embedding
stamp. A change of model, endpoint, length or stored-text recipe makes the
knowledge worker build new vectors in the background. Until then, notes can
still be found by their words. A change to the question alone costs no new
vectors, so existing Qwen3 installations keep their index.

To estimate the work before switching, admins can call
`GET /api/admin/providers/embedding/impact?model_id=…`. The response counts
notes with a different stamp (`notes`), the number of knowledge bases they
belong to (`knowledge_bases`) and notes already queued (`waiting`).

Register a citation source again to update its vectors for that job. Older
citation vectors without a stamp are searchable only with models that return
4,096 numbers before padding.

## Search in pictures

In **Admin → Models → Catalog**, add **Picture search** to a model that
can compare text with pictures. Choose how to use it under **Defaults →
Search in notes and pictures**. The choice applies to every knowledge base.

- **Text only** keeps pictures off. This is the starting setting, even with
  a picture model in the catalog.
- **One model for text, one for pictures** lets you keep the existing note
  vectors. Pick a different model for pictures.
- **One model for everything** uses a single row with both `embedding` and
  `media_embedding`. Each question needs one embedding. A small shared model
  can find notes less well than a large text model.

Check the destination before saving. Picture indexing sends every picture
to that server, including when it is outside your network. A text model
change can require new vectors for notes. The form estimates how many.

**Test** sends a red and a blue square, then asks about each colour. The
model must return four vectors of the same length, distinguish the pictures
and match both questions to the right picture. Saving the choice runs the
same check. SRW refuses a model that fails the comparison or rejects pictures.
An offline server can be chosen. Test it when it comes online.

For Helm, set `capability: media_embedding` or
`capabilities: [embedding, media_embedding]`, then name the model in
`llm.seed.defaults.media_embedding`. Only an explicit choice enables the role.
The optional `params.embedding` settings correspond to `params_json.embedding`
in the catalog. Alongside `dimensions` and `recipe`, they accept two fields.

- `api` defaults to `content`, the only supported picture format. SRW sends one
  picture per `POST <base_url>/embeddings` request, without a text prefix.
  vLLM's own `messages` format is not supported yet.
- `min_score` sets the lowest score to keep, from 0 to 1. Set it to `null`
  to keep every score. Omitting it uses 0.66 for EmbeddingGemma-2, 0.36 for
  Qwen3-VL-Embedding-2B and no cutoff for other models.

A picture request looks like this, with the base64 data shortened.

```json
{
  "model": "library-search",
  "input": [{"content": [
    {"type": "image_url", "image_url": {"url": "data:image/jpeg;base64,…"}}
  ]}]
}
```

This release provides the choice and model test. The worker that indexes
knowledge-base pictures and the search that uses those vectors come later.

## One OpenRouter key

OpenRouter serves chat models from many vendors. It also serves
`qwen/qwen3-embedding-8b` on `/api/v1/embeddings` and `qwen/qwen3-reranker-8b`
on `/api/v1/rerank`. One key therefore covers all four roles. Create a key at
<https://openrouter.ai/keys>.

SRW registers OpenRouter as a provider key, not as a custom endpoint. Chat then
goes through SRW's OpenRouter client, which sends OpenRouter's reasoning
settings and rotates between comma-separated keys. For embedding and rerank,
SRW sends the same key to `https://openrouter.ai/api/v1`.

Provider-key OpenRouter model IDs carry an `openrouter/` routing prefix, for
example `openrouter/qwen/qwen3-embedding-8b`. SRW removes the prefix before it
calls OpenRouter.

### With Helm values

The chart's seed Job writes keys, catalog rows and default pins. It runs after
every install and upgrade.

```yaml
llm:
  seed:
    enabled: true
    systemApiKeys:
      openrouter:
        secretName: srw-llm-seed       # a Secret you create in the release namespace
        key: openrouter_api_key
    systemModels:
      # chat + auxiliary: any OpenRouter chat model with tool calling
      - provider: openrouter
        id: "openrouter/anthropic/claude-sonnet-5.5"
        displayName: "Claude Sonnet 5.5 (OpenRouter)"
        capabilities: [chat, auxiliary]
      - provider: openrouter
        id: "openrouter/qwen/qwen3-embedding-8b"
        displayName: "Qwen3 Embedding 8B (OpenRouter)"
        capability: embedding
      - provider: openrouter
        id: "openrouter/qwen/qwen3-reranker-8b"
        displayName: "Qwen3 Reranker 8B (OpenRouter)"
        capability: rerank
    defaults:
      chat: "openrouter/anthropic/claude-sonnet-5.5"
      auxiliary: "openrouter/anthropic/claude-sonnet-5.5"
      embedding: "openrouter/qwen/qwen3-embedding-8b"
      rerank: "openrouter/qwen/qwen3-reranker-8b"
```

```bash
kubectl -n srw create secret generic srw-llm-seed \
  --from-literal=openrouter_api_key='sk-or-v1-...'
```

Claude Sonnet 5.5 is only an example. Use any chat model OpenRouter lists, and
write its ID with the `openrouter/` prefix.

How the seed behaves:

- It is insert-only. Keys, rows and pins that already exist are left alone, so
  changes made in the Cockpit survive upgrades. Add `reconcile: true` to an
  entry to make Helm the source of truth for that entry.
- An empty or missing key is skipped, together with the models that need it.
  Add the key and run `helm upgrade`, and the next run seeds them.
- Without `defaults`, a required role that has models but no pin gets one
  automatically: the first model by display label, which is the only one when
  you seed one model per role. Declare `defaults` to choose among several. A
  declared default replaces such an automatic pin, but never one an
  administrator chose.
- In chart-managed development mode (`secrets.create: true`) the key may be
  written inline as `value: "sk-or-v1-..."` instead of `secretName`/`key`.
  `deployment/values-local.yaml.example` does this, with an empty value for you
  to fill in.

`helm/values.yaml` documents every field under `llm.seed`.

### In the Cockpit

An administrator can do the same after login. The model pages are under
**Settings → Models**, in the Administration group.

1. On the **Providers** tab, under **Provider API Keys**, choose **OpenRouter**,
   paste the key and select **Save Key**. SRW then lists OpenRouter's models
   so that you can add chat models from the list.
2. On the **Catalog** tab, use **Add model** with the provider `openrouter`:
   - a chat model with the capabilities `chat` and `auxiliary`, unless you
     added one from the list in step 1;
   - model ID `qwen/qwen3-embedding-8b` with only the `embedding` capability;
   - model ID `qwen/qwen3-reranker-8b` with only the `rerank` capability.

   The Cockpit adds the `openrouter/` prefix to the ID. The family setting
   matters only for chat models; `default` is fine for the other two.
3. On the **Defaults** tab, check **Chat**, **Auxiliary**, **Embedding** and
   **Rerank**. SRW pins a role automatically when its first model is added, and
   the tab marks such pins as picked automatically. Choose another model where
   you want one.

When all four have a default, the readiness check passes and new sessions and
jobs start.

### Editing a model

**Edit** on a row of the **Catalog** tab changes the model's display label,
served model id, capabilities, family, context window, request fields, and the
voice of a text-to-speech or live-voice model. It offers only the fields that
apply: a search, fetch or live-voice model has no served model id, only a chat,
auxiliary or vision model has request fields, and a search, fetch,
live-voice or image-generation model has no family or context window. Save
sends only the fields you changed, so an untouched dialog changes nothing.
Through the API, the same change is `PATCH /api/admin/providers/models/{id}`
with those fields.

- The model ID and the provider stay as they are, because sessions, jobs and
  defaults name the model by its ID. To change either, add the model again and
  delete the old row.
- A search, fetch, live-voice or image-generation model keeps its
  capabilities, and no other model can gain one of them by an edit: those
  capabilities come with adapter settings that only **Add model** asks for.
- Pricing, API shape, colour, who can use the model, and **Enabled** keep their
  own controls in the row.
- On a row that Helm manages with `reconcile: true`, the Cockpit asks first: the
  next `helm upgrade` sets the row back to its Helm values.

### The same model with its own request fields

Some providers sell one model in several ways, chosen by a field in the request:
a faster service tier, for example, at another price. Give such a variant a
catalog row of its own, and everybody can pick it like any other model:

| Setting | Example |
| --- | --- |
| Model ID | `gpt-6.2-sol-ultrafast` |
| Served model id (the name the provider knows) | `gpt-6.2-sol` |
| Request fields | `{"service_tier": "ultrafast"}` |
| Pricing | its own price |

SRW adds the request fields to every chat, auxiliary and vision request it sends
to that model, in sessions, jobs, subagents and background work. Other examples:
`{"speed": "fast"}` for a Claude model that offers fast mode, or
`{"provider": {"only": ["deepinfra"], "allow_fallbacks": false}}` to keep an
OpenRouter model on one provider.

- **Order.** SRW starts with what it sends for the model's family, then applies
  the settings of the expert or job, and the row's request fields last. The row
  wins, because its price depends on them. A field is replaced as a whole, not
  merged with one of the same name.
- **Only this model.** The fields belong to the row. They do not follow a switch
  to another model, and a separate summarizing or auxiliary model does not get
  them. A session or job cannot set or keep them itself.
- **Refused.** What SRW fills in cannot be a request field: `model`, `messages`,
  `input`, `instructions`, `system`, `stream`, `stream_options`, `tools`,
  `tool_choice`, `api_key`, `api_base` and `base_url`. The refusal gives the
  reason. Do not put a key or another secret into a request field: a job's
  configuration shows the fields it was sent with.
- **Warned about.** Temperature, `top_p`, the reply length and thinking have
  settings of their own. SRW saves a row that sets one of them and says that the
  other setting has no effect with this model.
- **Where it works.** OpenAI, Anthropic, OpenRouter, Cortecs and your own OpenAI-
  or Anthropic-compatible endpoints. SRW refuses such a row for Google, Groq,
  Mistral and a subscription proxy, and a job that runs in the Claude Code harness
  image does not start with one.

The provider can still refuse a field, or accept it and ignore it. **Test** on
the row does not send the fields, so try the model in a session and check the
provider's usage page.

**Price.** SRW does not take the price of a row with request fields from its
model ID, because that is the price of the plain model. Until you set one under
**Pricing**, its calls are metered and shown without a price. **Its own price**
takes USD per million tokens for input and output, and optionally for cached
input and cache writes. Any model can have one. It applies to calls from about a
minute later and does not change past ones.

In Helm values, both go into the entry's `params`:

```yaml
llm:
  seed:
    systemModels:
      - provider: openai
        id: gpt-6.2-sol-ultrafast
        servedModelId: gpt-6.2-sol
        capabilities: [chat, auxiliary, vision]
        params:
          request_fields: {service_tier: ultrafast}
          rate_usd_per_million_tokens: {input: 10, cached_input: 1, output: 60}   # your price
```

The seed Job skips a row that the Cockpit would refuse, and logs the reason.

## Changing the chat model

- Add another chat row: a `systemModels` entry, or **Add model** on the Catalog
  tab.
- Change the deployment default on the **Defaults** tab. Editing
  `llm.seed.defaults` later moves only an automatic pin, not one an
  administrator chose, because the seed is insert-only. To make Helm own the
  pin, use the mapping form `chat: {model: "<id>", reconcile: true}`.
- Each user can pick a personal default under **Settings → Defaults → Default
  Model**.
- The auxiliary role does not have to use the chat model. A cheaper chat model
  with only the `auxiliary` capability, pinned as **Auxiliary**, keeps
  background work off the main model's budget.

SRW tunes prompts, context limits and reasoning settings per model family
(`config/model_config_matrix.yaml`). A model from a family SRW does not know
gets the `default` settings.

## Who can use a model

Every model in the catalog is open to everyone by default. To give a model to
some people only, open its **Access** on the Catalog tab and choose **Only
selected users and projects**, then pick the users and projects. A restricted
model is listed and runs only:

- for the users on its list,
- for jobs and sessions in a project on its list, for the project's owners and
  editors (a viewer cannot start work there), and
- for administrators.

Removing the last entry leaves the model to administrators. The list is kept
while the model is open to everyone, so switching back restores it.

- **Both limits apply.** The `model_selection` grant (**Settings → Grants**)
  still narrows what a user may use. A user needs both: a model their list
  leaves out stays closed even when its Access names them, and the reverse.
  Neither setting widens the other.
- **Pickers hide what a user may not use.** New Job, New Session, the session
  settings, Preferences and the expert editors list only the allowed models for
  the chosen project. A value set earlier that is no longer allowed shows as
  "not available to you". A "Default" label names the model the user's run
  gets: for a user whose list leaves out the deployment default, the first
  model their list allows.
- **Defaults fall back.** A personal default, a helper model (auxiliary,
  vision, speech, read-aloud, search, fetch, image) or a deployment default
  that a user may not use is skipped for the next one they may use, and the
  job records a notice. A job or session whose own configuration names such a
  model as its main model is refused when it starts.
- **Not a deployment default.** A restricted model cannot be a default on the
  **Defaults** tab, and a model that is a default cannot be restricted until
  you choose another default.
- **Embedding, picture search and rerank** are exempt from both limits.
- **Removing someone** takes effect when their job next starts or resumes,
  their session next connects, or their next voice request. Work that is
  already running continues.

With Helm, a model entry may say `access: restricted`. Helm never names the
users and projects: you pick them in the Cockpit, and they survive every
upgrade. A new model takes the value when it is inserted; an existing one only
when its entry has `reconcile: true`. A value Helm cannot apply (for example
`restricted` on the current chat default) is skipped and logged, and the
upgrade still succeeds. An entry whose `access` is neither `everyone` nor
`restricted` is skipped as a whole, so a misspelt value never adds the model
open to everyone.

## Model colours

The legion, on the Cockpit's new chat and in `srw legion`, draws each job,
automation and session as a dot in the colour of the model it runs on. The
colours belong to the installation: every user sees the same ones.

By default a model takes its maker's colour. The maker is the company that
built the model, not the provider that serves it: a Claude model served
through OpenRouter is still Anthropic's. SRW reads the maker from the model's
family, or from its name when the family is `default` or one SRW does not
know.

| Maker | Default colour |
| --- | --- |
| Anthropic | Copper |
| DeepSeek | Lapis |
| OpenAI | Gray |
| Moonshot (Kimi) | Ink |
| Google | Teal |
| Qwen | Violet |
| MiniMax | Mauve |
| Z.ai | Olive |

- **Every other model gets a stable pick.** A model whose maker has no colour
  of its own (Meta, Mistral and xAI have none) or is not known gets one of
  the six colours other than Gray and Ink, picked from its model ID: the same
  ID always gets the same colour.
- **A model no longer in the catalog takes its maker's colour.** Work can
  still name a model that was deleted or whose ID changed; the legion names it
  as "no longer in the catalog" and colours it by the maker its ID names, so
  a deleted `gemma-…` model is Google's teal. If its ID names no maker with a
  colour, it gets a stable pick. Work whose model is not known at all, such as
  an automation that has never run and names no model, is drawn in a neutral
  colour of its own and named "model not known".
- **Models can share a colour.** All models of one maker share its colour,
  and a stable pick can fall on a colour that a maker or another model
  already has. Every dot's card names its model, and the legend lists each
  model with its colour.
- **The eight colours suit both themes.** Each is drawn in a lighter shade on
  the dark theme and a darker one on the light theme.

An administrator can choose another colour. On the **Catalog** tab, a chat,
auxiliary or vision model has a colour swatch in front of its display label.
It opens **Model color**: choose a colour with the colour picker, type it as
`#rrggbb`, or choose one of the eight **Default colors**. The first chip,
such as **Default (Anthropic)**, or **Default** when SRW does not know the
maker, goes back to the colour SRW picks by itself. A colour of your own is
used as it is in both themes, so check that it stays visible in both and
that it does not look like another model's. Through the API, the same choice
is the `color` field of `PATCH /api/admin/providers/models/{id}`: a
`#rrggbb` value, one of the keys `copper`, `lapis`, `grey`, `ink`, `teal`,
`violet`, `mauve` and `olive`, or `null` for the colour SRW picks.

Helm values do not set colours. A colour chosen in the Cockpit survives every
upgrade, and changing only the colour of a row that Helm manages with
`reconcile: true` does not mark the row as edited outside Helm.

The legion names a model only on the work its viewer can already see. A user
does not learn the name or the colour of a model restricted to others from
the legion.

## What other providers can supply

| Source | `chat` and `auxiliary` | `embedding` (up to 4,096 numbers) | `rerank` |
| --- | --- | --- | --- |
| OpenRouter | Yes | Yes: `qwen/qwen3-embedding-8b` | Yes: `qwen/qwen3-reranker-8b` |
| OpenAI key | Yes | Yes, including `text-embedding-3-large`. | No `/rerank` route |
| Anthropic key | Yes | No embedding API | No |
| Groq key | Yes | No | No |
| Cortecs key | Yes | Test the chosen model in Admin → Models. | No `/rerank` route |
| AI subscriptions (the subscription proxy) | Yes | No. SRW imports only chat and image-generation models from it. | No |
| Self-hosted OpenAI-compatible server | Whatever it serves | If it serves a model with up to 4,096 dimensions | If it serves a Cohere-shaped `/rerank` |

[Cortecs](https://cortecs.ai) is a European router in the OpenRouter mould,
based in Vienna: one key reaches many labs' models through GDPR-compliant
providers, billed in euros. Saving a Cortecs key in Settings → Models → Providers lists the
models that key can reach. SRW imports them with a `cortecs/` routing prefix,
for example `cortecs/glm-5.4`, and removes the prefix before it calls
`https://api.cortecs.ai/v1`.

Providers can be mixed. For example, chat can come from an Anthropic key or an
AI subscription while embedding and rerank come from OpenRouter or a
self-hosted server. Before you use any other provider's embedding model,
confirm that it returns 1 to 4,096 numbers without a `dimensions` parameter.

## Prompt caching

Every model call in a Session or job sends the system prompt, the tools and the
conversation so far, and each call repeats what the one before it sent.
Providers can keep that repeated part in a cache and charge much less to read
it back. SRW only ever adds to a conversation's history between calls, so the
cache keeps matching, and it asks for the cache where a provider needs to be
asked:

| Route | Cache |
| --- | --- |
| Anthropic key | SRW asks for Anthropic's automatic cache on every Claude request (since v0.5.0). |
| OpenRouter | SRW asks for it on Claude models and keeps a conversation on the provider that holds its cache. Other models are cached by their provider without being asked. |
| OpenAI key | OpenAI caches on its own. SRW sends a key per conversation so its calls reach the same cache. |
| AI subscriptions (the subscription proxy) | The proxy marks what Claude should cache. |
| DeepSeek and other OpenAI-compatible servers | Whatever the server does on its own. DeepSeek caches without being asked. |

The first call of a conversation writes the cache. After that, most of each
call's input is read from it: on the routes above, typically 85 to 99 percent.
Anthropic keeps a cache entry for five minutes after its last use, so a
conversation that waits longer than that writes it again.

Usage counts input read from the cache and input written to it separately, each
at the provider's price. Claude and OpenAI's models since GPT-5.6 charge 1.25
times the input price for a write; many others charge nothing extra. Where no
cache price is listed, SRW uses the input price.

Where people see what it cost: the line above a session's message box shows
the cost of that session so far, and **Settings > Usage** shows everything
their own sessions and jobs used, by model and project. A dash means that no
price is known for the model, not that it was free. **Administration > Usage**
shows the whole installation to an administrator.

## Fully self-hosted models

OpenRouter is a convenience, not a requirement. Your own OpenAI-compatible
server can fill all four roles, and SRW then calls no cloud model provider.
One example is vLLM serving a chat model with tool calling, Qwen3 Embedding 8B
and Qwen3 Reranker 8B:

```yaml
llm:
  seed:
    enabled: true
    systemEndpoints:
      - label: "Local models"
        baseUrl: "http://vllm.ai.svc.cluster.local:8000/v1"
        models:
          - id: "RedHatAI/gemma-4-31B-it-FP8-Dynamic"
            family: "gemma"
            contextWindow: 128000
            capabilities: [chat, auxiliary]
          - id: "Qwen/Qwen3-Embedding-8B"
            capability: embedding
          - id: "Qwen/Qwen3-Reranker-8B"
            capability: rerank
```

With one model per role, SRW pins the four defaults itself. When each model
runs in its own server, declare one endpoint per server. The next section
covers what the embedding and rerank servers must do.

Gemma 4 on vLLM can repeat itself without end when it has to answer in a JSON
schema, which is how SRW asks for memories and knowledge notes
([vLLM issue 40080](https://github.com/vllm-project/vllm/issues/40080)). Users
there report that the server's `disable_any_whitespace` setting with the
`xgrammar` backend helps:

```bash
vllm serve RedHatAI/gemma-4-31B-it-FP8-Dynamic \
  --structured-outputs-config '{"backend": "xgrammar", "disable_any_whitespace": true}'
```

A fix in vLLM itself was proposed
([PR 40099](https://github.com/vllm-project/vllm/pull/40099)) and closed
without being merged. SRW has not tested the setting.

## Self-hosted embedding and rerank

Any server that speaks the OpenAI embeddings API can serve the embedding role,
if its model returns 1 to 4,096 numbers. The rerank role needs the Cohere-shaped
`/rerank` route described above. One example is vLLM serving Qwen3 Embedding 8B
and Qwen3 Reranker 8B:

```yaml
llm:
  seed:
    enabled: true
    systemEndpoints:
      - label: "Local Qwen"
        baseUrl: "http://vllm.ai.svc.cluster.local:8000/v1"
        # apiKeyRef: {secretName: srw-llm-seed, key: vllm_api_key}  # if it needs one
        models:
          - id: "Qwen/Qwen3-Embedding-8B"
            capability: embedding
          - id: "Qwen/Qwen3-Reranker-8B"
            capability: rerank
```

In the Cockpit, add the server under **Providers → System Endpoints → Add
Endpoint**. Then add its models on the Catalog tab with that endpoint as the
provider. Endpoint model IDs are sent unchanged.

- SRW sends at most 64 texts per embedding request. Larger batches are split.
- The orchestrator and the agent pods both call the server. If you enable
  `agent.networkPolicy`, add an `agent.networkPolicy.extraEgress` rule for a
  server on a cluster or private address.

## Self-signed or unverifiable certificates

SRW always verifies the certificate of an `https://` model endpoint. Two tools
cover an endpoint that fails verification:

- **A private CA.** When the certificate is valid for its address but signed by
  your own certificate authority, add the CA with `trust.extraCaCertificates`
  in the Helm values. Every endpoint signed by that CA then verifies.
- **Trusting one certificate.** When the certificate is self-signed or cannot
  be verified for its address, an administrator can trust that one certificate
  for that one endpoint, as described below. Other endpoints keep normal
  verification.

Plain `http://` endpoints still need **Allow http**; pinning applies only to
`https://`.

### Trust a certificate

1. In **Settings → Models → Providers**, save the endpoint with its `https://`
   address and select **Test**.
2. When the certificate does not verify, Test shows why (self-signed,
   untrusted issuer, not valid for this address, expired or not yet valid). It
   also shows the certificate's SHA-256 fingerprint, subject, issuer and
   validity. The fingerprint has the same format as
   `openssl x509 -noout -fingerprint -sha256`. Compare it with the one the
   server's operator gives you.
3. Select **Trust this certificate** and confirm.

SRW refuses Trust, and stores nothing, when:

- the endpoint's address is `http://` (`400` "Pinning applies to https://
  endpoints.");
- the endpoint is the subscription proxy (`400` "The subscription proxy can't
  be pinned.");
- every model on the endpoint is served by a search, fetch or text-to-speech
  adapter, which doesn't use a pin (`400`);
- a model on the endpoint has the live voice capability (`400` "Live voice
  does not support pinned certificates yet; …");
- the certificate already verifies normally (`400` "This certificate verifies
  normally; no pin is needed.");
- the server, read again at that moment, presents a different certificate
  than the one you reviewed (`409` "The server now presents a different
  certificate (SHA-256 …). Test again and compare.");
- SRW can't use the certificate as a pin, for example because its key is too
  weak (`400` "SRW can't use this certificate even when pinned: …").

When the endpoint can't be pinned (the subscription proxy, adapters only, or
live voice), Test shows that reason where it would otherwise offer **Trust**.

From then on SRW accepts exactly that certificate for that endpoint, wherever
the endpoint is used: Test and Discover, chat in sessions and jobs, embedding,
rerank, vision, speech to text, text to speech, message triage, image
generation, knowledge-base indexing and memory.

Jobs and Sessions read the pin when they are dispatched, so trusting,
re-trusting or removing a pin reaches them like a rotated API key: a running
job keeps the pin it started with until it is resumed, a stateless Session
uses the new pin from its next turn, and an open Session on a pinned agent
(`agent.stateless.enabled: false`) keeps its old pin until it resumes.

### When the certificate changes

Nothing is accepted automatically. If the server presents a different
certificate, calls fail with `TLS certificate changed for host:port: pinned
SHA-256 …, server presents …. An admin must re-trust it in Settings → Models.`
Test then shows the old and the new fingerprint, and **Trust the new
certificate** replaces the pin.

- **Expired.** A pinned certificate keeps working after its expiry date:
  SRW trusts that exact certificate, not its validity period. The endpoint
  shows "certificate expired" with the date as a reminder that the server's
  operator should replace it. When they do, calls fail as "certificate
  changed" until you trust the new certificate.
- **Publicly valid later.** If the server gets a certificate that verifies
  normally, calls still fail as "certificate changed", because the pinned one
  is no longer presented. Test offers **Remove pin**, which returns the
  endpoint to normal verification.
- **New address.** Editing the endpoint's host, port or path, in the Cockpit or
  in Helm values, keeps the pin. If the new address presents a different
  certificate, calls fail until you trust it or remove the pin.

### Not supported yet

These fail closed, so a pinned endpoint is never reached unverified:

- Live voice is refused with "Live voice does not support pinned certificates
  yet; give the endpoint a certificate that verifies."
- The Claude Code harness image does not use the pin, so its normal
  verification fails.
- Search, fetch and text-to-speech adapter rows do not use pins. Trust is
  refused when every row on the endpoint is served by an adapter. On a mixed
  endpoint, the search and fetch rows are dropped from dispatch while a pin is
  set.

### Audit

Trusting, re-trusting and removing a pin are recorded as security events,
one type each. List them with:

```
GET /api/admin/security-events?event_type=endpoint_certificate_trusted
GET /api/admin/security-events?event_type=endpoint_certificate_retrusted
GET /api/admin/security-events?event_type=endpoint_certificate_pin_removed
```

Each event names the admin, the endpoint and the fingerprint (and, for a
re-trust, the previous one). Security events are kept for 90 days.

## Upgraded installations

Releases before the rerank role used the embedding host's `/rerank` route
implicitly. On upgrade, a migration adds a `Qwen3 Reranker 8B (auto)` row on
each embedding provider and pins it, so that existing installations stay ready.
That row works only where the embedding host really serves `/rerank` (for
example OpenRouter). Replace it on the Catalog tab when it does not. A fresh
installation does not get this row.
