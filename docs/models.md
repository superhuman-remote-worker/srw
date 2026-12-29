---
title: Models
description: Start SRW with a subscription or one provider key, choose chat and auxiliary defaults, add embedding and rerank models for memory recall, and search in pictures.
---

# Models

**One model with tool calling can run jobs and sessions.** Give it both the
`chat` and `auxiliary` roles. SRW stores models in a catalog and chooses a
default for each of those roles when you add the first eligible model.

## Start with one model

Choose a source in the Cockpit as an administrator.

- **AI subscription.** In **Settings → AI Subscriptions**, connect an account.
  Open **Settings → Models → Catalog**, choose **Subscription proxy** and
  select **Discover available models**. Check one supported chat model and
  select **Add selected**. Importing it assigns both roles and keeps the
  protocol the account needs.
- **Provider key.** In **Settings → Models → Providers**, save a provider key,
  for example [OpenRouter](#one-openrouter-key). Choose a model with tool
  calling from the list or add it in **Catalog**. Select both `chat` and
  `auxiliary`. A key by itself does not select a model.
- **Your own server.** Add an OpenAI-compatible endpoint in **Providers**,
  then add its model in **Catalog** with the same two roles. See
  [Fully self-hosted models](#fully-self-hosted-models).

Check **Models → Defaults** for **Chat** and **Auxiliary**. Start a session,
send a message, then send a follow-up. Conversation history works without
vector models.

SRW checks for a provider, enabled models and default pins for the required
roles, plus application default experts for jobs and sessions. SRW seeds
both experts at startup. When setup is incomplete, the Cockpit lists the
missing steps and `POST /api/jobs` and `POST /api/persistent/threads` return
`503` with `system_not_ready`.

## Model roles

| Role | What SRW uses it for | What the model must do |
| --- | --- | --- |
| `chat` | The model an expert works with in jobs and sessions: the conversation, tool calls and code. | Any chat model with tool calling. |
| `auxiliary` | Background work on its own budget: extracting memories, curating knowledge, naming sessions, and summarizing a conversation that has grown too long. If a separate auxiliary model is unreachable, SRW falls back to the main model. | Any chat model. The same row can serve `chat` and `auxiliary`. |
| `embedding` | Vectors for memory recall, knowledge-base search and citations. | Return vectors with 1 to 4,096 numbers (see below). |
| `rerank` | Reorders recalled memories by relevance before they reach the model. | Serve a Cohere-shaped `POST <base_url>/rerank` that takes `{model, query, documents}` and returns `results[].index` and `results[].relevance_score`. |
| `media_embedding` (optional) | [Picture search](#search-in-pictures) in knowledge bases. | Read a picture and a question into the same vector space. May share a row with `embedding` only. |

### What changes when you add vector models

| Available models beyond chat and auxiliary | What to expect |
| --- | --- |
| Neither vector model, or only rerank | Memory recall and semantic search are off. Text search remains available where supported, including in indexed knowledge bases. |
| Embedding only | Knowledge bases and citations can use vectors. Memory recall and extraction stay off. |
| Embedding and rerank | Memory recall, extraction and reranking can run when enabled by the expert. |

In **Settings → Models**, add the missing role to enable its features.
SRW checks the selected models when dispatching work. A workload with
`memory.required: true` still needs both vector roles. A configured model
whose endpoint fails can still cause an error.

For a strict installation, the system setting
`llm.fallback_optional_capabilities_to_chat` set to `false` keeps all four
roles and their default pins mandatory. It also disables the vision fallback.
SRW never uses a chat model as a substitute for embedding or rerank.

### Other optional roles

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

Under **Text instructions**, **Model default** picks a recipe by the name
sent to the server.
Qwen3 Embedding adds instructions to questions. EmbeddingGemma and Gemini
Embedding 2 use different instructions for questions and stored text.
Qwen3-VL-Embedding uses a system message with the `messages` request format.
If the server uses an alias, select the instructions yourself. The catalog
field `params_json.embedding.recipe` takes `qwen3`, `gemma`, `qwen3-vl` or
`none`. Omit it for **Model default**.

**Update SRW first. Change the model only after all agents run the new
version.** SRW records which model and settings produced the vectors for
notes, pictures and citation sources. A change of text model, endpoint,
length, request format or stored-text recipe makes SRW build new note
vectors in the background. Until then, notes can still be found by their
words. A change to the question alone costs no new vectors, so existing
Qwen3 Embedding installations keep their index.

To estimate the work before switching, admins can call
`GET /api/admin/providers/embedding/impact?model_id=…`. The response counts
notes with a different stamp (`notes`), the number of knowledge bases they
belong to (`knowledge_bases`) and notes already queued (`waiting`).

Register a citation source again to update its vectors for that job. Older
citation vectors without a stamp are searchable only with models that return
4,096 numbers before padding.

## Search in pictures

Search for **a bike with a yellow basket** and you can find `IMG_2041.jpg`
even if no note describes it. A picture model turns both the picture and
the question into lists of numbers called vectors. SRW compares them and
shows the closest matches alongside files found by name or link label.

The choice in **Admin → Models → Defaults → Search in notes and pictures**
applies to the whole installation.

- **Text only** is the starting setting. Files are still searchable by name,
  folder and link label. Adding a picture model to the catalog leaves this
  setting alone.
- **One model for text, one for pictures** is a good starting point if you
  already search notes. Keep the text model and its vectors. Choose a second
  model for pictures.
- **One model for everything** runs both searches on one server with one
  catalog row. A combined search needs only one question vector. A small
  shared model can miss notes a larger text model would find.

**Check where the data goes before saving.** SRW sends the picture model
a copy of each eligible picture in every project's knowledge base, even
pictures no note links to. It sends one JPEG at a time, at most 1,024 pixels
on the long side, without metadata or a link label. The text model receives
sections of notes. A search by meaning sends the question to the model for
each part searched. With a hosted model, that data leaves your network.

SRW searches **JPEG, PNG, GIF and WebP** by content, using the first frame
of an animation. You can find other files, including HEIC, SVG and PDF, by
name, folder or link label. Connected knowledge bases have note search only.

### Without a graphics card

Run [EmbeddingGemma 2](https://huggingface.co/ggml-org/embeddinggemma-2-GGUF)
with llama.cpp. On eight processor threads we measured about **2 seconds
per picture**, **1.6 GB** peak memory and **half a second per section** of
a note. At that rate, allow about half an hour for 1,000 pictures. We tested
llama.cpp build `b13741` in a container with Q8 files supplied by path.
These commands use the same settings and fetch the files with `-hf`.

```bash
llama-server -hf ggml-org/embeddinggemma-2-GGUF --embeddings --image-min-tokens 280 --image-max-tokens 280 -c 8192 -b 2048 -ub 2048
```

With the [llama.cpp server image](https://github.com/ggml-org/llama.cpp/blob/master/docs/docker.md)
you can run it on the local machine with Docker.

```bash
docker run --rm -p 127.0.0.1:8080:8080 ghcr.io/ggml-org/llama.cpp:server -hf ggml-org/embeddinggemma-2-GGUF --embeddings --image-min-tokens 280 --image-max-tokens 280 -c 8192 -b 2048 -ub 2048 --host 0.0.0.0
```

**Never run EmbeddingGemma 2 in float16.** [Google's model card](https://huggingface.co/google/embeddinggemma-2)
warns that the server can return unusable or inaccurate vectors without an error.

### With a graphics card or a provider key

The vLLM and OpenRouter instructions come from the makers' documentation.
We have not tested these two server setups with SRW.

- **Graphics card.** You can also run EmbeddingGemma 2 on the card. For
  screenshots or scanned pages, try `Qwen/Qwen3-VL-Embedding-2B` or the 8B
  model on [vLLM 0.32 or later](https://docs.vllm.ai/en/v0.32.0/models/pooling_models/embed/).
  Start the model in [pooling mode](https://docs.vllm.ai/en/v0.32.0/models/pooling_models/)
  with `--runner pooling`. Choose **messages** in SRW for vLLM.
  SRW sends one conversation per picture,
  question or section, including when this is the text model.
  The [Qwen3-VL recipe](https://huggingface.co/Qwen/Qwen3-VL-Embedding-8B)
  starts each with “Represent the user's input.”
- **Provider key.** In **Admin → Models → Providers → Provider API Keys**,
  choose **OpenRouter**, paste the key and select **Save Key**. Choose an
  embedding model that accepts pictures, for example
  [Gemini Embedding 2](https://openrouter.ai/google/gemini-embedding-2)
  (`google/gemini-embedding-2`). Keep **content**. Check the provider's
  charges and data policy before enabling it. [OpenRouter's examples](https://openrouter.ai/docs/api_reference/embeddings)
  use picture URLs. SRW sends the picture itself as a data URL, so use
  **Test** to check that the provider accepts it.

### Add the model and switch on picture search

1. In **Settings**, open **Models** under **Administration**. For your own
   server, choose **Providers → System Endpoints → Add Endpoint**. Enter a
   label and a base URL ending in `/v1`, for example
   `http://pictures.example.org:8080/v1`. Leave the key blank for a server
   without authentication. For local HTTP, tick **Allow http://**. Select
   **Create Endpoint**.
   The examples above listen on the local machine. For a separate host,
   bind llama-server with `--host` or replace Docker's `127.0.0.1` with
   the host's private address. Allow access from the orchestrator and
   agents. Inside a pod, `127.0.0.1` points back to the pod.
2. In **Catalog → Add model**, select the endpoint or provider. For llama.cpp,
   choose **Discover available models** or copy the `id` from
   `GET /v1/models` into **Model ID**. You can give it a
   short ID by starting the server with `--alias embeddinggemma-2`.
   Select **Picture search** and **embedding** to make the row available for
   both roles. For a dedicated picture server, select only **Picture search**.
3. Set **Request format** to **content** for llama.cpp or OpenRouter and
   **messages** for vLLM. The default is **content**, even for a Qwen3-VL
   model. Leave **Text instructions** on **Model default** if the ID identifies
   the model. Otherwise choose **Gemma / Gemini** or **Qwen3-VL**. Leave
   **Vector length** empty and select **Add model**.
4. Choose **Test** on the catalog row. SRW sends a red and a blue square
   and two short descriptions. It saves the vector length if all four
   lengths agree, the pictures differ and each description matches its own
   colour more closely.
5. On **Defaults**, choose one of the three options above and select the
   model or models. Review the destination and the estimate of how many
   notes need new vectors. Select **Save search settings**. SRW tests only
   newly chosen roles and shows how many notes and pictures still need vectors.
   SRW refuses a picture model that rejects the examples or
   fails the comparison. If the server is offline, you can still save the
   choice and test it again when it comes online.

In the project's **Knowledge** tab, check how many pictures are waiting
and open the reasons for any failures. If the count stops falling,
[test the model and check the connection](troubleshooting.md#pictures-are-not-found).
To stop sending pictures for indexing, choose **Text only** and save.
Selecting the same model again can reuse its stored picture vectors.

If you replace a model at the same address and keep its name and vector
length, SRW cannot detect the change. Set **Served model id** on the
catalog row to the new name, or add a row with the new **Model ID** and
select it in **Defaults**. SRW then creates new vectors for all pictures
and notes that use the replacement.

### Adjust the lowest score

Scores depend on the picture model. In **Catalog → Edit**, leave **Lowest
score** blank for the model default. SRW uses 0.65 for names containing
`embeddinggemma-2`, 0.36 for `qwen3-vl-embedding-2b` and no cutoff for
other names. Capitalization makes no difference. Try a few
descriptions of known pictures. Raise the value to hide weak matches or
lower it if good ones disappear. Enter a number from 0 to 1, or tick
**Show all scores** to remove the cutoff. Save and repeat the searches.
Changing only the score needs no new vectors.

This setting affects picture matches in a combined search. Name and label
matches still count. A files-only search such as
`srw kb search --kind file 'yellow basket'` includes the closest pictures
even below the cutoff.

### Helm and API settings

Use `capability: media_embedding` for pictures alone or
`capabilities: [embedding, media_embedding]` for both. Set
`llm.seed.defaults.media_embedding` to the model ID to enable picture search.
For one model, use that ID for `llm.seed.defaults.embedding` too.

The row's `params.embedding` in Helm is `params_json.embedding` in the
catalog API. For example, a vLLM row can use
`params: {embedding: {api: messages, recipe: qwen3-vl, min_score: 0.36}}`.
Omit `min_score` for the model default or set it to `null` for all scores.
Both request formats use `POST <base_url>/embeddings`. With `content`, a
picture goes in `input[0].content` as an `image_url` part and text goes in
`input` as a string or list of strings. With `messages`, the user message
contains one `image_url` or `text` part. SRW requests `encoding_format: float`
and sets both `add_generation_prompt` and `add_special_tokens` to `true`.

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

The chart's seed Job writes keys, catalog rows and default pins after each
install and upgrade. For a single model, keep only the first entry under
`systemModels` and omit the `defaults` block. The full example adds both
vector roles.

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
- Without `defaults`, SRW automatically pins the first eligible model by
  display label for each available role among chat, auxiliary, embedding
  and rerank. Declare `defaults` to choose among several. A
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
2. If you have not added a chat model from the list, open **Catalog → Add
   model**. Choose `openrouter` and a model with tool calling, then select
   `chat` and `auxiliary`. Check the two pins in **Defaults**.
3. For semantic search and memory recall, also add `qwen/qwen3-embedding-8b`
   with only the `embedding` capability and `qwen/qwen3-reranker-8b` with only
   `rerank`.
   The Cockpit adds the `openrouter/` prefix to each ID. Use the `default`
   family for both. Check **Text model** and **Rerank** in **Defaults**.

### Editing a model

**Edit** on a row of the **Catalog** tab changes the model's display label,
served model id, capabilities, family, context window, embedding settings,
request fields and the voice of a text-to-speech or live-voice model.
It offers only the fields that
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
- When you switch a model off, a stateless Session that got it as its default
  auxiliary model uses the current default from its next message on. One whose
  main model is off takes no messages until someone chooses another model in its
  settings. An open Session on a pinned agent notices neither until it resumes.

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
- **Embedding, picture search and rerank** are available to all users when
  configured.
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
| Cortecs key | Yes | Test the chosen model in **Settings → Models**. | No `/rerank` route |
| AI subscriptions (the subscription proxy) | Yes | No embedding models. | No |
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

- By default SRW sends up to 64 texts per `content` request. When a note
  needs another try, the worker halves its batch size down to one section
  and skips sections it has already stored. With `messages` each section
  gets its own request.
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
