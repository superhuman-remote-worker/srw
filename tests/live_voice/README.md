Test data of the contract between SRW and the voice gateway
(`src/shared/live_voice/`, `docs/voice-gateway.md`). Both sides read these
files: `tests/test_live_voice_contract.py` in the combined suite and
`tests/test_voice_gateway_pipeline.py` in the voice gateway's job. Every value
is written by hand, none is produced by the code it checks.

- `voices.json`: a stored voice (`engine`), the facts of its models' catalog
  rows (`servers`), the talking model's settings as its server calls them
  (`request_fields`); then the finished message (`push`), what is not sent
  (`not_sent`) and what each model server must be asked (`requests`; `{text}` is
  the sentence).
- `catalog_voices.json`: the same from one step earlier, as SRW has it. `rows`
  are the catalog rows of the three models with their provider or endpoint,
  `platform_key` is the key SRW uses for ElevenLabs when a row has none, `frozen`
  what a job keeps of a stage, and `push` has no `model`. SRW's side is
  `tests/test_live_voice_models.py`.
- `refused_engines.json`, `refused_pushes.json`: a change to the first voice
  (`set`, a path and a value; or `drop`, a path), the path named in the refusal
  and its reason.
- `two_voices.json`: a voice with a `backup`, each of the two put together or
  installed. `voice` is the number of the voice in `voices.json` (null: an
  installed one); `message` is what must be sent, without the stages of the used
  voice, which are those of `voices.json`.
- `refused_backups.json`: like `refused_pushes.json`, for the message with the
  number `of` in `two_voices.json`.
