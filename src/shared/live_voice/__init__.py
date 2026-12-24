"""A voice put together from three models: what it may hold, and how it travels.

SRW stores such a voice as an ``engine`` with three stages (``stt`` hears,
``llm`` is the talking model, ``tts`` speaks) and pushes it, finished, to the
voice gateway while a talk rings. Both sides read this package, so there is one
list of settings, one set of ranges and defaults, and one table of what a model
does not take:

- :mod:`~shared.live_voice.schema` the settings as JSON Schemas, and their check
- :mod:`~shared.live_voice.models` what a single model does not take
- :mod:`~shared.live_voice.engine` the stored voice
- :mod:`~shared.live_voice.push` the message to the gateway

Standard library only: the gateway's image carries this package and nothing else
of ``shared``.

Design: knowledge-base/knowledge/features/browser_live_talk.md §4.11 step 2.
"""

from shared.live_voice.engine import (
    check_engine,
    engine_schema,
    finished_engine,
    instructions_fit,
    not_sent,
)
from shared.live_voice.push import (
    BACKUP_VERSION,
    MAX_INSTRUCTIONS,
    MAX_PUSH_BYTES,
    PIPELINE_VERSION,
    PUSH_SCHEMA,
    VOICE_SWITCHED,
    build_backup,
    build_push,
    check_push,
    is_installed,
)
from shared.live_voice.schema import APIS, SETTINGS, STAGES, Refused

__all__ = [
    "APIS",
    "BACKUP_VERSION",
    "MAX_INSTRUCTIONS",
    "MAX_PUSH_BYTES",
    "PIPELINE_VERSION",
    "PUSH_SCHEMA",
    "SETTINGS",
    "STAGES",
    "VOICE_SWITCHED",
    "Refused",
    "build_backup",
    "build_push",
    "check_engine",
    "check_push",
    "engine_schema",
    "finished_engine",
    "instructions_fit",
    "is_installed",
    "not_sent",
]
