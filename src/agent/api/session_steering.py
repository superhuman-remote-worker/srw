"""One ordinary Session turn's correction claims and provider evidence.

The opening journal row is the activation. A turn number by itself is never
authority. Only confirmed corrections become transcript rows; the submission
and its attempt stay recoverable even if this process dies before the reply.
"""

from __future__ import annotations

import hashlib
import json
from copy import copy
from dataclasses import dataclass, field
from typing import Any, Callable, Sequence
from uuid import UUID, uuid4

from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, ToolMessage
from langchain_core.runnables import RunnableBinding

from agent.core.summarizer import count_text_tokens
from agent.core.thread_messages import _serialize_message_row
from shared.row_identity import _coerce_row_id
from shared.runtime.core.context_entries import ENTRY_SEPARATOR, FOLDED_KEY
from shared.runtime.core.message_markers import (
    CORRECTION_ID_KEY,
    PERSIST_ROLE_EVENT,
    PERSIST_ROLE_KEY,
    pin_turn_input,
    unpin_turn_input,
)
from shared.session_subagent_authority import (
    SessionParentAuthority,
    require_session_parent_authority,
)

_PICKUP_LIMIT = 32


class SteeringUnavailable(RuntimeError):
    """The next request cannot safely include a claimed correction."""


def _single_attempt(binding: Any) -> Any:
    """Disable SDK and key-rotation retries on this invocation alone.

    Preserve the binding's tools, pinned transport, timeouts and current key.
    Never mutate the client also used by children, auxiliary calls or later
    turns. Google counts the first attempt, unlike the other SDKs.
    """
    from shared.runtime.llm.key_ring import KeyRing
    from shared.runtime.llm.reasoning_chat import ReasoningChatOpenAI

    model = binding.bound if isinstance(binding, RunnableBinding) else binding
    family = type(model).__module__.split(".")[0]
    if isinstance(model, ReasoningChatOpenAI):
        http = model.http_async_client
        if http._key_ring and http._key_ring.has_alternatives:
            http = copy(http)
            http._key_ring = KeyRing([http._key_ring.current_key])
        sdk = model.root_async_client.with_options(max_retries=0, http_client=http)
        model = model.model_copy(
            update={
                "max_retries": 0,
                "root_async_client": sdk,
                "async_client": sdk.chat.completions,
                "http_async_client": http,
            }
        )
    elif family == "langchain_google_genai":
        return binding.bind(max_retries=1)
    elif (
        family == "langchain_anthropic" or type(model).__name__ == "PinnedChatAnthropic"
    ):
        sdk = model._async_client.with_options(max_retries=0)
        model = model.model_copy(update={"max_retries": 0, "_async_client": sdk})
    elif family == "langchain_groq":
        sdk = model.async_client._client.with_options(max_retries=0)
        model = model.model_copy(
            update={"max_retries": 0, "async_client": sdk.chat.completions}
        )
    else:
        raise SteeringUnavailable(
            "This provider cannot guarantee a single steering attempt."
        )
    return (
        binding.model_copy(update={"bound": model})
        if isinstance(binding, RunnableBinding)
        else model
    )


def _batch_ids(batch: Sequence[BaseMessage]) -> tuple[list[UUID], list[str]]:
    """Inspect untouched results, including declines and mixed-batch errors."""
    if not batch or not isinstance(batch[0], AIMessage):
        raise SteeringUnavailable("Missing assistant tool batch.")
    expected = [call.get("id") for call in batch[0].tool_calls]
    tools = [m for m in batch if isinstance(m, ToolMessage)]
    actual = [m.tool_call_id for m in tools]
    if (
        not expected
        or not all(expected)
        or len(set(expected)) != len(expected)
        or len(expected) != len(actual)
        or set(expected) != set(actual)
        or list(batch[1 : 1 + len(tools)]) != tools
        or any(
            not isinstance(m, HumanMessage)
            or m.additional_kwargs.get(PERSIST_ROLE_KEY) != PERSIST_ROLE_EVENT
            for m in batch[1 + len(tools) :]
        )
        or any(not m.id for m in batch)
    ):
        raise SteeringUnavailable("The tool batch has missing or ambiguous results.")
    ids = [UUID(_coerce_row_id(m.id)) for m in batch]
    if len(set(ids)) != len(ids):
        raise SteeringUnavailable("The tool batch has conflicting row identities.")
    return ids, actual


@dataclass
class SessionSteering:
    db: Any
    authority: SessionParentAuthority
    turn_id: int
    input_id: UUID
    epoch: int
    emit: Callable[[str, dict], None]
    process_generation: str | None = None
    activation_id: UUID = field(default_factory=uuid4)
    revision: int | None = None
    # Insertion order is the receipt order, independent of content equality.
    corrections: dict[str, dict] = field(default_factory=dict)
    pending: list[str] = field(default_factory=list)
    pending_context: list[BaseMessage] = field(default_factory=list)
    attempt: UUID | None = None

    @property
    def thread_id(self) -> UUID:
        return self.authority.parent_thread_id

    @property
    def active(self) -> bool:
        return bool(self.corrections)

    async def open(self) -> bool:
        """Verify the exact scheduling input and owner before publishing it."""
        async with self.db.acquire() as conn, conn.transaction():
            await self._owner(conn)
            self.revision = await conn.fetchval(
                """SELECT conversation_revision FROM threads t
                   WHERE id=$1 AND events_epoch=$2
                     AND to_regclass('thread_submissions') IS NOT NULL
                     AND EXISTS (SELECT 1 FROM thread_messages
                                 WHERE thread_id=t.id AND id=$3 AND role='human'
                                   AND rewound_at IS NULL)""",
                self.thread_id,
                self.epoch,
                self.input_id,
            )
        return self.revision is not None

    async def _owner(self, conn: Any) -> None:
        # This shared fence locks threads first, then the exact pinned agent
        # or queue claim (including executor pod UID and active claim token).
        await require_session_parent_authority(
            conn, self.authority, parent_thread_id=self.thread_id, delivery_event=True
        )

    async def _fence(self, conn: Any) -> None:
        await self._owner(conn)
        current = await conn.fetchval(
            """SELECT 1 FROM threads t
                 JOIN thread_messages m ON m.thread_id=t.id AND m.id=$3
                 LEFT JOIN thread_input_deliveries d ON d.message_id=m.id
                 CROSS JOIN LATERAL (
                    SELECT kind, payload FROM thread_events
                     WHERE thread_id=t.id AND epoch=t.events_epoch
                       AND kind IN ('turn.started','turn.completed','turn.error',
                                    'session.ended','session.suspended')
                     ORDER BY seq DESC LIMIT 1
                 ) e
                WHERE t.id=$1 AND t.events_epoch=$2 AND t.conversation_revision=$4
                  AND COALESCE(d.admitted_turn_number,m.turn_number)=$5
                  AND m.role='human' AND m.rewound_at IS NULL
                  AND (d.message_id IS NULL OR (
                      d.thread_id=t.id AND d.source='direct_human' AND d.state='admitted'
                      AND d.owner_runtime_generation=$7::uuid
                  ))
                  AND e.kind='turn.started' AND e.payload->>'activation_id'=$6
                  AND e.payload->>'input_id'=m.id::text
                  AND e.payload->>'turn_id'=COALESCE(d.admitted_turn_number,m.turn_number)::text
                  AND (t.execution_lane='pinned' OR EXISTS (
                      SELECT 1 FROM run_queue q WHERE q.unit_id=t.id
                        AND q.interrupt_admission_turn_id=$5
                        AND q.interrupt_admission_lease_token=q.lease_token
                        AND q.leased_until > clock_timestamp()
                        AND NOT EXISTS (
                           SELECT 1 FROM thread_interrupt_requests r
                            WHERE r.thread_id=q.unit_id AND r.target_turn_id=$5
                              AND r.accepted_lease_token=q.lease_token
                              AND (r.outcome IS NULL OR r.outcome='applied')
                        )
                  ))""",
            self.thread_id,
            self.epoch,
            self.input_id,
            self.revision,
            self.turn_id,
            str(self.activation_id),
            self.process_generation,
        )
        if not current:
            raise SteeringUnavailable("The steering target is no longer active.")

    async def pickup(self, batch: Sequence[BaseMessage]) -> list[HumanMessage]:
        """Reserve a finite prefix after verifying every preceding durable row."""
        async with self.db.acquire() as conn, conn.transaction():
            # No additional owner locks on a turn with no corrections. An
            # arrival after this probe is eligible at the following boundary.
            if not await conn.fetchval(
                """SELECT 1 FROM thread_submissions WHERE thread_id=$1
                   AND activation_id=$2 AND state='held' LIMIT 1""",
                self.thread_id,
                self.activation_id,
            ):
                return []
            await self._fence(conn)
            ids, tool_ids = _batch_ids(batch)
            stored = await conn.fetch(
                """SELECT id, role, tool_call_id, seq, tool_calls FROM thread_messages
                    WHERE thread_id=$1 AND turn_number=$2 AND rewound_at IS NULL
                      AND id=ANY($3::uuid[])""",
                self.thread_id,
                self.turn_id,
                ids,
            )
            rows = {r["id"]: r for r in stored}
            if len(rows) != len(ids) or rows[ids[0]]["role"] != "ai":
                raise SteeringUnavailable("The tool batch could not be saved in full.")
            assistant = rows[ids[0]]
            calls = assistant["tool_calls"] or []
            if isinstance(calls, str):
                calls = json.loads(calls)
            if [c.get("id") for c in calls] != [
                c["id"] for c in batch[0].tool_calls
            ] or any(
                rows[mid]["seq"] <= assistant["seq"]
                or rows[mid]["role"]
                != msg.additional_kwargs.get(PERSIST_ROLE_KEY, msg.type)
                or rows[mid]["tool_call_id"] != getattr(msg, "tool_call_id", None)
                for mid, msg in zip(ids[1:], batch[1:])
            ):
                raise SteeringUnavailable(
                    "The durable tool batch does not match the live results."
                )
            claims = await conn.fetch(
                """WITH prefix AS (
                    SELECT id FROM thread_submissions
                    WHERE thread_id=$1 AND activation_id=$2 AND turn_id=$3
                      AND input_id=$4 AND conversation_revision=$5
                      AND action='steer' AND state='held'
                    ORDER BY ordinal LIMIT $6 FOR UPDATE
                )
                UPDATE thread_submissions SET state='preparing', after_tool_id=$7
                 WHERE id IN (SELECT id FROM prefix)
                 RETURNING id, version, ordinal, content, after_tool_id""",
                self.thread_id,
                self.activation_id,
                self.turn_id,
                self.input_id,
                self.revision,
                _PICKUP_LIMIT,
                tool_ids[-1],
            )
        result = []
        for claim in sorted(claims, key=lambda row: row["ordinal"]):
            key = str(claim["id"])
            self.corrections[key] = {**claim, "batch": str(ids[0])}
            self.pending.append(key)
            msg = HumanMessage(
                id=key,
                content=claim["content"],
                additional_kwargs={CORRECTION_ID_KEY: key},
            )
            pin_turn_input(msg)
            result.append(msg)
        return result

    def without_provisional(self, messages: Sequence[BaseMessage]) -> list[BaseMessage]:
        excluded = set(self.pending)
        excluded.update(m.id for m in self.pending_context)
        return [
            m
            for m in messages
            if m.id not in excluded
            and m.additional_kwargs.get(CORRECTION_ID_KEY) not in excluded
        ]

    def release(self, messages: list[BaseMessage]) -> None:
        if self.active:
            for msg in messages:
                if msg.id in self.corrections:
                    unpin_turn_input(msg)
            messages[:] = self.without_provisional(messages)

    def _membership(self, request: list[BaseMessage]) -> list[dict]:
        members = []
        for index, msg in enumerate(request):
            key = msg.additional_kwargs.get(CORRECTION_ID_KEY)
            if key not in self.corrections and msg.id not in self.corrections:
                continue
            if msg.id != key or not isinstance(msg, HumanMessage):
                raise SteeringUnavailable("A correction lost its identity.")
            claim = self.corrections[key]
            if msg.content != claim["content"] and not (
                msg.additional_kwargs.get(FOLDED_KEY)
                and isinstance(msg.content, str)
                and msg.content.startswith(claim["content"] + ENTRY_SEPARATOR)
            ):
                raise SteeringUnavailable(
                    "A correction was shortened during preparation."
                )
            members.append(
                {
                    "id": key,
                    "version": claim["version"],
                    "position": index,
                    "batch": claim["batch"],
                    "after_tool_id": claim["after_tool_id"],
                }
            )
        if [m["id"] for m in members] != list(self.corrections):
            raise SteeringUnavailable(
                "A correction was omitted, duplicated or reordered."
            )
        return members

    async def dispatch(self, request, binding, manager, config, fields):
        """Bind the final, folded request to a committed intent before I/O."""
        provider = _single_attempt(binding)
        members = self._membership(request)
        model = config.llm.model
        limit = config.limits.model_max_context_tokens
        count = manager.get_token_count(request)
        tools = fields.get("tool_schemas")
        if tools:
            count += count_text_tokens(json.dumps(tools, default=str), model)
        cap = fields.get("model_kwargs", {}).get("max_tokens") or 0
        if count + cap > limit:
            raise SteeringUnavailable(
                "The corrections do not fit in the model context. Review them before sending again."
            )
        encoded = json.dumps(
            [model, fields, [m.model_dump() for m in request]],
            ensure_ascii=False,
            default=str,
            separators=(",", ":"),
        ).encode()
        digest = hashlib.sha256(encoded).hexdigest()
        attempt = uuid4()
        membership = json.dumps(
            {
                "turn_id": self.turn_id,
                "input_id": str(self.input_id),
                "revision": self.revision,
                "corrections": members,
                "order": [[m.type, m.id] for m in request],
            }
        )
        async with self.db.acquire() as conn, conn.transaction():
            await self._fence(conn)
            for key in self.pending:
                claim = self.corrections[key]
                if not await conn.fetchval(
                    """UPDATE thread_submissions SET state='dispatching', attempt_id=$1
                        WHERE id=$2 AND thread_id=$3 AND activation_id=$4
                          AND state='preparing' AND version=$5 RETURNING 1""",
                    attempt,
                    claim["id"],
                    self.thread_id,
                    self.activation_id,
                    claim["version"],
                ):
                    raise SteeringUnavailable("A correction changed before dispatch.")
            await conn.execute(
                """INSERT INTO thread_submission_attempts
                       (id, thread_id, activation_id, submission_ids, fingerprint, membership, state)
                   VALUES ($1,$2,$3,$4::uuid[],$5,$6::jsonb,'dispatching')""",
                attempt,
                self.thread_id,
                self.activation_id,
                [c["id"] for c in self.corrections.values()],
                digest,
                membership,
            )
        self.attempt = attempt
        return provider

    async def observe(self, chunk: AIMessage) -> None:
        """A response ID or actual generated data is evidence. A local
        LangChain run ID, a heartbeat and an HTTP request ID are not.
        """
        if self.attempt is None:
            return
        meta = chunk.response_metadata or {}
        provider_id = meta.get("id") or getattr(chunk, "id", None)
        if not isinstance(provider_id, str) or not provider_id.startswith(
            ("resp_", "chatcmpl-", "msg_", "gen-")
        ):
            provider_id = None
        if not (
            provider_id
            or chunk.content
            or chunk.tool_calls
            or meta.get("finish_reason")
            or meta.get("stop_reason")
            or getattr(chunk, "tool_call_chunks", None)
        ):
            return
        async with self.db.acquire() as conn, conn.transaction():
            # Stop after dispatch cannot retract a provider response. This
            # evidence write still requires the same life and exact attempt.
            await self._owner(conn)
            if not await conn.fetchval(
                """UPDATE thread_submission_attempts SET state='included',
                          provider_id=$2, updated_at=clock_timestamp()
                    WHERE id=$1 AND state='dispatching' RETURNING 1""",
                self.attempt,
                provider_id,
            ):
                raise SteeringUnavailable("The steering attempt is no longer current.")
            for key in self.pending:
                claim = self.corrections[key]
                version = await conn.fetchval(
                    """UPDATE thread_submissions SET state='included', message_id=id
                       WHERE id=$1 AND thread_id=$2 AND activation_id=$3
                         AND attempt_id=$4 AND state='dispatching' RETURNING version""",
                    claim["id"],
                    self.thread_id,
                    self.activation_id,
                    self.attempt,
                )
                if version is None:
                    raise SteeringUnavailable("A correction could not be reconciled.")
                await conn.execute(
                    """INSERT INTO thread_messages
                           (id, thread_id, role, turn_number, content, additional_kwargs)
                       VALUES ($1,$2,'correction',$3,$4,$5::jsonb)""",
                    claim["id"],
                    self.thread_id,
                    self.turn_id,
                    claim["content"],
                    json.dumps({CORRECTION_ID_KEY: key}),
                )
                claim["version"] = version
            # Context planned after the pickup folds into the last correction.
            # Insert it after its carrier so a cold restore makes the same fold.
            for entry in self.pending_context:
                row = _serialize_message_row(entry, self.turn_id)
                await conn.execute(
                    """INSERT INTO thread_messages
                           (id, thread_id, role, turn_number, content, additional_kwargs)
                       VALUES ($1,$2,'context',$3,$4,$5::jsonb)""",
                    UUID(_coerce_row_id(entry.id)),
                    self.thread_id,
                    self.turn_id,
                    row["content"],
                    json.dumps(row["additional_kwargs"]),
                )
        self.attempt = None
        self.pending_context.clear()
        included, self.pending = self.pending, []
        for key in included:
            claim = self.corrections[key]
            self.emit(
                "turn.correction",
                {
                    "turn_id": self.turn_id,
                    "id": key,
                    "content": claim["content"],
                    "after_tool_id": claim["after_tool_id"],
                },
            )

    async def failed(
        self, error: BaseException | None, *, not_sent: bool = False
    ) -> None:
        """A missing response is ambiguous. Never retry even a rejected call."""
        if self.attempt is None:
            return
        rejected = not_sent or getattr(error, "status_code", None) in {
            400,
            401,
            403,
            404,
            413,
            422,
            429,
        }
        async with self.db.acquire() as conn, conn.transaction():
            await self._owner(conn)
            await conn.execute(
                """UPDATE thread_submission_attempts SET state=$2, error_kind=$3,
                        updated_at=clock_timestamp() WHERE id=$1 AND state='dispatching'""",
                self.attempt,
                "failed" if rejected else "uncertain",
                "not_sent"
                if not_sent
                else type(error).__name__
                if error
                else "no_response",
            )
            await conn.execute(
                """UPDATE thread_submissions SET state=$3
                    WHERE thread_id=$1 AND attempt_id=$2 AND state='dispatching'""",
                self.thread_id,
                self.attempt,
                "review" if rejected else "uncertain",
            )
        self.attempt = None
