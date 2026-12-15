"""Framework-free SQL predicates shared by rewind preview and application."""

from __future__ import annotations


from shared.thread_conversation import INCLUDED_CORRECTION_SQL


class UnsafeRewind(RuntimeError):
    """The target or authority changed, or this cut has unresolved work."""


# A target must be an ordinary user prompt. A pinned queue handoff uses a
# direct_human delivery. Server-authored events and image carriers cannot be
# targets, even on legacy transcripts where the latter have a human role.
_USER_PROMPT = """
    message.role = 'human'
    AND NOT (
        message.tool_calls IS NULL
        AND message.tool_call_id IS NULL
        AND message.content ~ '^Image content from tool call [^[:space:]]+:[[:space:]]*$'
    )
    AND (delivery.message_id IS NULL OR delivery.source = 'direct_human')
"""
LIVE_USER_TARGET_SQL = f"""
SELECT message.id, message.seq, message.content, message.turn_number, message.role
FROM thread_messages AS message
LEFT JOIN thread_input_deliveries AS delivery ON delivery.message_id = message.id
WHERE message.thread_id = $1::uuid
  AND message.id = $2::uuid
  AND message.rewound_at IS NULL
  AND {_USER_PROMPT}
"""


# $2 is the *identity* of the original scheduling input, not a threshold
# on insertion order. Rows of a retained turn can be newer than that input.
# The same selection drives preview, memory guards, both lanes, detached
# rewind and the straggler sweep. Keep the tombstoned target resolvable for
# the last of those. Refuse an unprovable cut before touching anything.
_CUT = f"""
target AS (
    SELECT COALESCE(delivery.admitted_turn_number, message.turn_number) AS turn,
           message.rewound_at
    FROM thread_messages AS message
    LEFT JOIN thread_input_deliveries AS delivery ON delivery.message_id = message.id
    WHERE message.thread_id = $1::uuid AND message.seq = $2::bigint
      AND {_USER_PROMPT}
),
live AS (
    SELECT message.id, message.seq, message.role,
           COALESCE(delivery.admitted_turn_number, message.turn_number) AS turn,
           ({_USER_PROMPT}) AS is_input
    FROM thread_messages AS message
    LEFT JOIN thread_input_deliveries AS delivery ON delivery.message_id = message.id
    WHERE message.thread_id = $1::uuid AND message.rewound_at IS NULL
),
selected AS (
    SELECT live.id FROM live CROSS JOIN target
    WHERE live.turn >= target.turn
       OR (live.turn IS NULL AND live.role IN ('summary','error') AND live.seq >= $2)
)
"""

_ELIGIBILITY = f"""
eligibility AS (
    SELECT CASE
        WHEN NOT EXISTS (SELECT FROM target WHERE turn IS NOT NULL AND rewound_at IS NULL)
            THEN 'target_invalid'
        WHEN EXISTS (SELECT FROM thread_submissions WHERE thread_id=$1
                     AND state NOT IN ('started','included','removed'))
            THEN 'pending_submission'
        WHEN EXISTS (
            SELECT FROM thread_submission_attempts AS attempt
            WHERE attempt.thread_id=$1 AND attempt.state IN ('dispatching','uncertain')
              AND (cardinality(attempt.submission_ids) = 0 OR EXISTS (
                  SELECT FROM unnest(attempt.submission_ids) AS member(id)
                  LEFT JOIN thread_submissions AS s ON s.id=member.id AND s.thread_id=$1
                  WHERE s.state IS DISTINCT FROM 'removed'
              ))
        ) THEN 'pending_submission_attempt'
        WHEN EXISTS (SELECT FROM thread_input_deliveries WHERE thread_id=$1
                     AND state NOT IN ('settled','cancelled'))
            THEN 'pending_input_delivery'
        WHEN EXISTS (SELECT FROM live WHERE turn IS NULL AND role NOT IN ('summary','error'))
          OR EXISTS (SELECT FROM live WHERE is_input GROUP BY turn HAVING COUNT(*) > 1)
          OR EXISTS (
              SELECT FROM thread_messages AS message
              WHERE message.thread_id=$1 AND message.rewound_at IS NULL
                AND NOT {INCLUDED_CORRECTION_SQL}
          )
          OR EXISTS (
              SELECT FROM thread_submissions AS s
              LEFT JOIN live ON live.id=s.message_id
              WHERE s.thread_id=$1 AND s.state IN ('started','included')
                AND (live.id IS NULL OR (s.state='started' AND NOT live.is_input)
                     OR (s.state='included' AND live.role <> 'correction'))
          )
            THEN 'ambiguous_turn'
    END AS refusal,
    EXISTS (
        SELECT FROM live WHERE (live.seq >= $2) IS DISTINCT FROM
            EXISTS (SELECT FROM selected WHERE selected.id=live.id)
    ) AS interleaved
)
"""

REWIND_PREVIEW_SQL = f"""
WITH {_CUT}, {_ELIGIBILITY}
SELECT refusal, interleaved, (SELECT COUNT(*) FROM selected) AS swept_count
FROM eligibility
"""

# The caller holds the thread lock. The submission trigger advances the
# change cursor on each tombstone, so even a retry sees the removed state.
REWIND_SWEEP_SQL = f"""
WITH {_CUT}, {_ELIGIBILITY},
swept AS (
    UPDATE thread_messages SET rewound_at = now()
    WHERE thread_id=$1 AND rewound_at IS NULL
      AND id IN (SELECT id FROM selected)
      AND (SELECT refusal FROM eligibility) IS NULL
    RETURNING id
), removed AS (
    UPDATE thread_submissions SET state='removed', content=''
    WHERE thread_id=$1 AND message_id IN (SELECT id FROM swept)
      AND state IN ('included','started')
)
SELECT COUNT(*) FROM swept
"""

# A straggler belongs to the abandoned turn only until another live input
# takes that number. Never sweep a successor or a retained earlier turn.
REWIND_RESWEEP_SQL = f"""
WITH {_CUT},
swept AS (
    UPDATE thread_messages SET rewound_at = now()
    WHERE thread_id=$1 AND rewound_at IS NULL
      AND id IN (SELECT id FROM selected)
      AND EXISTS (SELECT FROM target WHERE rewound_at IS NOT NULL)
      AND NOT EXISTS (SELECT FROM live JOIN selected USING(id) WHERE is_input)
    RETURNING 1
)
SELECT COUNT(*) FROM swept
"""

SURVIVING_TURN_SQL = """
SELECT COALESCE(MAX(COALESCE(delivery.admitted_turn_number, message.turn_number)), 0)
FROM thread_messages AS message
LEFT JOIN thread_input_deliveries AS delivery ON delivery.message_id = message.id
WHERE message.thread_id=$1 AND message.rewound_at IS NULL
  AND message.role NOT IN ('summary', 'error')
"""

SESSION_MEMORY_REWIND_GUARD_SQL = f"""
WITH {_CUT}
SELECT effect.producer_id
FROM completion_effects AS effect
JOIN thread_messages AS boundary
  ON boundary.thread_id = effect.scope_id
 AND boundary.turn_execution_id = effect.producer_id
WHERE effect.producer_kind = 'session_turn'
  AND effect.effect_name = 'final_memory_extraction'
  AND effect.scope_id = $1::uuid
  AND effect.state = 'pending'
  AND boundary.id IN (SELECT id FROM selected)
ORDER BY boundary.seq, effect.producer_id
"""


# A subagent row ``child`` of the session ``$1`` that recovery still owes
# something: a live child, or a foreground child that ended after its durable
# parent call but whose result never reached the parent. The ToolMessage is the
# delivery fact; the recovery stamp closes a child recovery already settled.
# The agent-facing live list (``list_live_session_subagent_threads``) and
# rewind's pending-child check both read this one predicate, so what recovery
# still owes and what blocks a rewind cannot drift apart.
LIVE_SESSION_CHILD_PREDICATE_SQL = """
    child.kind = 'subagent'
    AND child.parent_job_id IS NULL
    AND child.parent_thread_id = $1::uuid
    AND (
        (child.status IN ('created', 'active')
         AND child.subagent_status IN ('queued', 'running'))
        OR (
            child.status = 'ended'
            AND child.subagent_outcome IS DISTINCT FROM 'cancelled:parent_retired'
            AND child.parent_tool_call_id IS NOT NULL
            AND COALESCE(
                child.metadata->'subagent'->>'run_in_background', 'false'
            ) = 'false'
            AND (child.metadata->>'subagent_foreground_recovery_generation')
                  IS DISTINCT FROM child.runtime_generation::text
            AND NOT EXISTS (
                SELECT 1 FROM thread_messages AS parent_result
                WHERE parent_result.thread_id = $1::uuid
                  AND parent_result.role = 'tool'
                  AND parent_result.tool_call_id = child.parent_tool_call_id
                  AND parent_result.rewound_at IS NULL
            )
            AND EXISTS (
                SELECT 1
                FROM thread_messages AS parent_call
                CROSS JOIN LATERAL jsonb_array_elements(
                    CASE WHEN jsonb_typeof(parent_call.tool_calls) = 'array'
                         THEN parent_call.tool_calls ELSE '[]'::jsonb END
                ) AS tool_call
                WHERE parent_call.thread_id = $1::uuid
                  AND parent_call.role = 'ai'
                  AND parent_call.rewound_at IS NULL
                  AND tool_call->>'id' = child.parent_tool_call_id
            )
        )
    )
"""


# Kept in one place so preview and the locked mutation cannot drift.
LIVE_SESSION_CHILD_EXISTS_SQL = f"""
SELECT EXISTS (
    SELECT 1
    FROM threads AS child
    WHERE {LIVE_SESSION_CHILD_PREDICATE_SQL}
)
"""


__all__ = [
    "LIVE_SESSION_CHILD_EXISTS_SQL",
    "LIVE_SESSION_CHILD_PREDICATE_SQL",
    "LIVE_USER_TARGET_SQL",
    "REWIND_PREVIEW_SQL",
    "REWIND_RESWEEP_SQL",
    "REWIND_SWEEP_SQL",
    "SESSION_MEMORY_REWIND_GUARD_SQL",
    "SURVIVING_TURN_SQL",
    "UnsafeRewind",
]
