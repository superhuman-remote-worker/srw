"""Transcript visibility shared by the model restore and Cockpit readers."""

# A correction is usable only after the actual model attempt was confirmed.
# The primary key prevents a replayed claim from creating a second position.
# Join by identity rather than text, which can legitimately repeat.
INCLUDED_CORRECTION_SQL = """
(
    message.role <> 'correction' OR EXISTS (
        SELECT 1 FROM thread_submissions AS submission
        JOIN thread_messages AS parent
          ON parent.thread_id = submission.thread_id
         AND parent.id = submission.input_id
         AND parent.rewound_at IS NULL
         AND parent.role = 'human'
        LEFT JOIN thread_input_deliveries AS parent_delivery
          ON parent_delivery.message_id = parent.id
        WHERE submission.thread_id = message.thread_id
          AND submission.id = message.id
          AND submission.message_id = message.id
          AND submission.action = 'steer'
          AND submission.state = 'included'
          AND submission.turn_id = message.turn_number
          AND COALESCE(parent_delivery.admitted_turn_number, parent.turn_number)
                = message.turn_number
    )
)
"""
