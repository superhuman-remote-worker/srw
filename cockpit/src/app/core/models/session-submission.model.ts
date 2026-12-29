/** Human follow-ups are staged separately from the execution queue. */
export type FollowUpAction = 'queue' | 'steer';
export type SubmissionState =
  | 'waiting' | 'paused' | 'starting' | 'started' | 'removed'
  | 'held' | 'preparing' | 'dispatching' | 'included' | 'review' | 'uncertain';

export interface SessionSubmission {
  id: string;
  request_id: string;
  action: FollowUpAction;
  content: string;
  version: number;
  ordinal: number;
  conversation_revision: number;
  activation_id: string | null;
  turn_id: number | null;
  state: SubmissionState;
  message_id: string | null;
  after_tool_id?: string | null;
  created_at: string;
  updated_at: string;
}

export interface SubmissionIntent {
  request_id: string;
  action: FollowUpAction;
  activation_id: string | null;
  target_turn_id: number | null;
}

export interface SubmissionPage {
  cursor: number;
  reset: boolean;
  conversation_revision: number;
  queue_enabled: boolean;
  can_queue: boolean;
  can_steer: boolean;
  steer_enabled: boolean;
  activation_id: string | null;
  turn_id: number | null;
  items: SessionSubmission[];
}

/** One atomic record includes the tombstones and the cursor that covers them.
 * Capability flags are live authority and are never restored from disk. */
export interface SubmissionCheckpoint {
  key: string;
  cursor: number;
  conversation_revision: number;
  items: SessionSubmission[];
}

export function mergeSubmissions(
  previous: SessionSubmission[],
  updates: SessionSubmission[],
): SessionSubmission[] {
  const byId = new Map(previous.map(item => [item.id, item]));
  let changed = false;
  for (const item of updates) {
    if ((byId.get(item.id)?.version ?? -1) >= item.version) continue;
    // Keep the tombstone for stale receipts, discard the text.
    byId.set(item.id, item.state === 'removed' ? {...item, content: ''} : item);
    changed = true;
  }
  return changed ? [...byId.values()].sort((a, b) => a.ordinal - b.ordinal) : previous;
}

export function resolveFollowUp(
  preference: FollowUpAction | 'model_default' | undefined,
  recommendation: FollowUpAction | undefined,
): FollowUpAction {
  if (preference === 'queue' || preference === 'steer') return preference;
  return recommendation === 'steer' ? 'steer' : 'queue';
}
