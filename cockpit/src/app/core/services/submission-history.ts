import type { SessionSubmission } from '../models/session-submission.model';
import type { Turn, UserTurn } from '../models/turn.model';
import { insertCorrection } from './turn-reducer';
import { attachmentTypeFromName, parseAttachmentHint } from './upload-stage';

export function restoredPrompt(id: string, content: string, timestamp: number): UserTurn {
  const {text, names} = parseAttachmentHint(content);
  return {
    kind: 'user', id, content: text, timestamp, historical: true,
    ...(names.length ? {
      attachments: names.map((name, index) => ({
        id: `${id}:attachment:${index}`,
        name: name.split('/').pop() || name,
        size: 0,
        mimeType: attachmentTypeFromName(name),
        path: `uploads/${name}`,
      })),
    } : {}),
  };
}

/** Merge delivered prompts and corrections into the live stream, regardless
 * of whether the answer, receipt or history arrived first. Never synthesize a
 * running turn, touch its clock, or match identical prompts by their text. */
export function projectSubmissions(turns: Turn[], items: SessionSubmission[]): Turn[] {
  if (!items.length) return turns;
  const prompts = new Map<number, UserTurn>();
  const provisional = new Set<string>();
  const loaded = new Set(turns.filter(t => t.kind === 'user').map(t => t.id));
  const corrections = new Map<number, SessionSubmission[]>();
  for (const item of items) {
    if (item.state === 'starting' && item.message_id) provisional.add(item.message_id);
    if (item.turn_id === null) continue;
    if (item.state === 'started' && item.message_id && !loaded.has(item.message_id)) {
      prompts.set(item.turn_id, restoredPrompt(item.message_id, item.content, Date.parse(item.created_at)));
    }
    if (item.state === 'included') {
      const group = corrections.get(item.turn_id) ?? [];
      group.push(item);
      corrections.set(item.turn_id, group);
    }
  }
  if (!provisional.size && !prompts.size && !corrections.size) return turns;
  const result: Turn[] = [];
  let newestTurn = 0;
  for (const turn of turns) {
    if (turn.kind === 'user' && provisional.has(turn.id)) continue;
    if (turn.kind !== 'assistant' || turn.turnNumber === undefined) {
      result.push(turn);
      continue;
    }
    newestTurn = Math.max(newestTurn, turn.turnNumber);
    const prompt = prompts.get(turn.turnNumber);
    if (prompt) {
      result.push(prompt);
      prompts.delete(turn.turnNumber);
    }
    let assistant = turn;
    for (const item of corrections.get(turn.turnNumber) ?? []) {
      assistant = insertCorrection(assistant, {
        kind: 'correction', id: item.id, content: item.content, startedAt: Date.parse(item.updated_at),
      }, item.after_tool_id);
    }
    result.push(assistant);
  }
  // The head may beat its opening frame. Unmatched *older* items belong
  // to a previous history page and must never appear at the live tail.
  const next = prompts.get(newestTurn + 1);
  if (newestTurn && next) result.push(next);
  return result;
}
