import type {Thread} from '../models/api.model';

type SessionTimes = Pick<Thread, 'last_message_at' | 'created_at'>;

/**
 * When something was last said in a Session, or when it was created if nothing
 * was. The server orders the list by it. Not `last_activity`: workspace upkeep
 * moves that, and so does opening a Session that waits.
 */
export function sessionDate(session: SessionTimes): string {
  return session.last_message_at ?? session.created_at;
}

/** Sort order: newest first; a Session without a readable date comes last. */
export function newestSessionFirst(a: SessionTimes, b: SessionTimes): number {
  return time(b) - time(a);
}

function time(session: SessionTimes): number {
  const value = Date.parse(sessionDate(session));
  return Number.isFinite(value) ? value : 0;
}
