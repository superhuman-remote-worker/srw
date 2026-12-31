import type {ProjectMemberRole, Thread} from '../models/api.model';
import {pickOwnDefaultProject} from './own-default-project';
import {newestSessionFirst} from './session-recency';

/** What the choice reads of a project. */
export interface NewWorkProject {
  id: string;
  is_default?: boolean;
  status?: string;
  user_role?: ProjectMemberRole | null;
}

/** What the choice reads of a Session. */
export type RecentSession = Pick<
  Thread,
  'user_id' | 'project_id' | 'last_message_at' | 'created_at' | 'retirement_permanent' | 'metadata'
>;

/** The project whose page `url` is; null for any other page. New chat from there names it. */
export function projectOfPage(url: string): string | null {
  const id = /^\/projects\/([^/?#]+)/.exec(url)?.[1];
  return id ? decodeURIComponent(id) : null;
}

/**
 * The project new work starts in: New chat, the New Session form and the New
 * Job form all ask here, so they agree. In this order:
 *
 * 1. the project the caller names (`/?project=<id>`);
 * 2. the project of the user's most recent Session, the first one in the rail
 *    (core/util/session-recency.ts);
 * 3. their only project besides the personal one;
 * 4. their personal project.
 *
 * Each must be in `projects`, the user's own active list: a project they
 * left, or that was archived or deleted, is passed over.
 */
export function pickNewWorkProject<T extends NewWorkProject>(
  projects: readonly T[],
  from: {
    named?: string | null;
    sessions?: readonly RecentSession[];
    userId?: string | null;
    ownDefaultProjectId?: string | null;
  },
): T | undefined {
  const usable = projects.filter((p) => p.status !== 'archived');
  const byId = new Map(usable.map((p) => [p.id, p]));
  const named = from.named ? byId.get(from.named) : undefined;
  if (named) return named;

  const last = [...(from.sessions ?? [])]
    .filter((session) => isOwnSession(session, from.userId))
    .sort(newestSessionFirst)
    .map((session) => (session.project_id ? byId.get(session.project_id) : undefined))
    .find((project) => project !== undefined);
  if (last) return last;

  // Every `is_default` project is somebody's personal one: a colleague can
  // share theirs, and that is no project of the user's own choosing.
  const others = usable.filter((p) => !p.is_default && p.id !== from.ownDefaultProjectId);
  return others.length === 1 ? others[0] : pickOwnDefaultProject(usable, from.ownDefaultProjectId);
}

/**
 * A Session this user had: not a colleague's (an administrator's list holds
 * them), not one without a user, not one being deleted, and not the standing
 * Session of a project's officer, whose activity is its own.
 */
function isOwnSession(session: RecentSession, userId: string | null | undefined): boolean {
  if (!session.user_id || !userId || session.user_id !== userId) return false;
  if (session.retirement_permanent === true) return false;
  const officer = (session.metadata as {config_override?: {officer?: {enabled?: unknown}}} | undefined)
    ?.config_override?.officer?.enabled;
  return officer !== true && officer !== 'true';
}
