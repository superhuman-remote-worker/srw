import {ProjectMemberRole} from '../models/api.model';

/**
 * Whether the Cockpit offers the controls that change a job: rename, pause,
 * resume, cancel, approve, reply, retry, promote, the IDE (it edits the job's
 * workspace) and the cloud export or re-sync (it writes into the owner's
 * folder). A viewer keeps what changes nothing shared: reading, opening an
 * exported folder, a review session of their own.
 *
 * The server decides (`require_job_control`: the job's owner, an admin, or a
 * project member with editor or above). This only keeps a project viewer from
 * seeing controls that would answer 403, so it hides them in the one case it
 * is sure of: the caller is a viewer of the job's project and does not own the
 * job. Anything it does not know (no user yet, a project missing from the
 * loaded list) stays offered.
 */
export function mayChangeJob(
  job: {user_id?: string | null; project_id?: string | null},
  user: {id: string; is_admin?: boolean} | null,
  roleInProject: (projectId: string) => ProjectMemberRole | null | undefined,
): boolean {
  if (!user || user.is_admin) return true;
  if (job.user_id && job.user_id === user.id) return true;
  if (!job.project_id) return true;
  return roleInProject(job.project_id) !== 'viewer';
}

/** The caller's role per project, from a membership-aware project list. */
export function projectRoles(
  projects: readonly {id: string; user_role?: ProjectMemberRole | null}[] | null | undefined,
): ReadonlyMap<string, ProjectMemberRole> {
  const roles = new Map<string, ProjectMemberRole>();
  for (const project of projects ?? []) {
    if (project.user_role) roles.set(project.id, project.user_role);
  }
  return roles;
}
