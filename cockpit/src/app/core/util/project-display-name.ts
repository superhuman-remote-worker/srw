/**
 * The name the Cockpit shows for a project (owner, 2026-12-08): the caller's
 * own personal project reads "Personal project" while it still has the name the
 * server gave it on sign-up ("<display name>'s Project", or "…'s Workspace"
 * from older installs). Display only: the stored name is unchanged and is what
 * edit fields, exports and the API carry; a name the owner chose is shown as
 * is; anyone else's personal project (an admin sees those) keeps its name.
 */

/** The translation key of the label. */
export const PERSONAL_PROJECT_LABEL_KEY = 'projects.personalName';

/** The names the server gives a personal project when it creates it. */
const GENERATED_PERSONAL_NAME = /'s (Project|Workspace)$/;

/** Whether this is the caller's own personal project under its generated name. */
export function isOwnGeneratedPersonalProject(
  name: string | null | undefined,
  projectId: string | null | undefined,
  ownDefaultProjectId: string | null | undefined,
): boolean {
  if (!name || !projectId || !ownDefaultProjectId) return false;
  return sameId(projectId, ownDefaultProjectId) && GENERATED_PERSONAL_NAME.test(name);
}

/** The name to show: `personalLabel` for the caller's own generated one, else the stored name. */
export function projectDisplayName(
  name: string,
  projectId: string | null | undefined,
  ownDefaultProjectId: string | null | undefined,
  personalLabel: string,
): string;
export function projectDisplayName(
  name: string | null | undefined,
  projectId: string | null | undefined,
  ownDefaultProjectId: string | null | undefined,
  personalLabel: string,
): string | null | undefined;
export function projectDisplayName(
  name: string | null | undefined,
  projectId: string | null | undefined,
  ownDefaultProjectId: string | null | undefined,
  personalLabel: string,
): string | null | undefined {
  return personalLabel && isOwnGeneratedPersonalProject(name, projectId, ownDefaultProjectId) ? personalLabel : name;
}

function sameId(left: string, right: string): boolean {
  return left.toLowerCase() === right.toLowerCase();
}
