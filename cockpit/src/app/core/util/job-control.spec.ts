import {describe, expect, it} from 'vitest';
import {mayChangeJob, projectRoles} from './job-control';

const ME = {id: 'me', is_admin: false};
const roles = projectRoles([
  {id: 'viewed', user_role: 'viewer'},
  {id: 'edited', user_role: 'editor'},
  {id: 'owned', user_role: 'owner'},
  {id: 'unknown-role'},
]);
const roleOf = (projectId: string) => roles.get(projectId);

describe('mayChangeJob', () => {
  it('hides the controls from a viewer of the job project', () => {
    expect(mayChangeJob({user_id: 'someone', project_id: 'viewed'}, ME, roleOf)).toBe(false);
  });

  it('offers them to an editor and to a project owner', () => {
    expect(mayChangeJob({user_id: 'someone', project_id: 'edited'}, ME, roleOf)).toBe(true);
    expect(mayChangeJob({user_id: 'someone', project_id: 'owned'}, ME, roleOf)).toBe(true);
  });

  it('offers them to the job owner even in a project they only view', () => {
    expect(mayChangeJob({user_id: 'me', project_id: 'viewed'}, ME, roleOf)).toBe(true);
  });

  it('offers them to an admin whatever the role', () => {
    const admin = {id: 'admin', is_admin: true};
    expect(mayChangeJob({user_id: 'someone', project_id: 'viewed'}, admin, roleOf)).toBe(true);
  });

  it('stays out of the way when it does not know', () => {
    // No user yet, a job without a project, a project the list does not hold
    // (the list is capped) or one without a role: the server answers.
    expect(mayChangeJob({user_id: 'someone', project_id: 'viewed'}, null, roleOf)).toBe(true);
    expect(mayChangeJob({user_id: 'someone', project_id: null}, ME, roleOf)).toBe(true);
    expect(mayChangeJob({user_id: 'someone', project_id: 'not-loaded'}, ME, roleOf)).toBe(true);
    expect(mayChangeJob({user_id: 'someone', project_id: 'unknown-role'}, ME, roleOf)).toBe(true);
  });
});

describe('projectRoles', () => {
  it('keeps only the projects that carry a role', () => {
    expect([...roles.keys()]).toEqual(['viewed', 'edited', 'owned']);
    expect(projectRoles(null).size).toBe(0);
  });
});
