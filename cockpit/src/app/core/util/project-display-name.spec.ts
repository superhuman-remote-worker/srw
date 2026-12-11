import {describe, expect, it} from 'vitest';
import {isOwnGeneratedPersonalProject, projectDisplayName} from './project-display-name';

const OWN = '9f1c2d3e-0000-4000-8000-000000000001';
const OTHER = '9f1c2d3e-0000-4000-8000-000000000002';

describe('projectDisplayName', () => {
  it.each([
    ["Ada's Project", OWN, 'Personal project'],
    ["Ada Lovelace's Workspace", OWN, 'Personal project'],
    ["Ada's Project", OWN.toUpperCase(), 'Personal project'],
    ['Research', OWN, 'Research'],
    ["Ada's Project notes", OWN, "Ada's Project notes"],
    ["Bob's Project", OTHER, "Bob's Project"],
  ])('shows %j (project %s) as %j to its owner', (name, id, shown) => {
    expect(projectDisplayName(name, id, OWN, 'Personal project')).toBe(shown);
  });

  it('keeps the stored name without a signed-in owner, a project id or a label', () => {
    expect(projectDisplayName("Ada's Project", OWN, null, 'Personal project')).toBe("Ada's Project");
    expect(projectDisplayName("Ada's Project", null, OWN, 'Personal project')).toBe("Ada's Project");
    expect(projectDisplayName("Ada's Project", OWN, OWN, '')).toBe("Ada's Project");
  });

  it('passes a missing name through', () => {
    expect(projectDisplayName(null, OWN, OWN, 'Personal project')).toBeNull();
    expect(projectDisplayName(undefined, OWN, OWN, 'Personal project')).toBeUndefined();
    expect(isOwnGeneratedPersonalProject('', OWN, OWN)).toBe(false);
  });
});
