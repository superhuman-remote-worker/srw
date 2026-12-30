import {describe, expect, it} from 'vitest';
import {type NewWorkProject, pickNewWorkProject, type RecentSession} from './new-work-project';

const personal: NewWorkProject = {id: 'mine', is_default: true, user_role: 'owner', status: 'active'};
const hotel: NewWorkProject = {id: 'hotel', is_default: false, user_role: 'viewer', status: 'active'};
const lab: NewWorkProject = {id: 'lab', is_default: false, user_role: 'owner', status: 'active'};
const theirs: NewWorkProject = {id: 'theirs', is_default: true, user_role: 'editor', status: 'active'};

const session = (project_id: string | null, last_message_at: string, over: Partial<RecentSession> = {}): RecentSession => ({
  user_id: 'me', project_id, last_message_at, created_at: '2026-12-01', ...over,
});
const pick = (projects: NewWorkProject[], from: Parameters<typeof pickNewWorkProject>[1] = {}) =>
  pickNewWorkProject(projects, {userId: 'me', ownDefaultProjectId: 'mine', ...from})?.id;

describe('pickNewWorkProject', () => {
  it('takes the named project before everything else', () => {
    expect(pick([personal, hotel, lab], {named: 'lab', sessions: [session('hotel', '2026-12-02')]})).toBe('lab');
  });

  it('passes over a named project the user cannot use', () => {
    expect(pick([personal, hotel, lab], {named: 'gone', sessions: [session('hotel', '2026-12-02')]})).toBe('hotel');
  });

  it("takes the project of the user's most recent Session, by its newest message", () => {
    const sessions = [session('lab', '2026-12-02T10:00:00Z'), session('hotel', '2026-12-03T09:00:00Z')];
    expect(pick([personal, hotel, lab], {sessions})).toBe('hotel');
    // The personal project is a project like any other here.
    expect(pick([personal, hotel, lab], {sessions: [session('mine', '2026-12-04'), ...sessions]})).toBe('mine');
    // One nobody wrote in yet counts from its creation.
    const started = session('lab', '', {last_message_at: null, created_at: '2026-12-05'});
    expect(pick([personal, hotel, lab], {sessions: [session('hotel', '2026-12-04'), started]})).toBe('lab');
  });

  it('is not led by a Session that only the system touched', () => {
    // Its workspace was put to sleep after the user had gone on elsewhere.
    const asleep = {...session('lab', '2026-12-02'), last_activity: '2026-12-09'};
    expect(pick([personal, hotel, lab], {sessions: [asleep, session('hotel', '2026-12-03')]})).toBe('hotel');
  });

  it('passes over a project that was archived or left since', () => {
    const sessions = [session('gone', '2026-12-05'), session('old', '2026-12-04'), session('lab', '2026-12-02')];
    expect(pick([personal, hotel, lab, {...hotel, id: 'old', status: 'archived'}], {sessions})).toBe('lab');
  });

  it.each([
    ["a colleague's", {user_id: 'bob'}],
    ['one without a user', {user_id: null}],
    ['one being deleted', {retirement_permanent: true}],
    ["an officer's standing one", {metadata: {config_override: {officer: {enabled: true}}}}],
  ])('ignores a Session that is not the user’s own work: %s', (_what, over) => {
    const sessions = [session('lab', '2026-12-05', over), session('hotel', '2026-12-01')];
    expect(pick([personal, hotel, lab], {sessions})).toBe('hotel');
  });

  it('takes the only project besides the personal one when there is no Session yet', () => {
    expect(pick([personal, hotel])).toBe('hotel');
    // A Session without a project says nothing about one.
    expect(pick([personal, hotel], {sessions: [session(null, '2026-12-05')]})).toBe('hotel');
    // A colleague's personal project is nobody's "only project".
    expect(pick([personal, theirs])).toBe('mine');
    expect(pick([personal, theirs, hotel])).toBe('hotel');
  });

  it('takes the personal project otherwise', () => {
    expect(pick([personal])).toBe('mine');
    expect(pick([personal, hotel, lab])).toBe('mine');
    expect(pick([hotel, lab])).toBeUndefined();
    expect(pick([])).toBeUndefined();
  });
});
