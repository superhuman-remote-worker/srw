import {signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {Router} from '@angular/router';
import {TranslocoService} from '@jsverse/transloco';
import {Subject, of, throwError} from 'rxjs';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import type {Project, Thread} from '../../core/models/api.model';
import type {JobListPage, JobSummary} from '../../core/models/audit.model';
import type {SessionSearchAnswer, SessionSearchHit} from '../../core/models/session-search.model';
import {ApiService} from '../../core/services/api.service';
import {SessionListService} from '../../core/services/session-list.service';
import {SessionSearchService} from '../../core/services/session-search.service';
import {UserService} from '../../core/services/user.service';
import {ViewModeService} from '../../core/services/view-mode.service';
import {SEARCH_DELAY_MS, SearchResults} from './search-results';

const ME = 'me';

function hit(id: string, over: Partial<SessionSearchHit> = {}): SessionSearchHit {
  return {
    id, user_id: ME, title: `Session ${id}`, project_id: null, status: 'active', shown_at: '2026-12-01T10:00:00Z',
    match: {message_id: `m-${id}`, turn_number: 3, role: 'human', passage: 'the invoice export'}, ...over,
  };
}
function answer(sessions: SessionSearchHit[], over: Partial<SessionSearchAnswer> = {}): SessionSearchAnswer {
  return {words: ['invoice'], sessions, has_more: false, ...over};
}
const job = (id: string, over: Partial<JobSummary> = {}) =>
  ({id, title: `Job ${id}`, description: 'do it', status: 'completed', user_id: ME, created_at: '2026-12-01T10:00:00Z', ...over}) as JobSummary;
const jobPage = (...jobs: JobSummary[]) => ({jobs, total: null, has_more: false}) as unknown as JobListPage;

/** Every request with its own Subject, so a test decides when and how it is answered. */
interface Asked<T> { query: string; scope?: string; limit: number; answer: Subject<T>; }

describe('SearchResults', () => {
  let sessions: Asked<SessionSearchAnswer>[];
  let jobs: Asked<JobListPage>[];
  let projects: Project[];
  let recent: Thread[];
  const mode = signal<'me' | 'all'>('me');
  const router = {url: '/'};

  beforeEach(() => {
    vi.useFakeTimers();
    sessions = [];
    jobs = [];
    projects = [];
    recent = [];
    mode.set('me');
    router.url = '/';
  });
  afterEach(() => vi.useRealTimers());

  function create(getProjects = vi.fn(() => of(projects))) {
    TestBed.configureTestingModule({
      providers: [
        SearchResults,
        {provide: SessionSearchService, useValue: {
          sessions: (query: string, scope: string, limit: number) => {
            const asked = {query, scope, limit, answer: new Subject<SessionSearchAnswer>()};
            sessions.push(asked);
            return asked.answer;
          },
          jobs: (query: string, limit: number) => {
            const asked = {query, limit, answer: new Subject<JobListPage>()};
            jobs.push(asked);
            return asked.answer;
          },
        }},
        {provide: ApiService, useValue: {getProjects}},
        {provide: SessionListService, useValue: {grouped: () => [{label: 'today', threads: recent}]}},
        {provide: ViewModeService, useValue: {effectiveMode: mode}},
        {provide: UserService, useValue: {
          currentUser: signal({id: ME, default_project_id: 'personal'}),
          currentUserId: () => ME,
          users: signal([{id: 'bob', display_name: 'Bob', avatar_color: 'teal'}]),
        }},
        {provide: Router, useValue: router},
        {provide: TranslocoService, useValue: {translate: (key: string) => key}},
      ],
    });
    const results = TestBed.inject(SearchResults);
    results.start();
    return results;
  }

  /** Types and lets the keys rest. */
  function search(results: SearchResults, text = 'invoice') {
    results.type(text);
    vi.advanceTimersByTime(SEARCH_DELAY_MS);
  }
  const last = <T>(list: T[]) => list.at(-1)!;
  const own = () => last(sessions.filter((s) => s.scope === 'mine'));
  const others = () => last(sessions.filter((s) => s.scope === 'others'));
  const keys = (results: SearchResults, id: string) =>
    results.groups().find((g) => g.id === id)?.rows.map((r) => r.key);
  const plain = (parts: {text: string}[] | null) => parts?.map((p) => p.text).join('');

  describe('nothing typed', () => {
    it('offers a new chat and the 8 most recent sessions, the first one selected', () => {
      recent = Array.from({length: 12}, (_, i) =>
        ({id: `t${i}`, title: `T${i}`, created_at: '2026-12-01T10:00:00Z', last_message_at: '2026-12-02T10:00:00Z'}) as Thread);
      const results = create();
      expect(results.keys()).toEqual(['new-chat', ...Array.from({length: 8}, (_, i) => `recent:t${i}`)]);
      expect(results.activeRow()?.href).toBe('/');
      expect(results.groups()[1].rows[0]).toMatchObject({href: '/sessions/t0', date: '2026-12-02T10:00:00Z', target: null});
      expect(sessions).toEqual([]);
    });

    it('starts the new chat in the project whose page is open, as the rail does', () => {
      router.url = '/projects/p%201/jobs?tab=x';
      const results = create();
      expect(results.activeRow()?.href).toBe('/?project=p%201');
      router.url = '/jobs';
      results.start();
      expect(results.activeRow()?.href).toBe('/');
    });

    it('is nothing to search for: spaces and quotation marks alone', () => {
      const results = create();
      search(results, '  „“ " ');
      expect(sessions).toEqual([]);
      expect(results.keys()).toEqual(['new-chat']);
      expect(results.nothingFound()).toBe(false);
    });

    it('comes back when the field is emptied, and a late answer changes nothing', () => {
      const results = create();
      search(results);
      const request = own();
      results.type('');
      request.answer.next(answer([hit('a')]));
      expect(results.keys()).toEqual(['new-chat']);
      expect(results.activeKey()).toBe('new-chat');
    });
  });

  describe('asking', () => {
    it('waits until the keys have rested and asks once', () => {
      const results = create();
      results.type('in');
      vi.advanceTimersByTime(SEARCH_DELAY_MS - 1);
      results.type('invoice ');
      vi.advanceTimersByTime(SEARCH_DELAY_MS - 1);
      expect(sessions).toEqual([]);
      expect(results.busy()).toBe(true);
      vi.advanceTimersByTime(1);
      expect(sessions.map((s) => [s.query, s.scope, s.limit])).toEqual([['invoice', 'mine', 10]]);
      expect(jobs.map((j) => [j.query, j.limit])).toEqual([['invoice', 5]]);
    });

    it('asks at once when told to, and not again', () => {
      const results = create();
      results.type('invoice');
      results.askNow();
      expect(sessions).toHaveLength(1);
      results.askNow();
      vi.advanceTimersByTime(1000);
      expect(sessions).toHaveLength(1);
    });

    it('does not ask again for a space at the end', () => {
      const results = create();
      search(results);
      search(results, 'invoice  ');
      expect(sessions).toHaveLength(1);
    });

    it('searches other people\'s sessions only for an admin on "All data"', () => {
      const results = create();
      search(results);
      expect(sessions.map((s) => s.scope)).toEqual(['mine']);

      mode.set('all');
      search(results, 'export');
      expect(sessions.slice(1).map((s) => [s.scope, s.limit])).toEqual([['mine', 10], ['others', 5]]);
    });

    it('never lets an older answer replace a newer one', () => {
      const results = create();
      search(results, 'inv');
      const older = own();
      search(results, 'invoice');
      own().answer.next(answer([hit('new')]));
      older.answer.next(answer([hit('old')]));
      expect(keys(results, 'own')).toEqual(['own:new']);
    });

    it('stops everything when the dialog closes', () => {
      const results = create();
      search(results);
      results.stop();
      expect(own().answer.observed).toBe(false);
      expect(last(jobs).answer.observed).toBe(false);
    });
  });

  describe('what is shown', () => {
    it('keeps the old rows until the new ones are in, group by group', () => {
      const results = create();
      search(results, 'inv');
      own().answer.next(answer([hit('a')]));
      last(jobs).answer.next(jobPage(job('j')));
      search(results, 'invoice');
      expect(keys(results, 'own')).toEqual(['own:a']);
      last(jobs).answer.next(jobPage());
      expect(keys(results, 'own')).toEqual(['own:a']);
      expect(keys(results, 'jobs')).toBeUndefined();
      own().answer.next(answer([hit('b')]));
      expect(keys(results, 'own')).toEqual(['own:b']);
    });

    it('says that nothing was found only after every answer', () => {
      const results = create();
      search(results);
      own().answer.next(answer([]));
      expect(results.nothingFound()).toBe(false);
      last(jobs).answer.next(jobPage());
      expect(results.nothingFound()).toBe(true);
      results.type('invoices');
      expect(results.nothingFound()).toBe(false);
    });

    it('links a session to the message, and hands the words over beside the link', () => {
      projects = [{id: 'p', name: 'Books', status: 'active'} as Project];
      const results = create();
      search(results);
      own().answer.next(answer([hit('a', {project_id: 'p', title: 'Invoice run'}), hit('b', {match: null, title: ' '})]));
      const [a, b] = results.groups()[0].rows;
      expect(a.href).toBe('/sessions/a?message=m-a&turn=3');
      expect(a.target).toEqual({threadId: 'a', messageId: 'm-a', turnNumber: 3, words: ['invoice']});
      expect(a.title).toEqual([{text: 'Invoice', hit: true}, {text: ' run', hit: false}]);
      expect(plain(a.passage)).toBe('the invoice export');
      expect(a.detail).toBe('Books');
      expect(b).toMatchObject({href: '/sessions/b', target: null, passage: null});
      expect(plain(b.title)).toBe('sessions.untitledSession');
    });

    it('leaves the turn out of the link when the message has none', () => {
      const results = create();
      search(results);
      own().answer.next(answer([hit('a', {match: {message_id: 'm', turn_number: null, role: 'ai', passage: 'x'}})]));
      expect(results.groups()[0].rows[0].href).toBe('/sessions/a?message=m');
    });

    it('names the owner of what is not the viewer\'s own', () => {
      mode.set('all');
      const results = create();
      search(results);
      own().answer.next(answer([hit('a')]));
      others().answer.next(answer([hit('b', {user_id: 'bob'}), hit('c', {user_id: 'gone'}), hit('d', {user_id: null})]));
      const group = results.groups().find((g) => g.id === 'others')!;
      expect(results.groups()[0].rows[0].person).toBeNull();
      expect(group.rows.map((r) => r.person)).toEqual([
        {name: 'Bob', color: 'teal'}, {name: 'sessions.ownerUnknown', color: null}, null,
      ]);
    });

    it('shows why a job was found when its name does not say it', () => {
      const results = create();
      search(results);
      own().answer.next(answer([]));
      last(jobs).answer.next(jobPage(
        job('a', {title: 'Invoice tool'}),
        job('b', {title: 'A tool', description: 'Write the\nINVOICE export', user_id: 'bob'}),
      ));
      const [a, b] = results.groups()[0].rows;
      expect(a).toMatchObject({href: '/jobs/a', passage: null, person: null});
      expect(plain(b.passage)).toBe('Write the INVOICE export');
      expect(b.person?.name).toBe('Bob');
    });

    it('finds projects by their shown name, active ones first, at most five', () => {
      projects = [
        {id: 'old', name: 'Invoice archive', status: 'archived'} as Project,
        {id: 'x', name: 'Other', status: 'active'} as Project,
        ...Array.from({length: 5}, (_, i) => ({id: `p${i}`, name: `Invoice ${i}`, status: 'active'}) as Project),
      ];
      const results = create();
      search(results);
      expect(keys(results, 'projects')).toBeUndefined();
      own().answer.next(answer([]));
      expect(keys(results, 'projects')).toEqual(['project:p0', 'project:p1', 'project:p2', 'project:p3', 'project:p4']);

      search(results, 'archive');
      own().answer.next(answer([], {words: ['archive']}));
      expect(results.groups()[0].rows[0].detail).toBe('projects.status.archived');
    });

    it('works without the projects', () => {
      const results = create(vi.fn(() => throwError(() => new Error('down'))));
      search(results);
      own().answer.next(answer([hit('a', {project_id: 'p'})]));
      expect(results.groups()[0].rows[0].detail).toBeNull();
    });
  });

  describe('a failure', () => {
    it('keeps the group\'s rows and leaves the other groups alone', () => {
      const results = create();
      search(results, 'inv');
      own().answer.next(answer([hit('a')]));
      last(jobs).answer.next(jobPage());
      search(results, 'invoice');
      own().answer.error({status: 503, error: {detail: {code: 'session_search_too_slow'}}});
      last(jobs).answer.next(jobPage(job('j')));
      const [first, second] = results.groups();
      expect(first).toMatchObject({id: 'own', failed: 'slow', action: {kind: 'retry'}});
      expect(first.rows.map((r) => r.key)).toEqual(['own:a']);
      expect(second).toMatchObject({id: 'jobs', failed: null});
      expect(results.nothingFound()).toBe(false);
    });

    it('selects a result of this text and not a row that is left over', () => {
      const results = create();
      search(results, 'inv');
      own().answer.next(answer([hit('a')]));
      search(results, 'invoice');
      own().answer.error({status: 500});
      expect(results.activeKey()).toBeNull();
      last(jobs).answer.next(jobPage(job('j')));
      expect(results.activeKey()).toBe('job:j');
    });

    it('still finds projects when the sessions cannot be searched', () => {
      projects = [{id: 'p', name: 'Invoice tools', status: 'active'} as Project];
      const results = create();
      search(results, 'tools INVOICE');
      own().answer.error({status: 500});
      expect(keys(results, 'projects')).toEqual(['project:p']);
    });

    it('tries again with the same limit', () => {
      const results = create();
      search(results);
      own().answer.error({status: 500});
      last(jobs).answer.next(jobPage());
      expect(results.activeKey()).toBe('retry:own');
      results.act('retry:own');
      results.act('retry:own');
      expect(sessions.map((s) => s.limit)).toEqual([10, 10]);
      own().answer.next(answer([hit('a')]));
      expect(results.groups()[0]).toMatchObject({failed: null, action: null});
      expect(results.activeKey()).toBe('own:a');
    });
  });

  describe('Show more', () => {
    const many = (n: number, from = 0) => Array.from({length: n}, (_, i) => hit(`s${from + i}`));

    it('asks for 50, then 100, and then says that a word would help', () => {
      const results = create();
      search(results);
      own().answer.next(answer(many(10), {has_more: true}));
      expect(results.groups()[0].action).toMatchObject({key: 'more:own', kind: 'more'});
      results.act('more:own');
      expect(own().limit).toBe(50);
      own().answer.next(answer(many(50), {has_more: true}));
      results.act('more:own');
      expect(own().limit).toBe(100);
      own().answer.next(answer(many(100), {has_more: true}));
      expect(results.groups()[0]).toMatchObject({action: null, tooMany: true});
    });

    it('goes on with the first new result when it was the selected row', () => {
      const results = create();
      search(results);
      own().answer.next(answer(many(10), {has_more: true}));
      results.move(-1);
      expect(results.activeKey()).toBe('more:own');
      results.act('more:own');
      own().answer.next(answer(many(50), {has_more: true}));
      expect(results.activeKey()).toBe('own:s10');
    });

    it('waits its turn when the text has changed since', () => {
      const results = create();
      search(results, 'inv');
      own().answer.next(answer([hit('old')], {has_more: true}));
      const before = sessions.length;
      results.type('invoice');
      results.act('more:own');
      expect(sessions).toHaveLength(before);
      vi.advanceTimersByTime(SEARCH_DELAY_MS);
      own().answer.next(answer([hit('new')]));
      expect(keys(results, 'own')).toEqual(['own:new']);
      expect(results.activeKey()).toBe('own:new');
    });

    it('that fails becomes Try again, with the rows and the limit it had', () => {
      const results = create();
      search(results);
      own().answer.next(answer(many(10), {has_more: true}));
      results.select('more:own');
      results.act('more:own');
      own().answer.error({status: 500});
      expect(results.groups()[0].rows).toHaveLength(10);
      expect(results.activeKey()).toBe('retry:own');
      results.act('retry:own');
      expect(own().limit).toBe(50);
    });

    it('starts small again with the next text', () => {
      const results = create();
      search(results);
      own().answer.next(answer(many(10), {has_more: true}));
      results.act('more:own');
      search(results, 'export');
      expect(own().limit).toBe(10);
    });
  });

  describe('the selection', () => {
    it('starts at the top once the first group has answered', () => {
      const results = create();
      search(results);
      expect(results.activeKey()).toBeNull();
      last(jobs).answer.next(jobPage(job('j')));
      expect(results.activeKey()).toBeNull();
      own().answer.next(answer([hit('a')]));
      expect(results.activeKey()).toBe('own:a');
    });

    it('stays with its result when a group above it arrives', () => {
      mode.set('all');
      const results = create();
      search(results);
      own().answer.next(answer([]));
      last(jobs).answer.next(jobPage(job('j')));
      expect(results.activeKey()).toBe('job:j');
      others().answer.next(answer([hit('b', {user_id: 'bob'})]));
      expect(results.keys()).toEqual(['others:b', 'job:j']);
      expect(results.activeKey()).toBe('job:j');
    });

    it('is empty while the rows still belong to the previous text', () => {
      const results = create();
      search(results, 'inv');
      own().answer.next(answer([hit('a')]));
      results.type('invoice');
      expect(results.keys()).toEqual(['own:a']);
      expect(results.activeKey()).toBeNull();
    });

    it('goes round at both ends and passes over nothing', () => {
      const results = create();
      search(results);
      own().answer.next(answer([hit('a'), hit('b')], {has_more: true}));
      last(jobs).answer.next(jobPage(job('j')));
      const seen = [results.activeKey()];
      for (let i = 0; i < 4; i++) {
        results.move(1);
        seen.push(results.activeKey());
      }
      expect(seen).toEqual(['own:a', 'own:b', 'more:own', 'job:j', 'own:a']);
      results.move(-1);
      expect(results.activeKey()).toBe('job:j');
    });
  });
});
