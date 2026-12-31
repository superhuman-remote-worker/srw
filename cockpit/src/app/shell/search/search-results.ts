import {Injectable, OnDestroy, computed, inject, signal} from '@angular/core';
import {Router} from '@angular/router';
import {TranslocoService} from '@jsverse/transloco';
import {type Observable, Subscription, map} from 'rxjs';
import type {Project, Thread} from '../../core/models/api.model';
import type {JobSummary} from '../../core/models/audit.model';
import type {SessionSearchHit} from '../../core/models/session-search.model';
import {injectProjectName} from '../../core/pipes/project-name.pipe';
import {ApiService} from '../../core/services/api.service';
import {MESSAGE_PARAM, TURN_PARAM, type SearchTarget} from '../../core/services/search-target.service';
import {SessionListService} from '../../core/services/session-list.service';
import {SessionSearchService} from '../../core/services/session-search.service';
import {ViewModeService} from '../../core/services/view-mode.service';
import {jobHeading} from '../../core/util/job-name';
import {type TextPart, hasEveryWord, markedText, passageAround} from '../../core/util/marked-text';
import {projectOfPage} from '../../core/util/new-work-project';
import {type PersonLabel, injectOtherPerson} from '../../core/util/person-label';
import {sessionDate} from '../../core/util/session-recency';

/** As on the Jobs page: a request goes out this long after the last key. */
export const SEARCH_DELAY_MS = 250;

const RECENT = 8;
const MOST_PROJECTS = 5;
const FIRST: Readonly<Record<AskedGroup, number>> = {own: 10, others: 5, jobs: 5};
/** "Show more" asks for this many, then for the most the server gives. */
const MORE = 50;
export const MOST_SESSIONS = 100;

/** The groups that the server answers, each with a request of its own. */
type AskedGroup = 'own' | 'others' | 'jobs';
const ASKED: readonly AskedGroup[] = ['own', 'others', 'jobs'];

export type GroupId = 'start' | 'recent' | AskedGroup | 'projects';

/** One result: a link. */
export interface ResultRow {
  /** Stays with the result while the lists around it change. */
  key: string;
  icon: string;
  href: string;
  title: TextPart[];
  passage: TextPart[] | null;
  /** The project's name; for a project, that it is archived. */
  detail: string | null;
  person: PersonLabel | null;
  date: string | null;
  /** The message the session opens at. */
  target: SearchTarget | null;
}

export interface ResultGroup {
  id: GroupId;
  rows: ResultRow[];
  /** The request failed. Older rows stay. */
  failed: 'slow' | 'error' | null;
  /** The group's last row: "Show more" or "Try again". */
  action: {key: string; kind: 'more' | 'retry'; busy: boolean} | null;
  /** More match than the server gives. */
  tooMany: boolean;
}

/** What a group's requests left behind. */
interface Answer {
  /** The text these results answer; an older one until the new answer is in. */
  text: string;
  sessions: readonly SessionSearchHit[];
  jobs: readonly JobSummary[];
  words: readonly string[];
  hasMore: boolean;
  limit: number;
  failed: 'slow' | 'error' | null;
  busy: boolean;
}

const NO_ANSWER: Answer = {
  text: '', sessions: [], jobs: [], words: [], hasMore: false, limit: 0, failed: null, busy: false,
};
const NO_ANSWERS: Readonly<Record<AskedGroup, Answer>> = {own: NO_ANSWER, others: NO_ANSWER, jobs: NO_ANSWER};

/**
 * What the search dialog shows, and which row is selected.
 *
 * Each group answers the text by itself: a slow or failed one leaves the
 * others alone, and the results of the previous text stay until its own answer
 * is in. The selection holds a result and not a position, so an answer that
 * arrives between looking and pressing Enter never changes what Enter opens.
 */
@Injectable()
export class SearchResults implements OnDestroy {
  private readonly search = inject(SessionSearchService);
  private readonly api = inject(ApiService);
  private readonly sessionList = inject(SessionListService);
  private readonly viewMode = inject(ViewModeService);
  private readonly transloco = inject(TranslocoService);
  private readonly router = inject(Router);
  private readonly projectName = injectProjectName();
  private readonly otherPerson = injectOtherPerson();

  private readonly typed = signal('');
  /** The text the requests went out with. */
  private readonly asked = signal('');
  private readonly answers = signal(NO_ANSWERS);
  private readonly projects = signal<readonly Project[]>([]);
  private readonly chosen = signal<string | null>(null);
  /** As the rail's New chat: from a project's page, in that project. */
  private readonly newChat = signal('/');

  private readonly requests = new Map<AskedGroup, Subscription>();
  private projectRequest: Subscription | null = null;
  private delay: ReturnType<typeof setTimeout> | null = null;

  /** The text as it stands in the field. */
  readonly text = this.typed.asReadonly();
  /** The same without the spaces around it; '' when it holds no word. */
  readonly query = computed(() => searchable(this.typed()));

  /** Everyone else's sessions: only for an admin who views all data. */
  private readonly groupsAsked = computed(() =>
    ASKED.filter((id) => id !== 'others' || this.viewMode.effectiveMode() === 'all'));

  /** An answer to the text in the field is still to come. */
  readonly busy = computed(() => {
    const query = this.query();
    if (!query) return false;
    const answers = this.answers();
    return this.asked() !== query || this.groupsAsked().some((id) => answers[id].busy);
  });

  readonly groups = computed<ResultGroup[]>(() => {
    if (!this.query()) return this.startGroups();
    const groups = this.groupsAsked().map((id) => this.answeredGroup(id));
    groups.push(plainGroup('projects', this.matchingProjects()));
    return groups.filter((group) => group.rows.length > 0 || group.action !== null);
  });

  /** Everything Up and Down reach, in the order it is shown. */
  readonly keys = computed(() => this.groups().flatMap((group) => [
    ...group.rows.map((row) => row.key),
    ...(group.action ? [group.action.key] : []),
  ]));

  readonly count = computed(() => this.groups().reduce((sum, group) => sum + group.rows.length, 0));

  /** Only after every group has answered the text in the field. */
  readonly nothingFound = computed(() =>
    this.query() !== '' && !this.busy() && this.groups().length === 0);

  /** The selected row; null while nothing shown answers the text yet. */
  readonly activeKey = computed(() => {
    const chosen = this.chosen();
    return chosen !== null && this.keys().includes(chosen) ? chosen : null;
  });

  readonly activeRow = computed(() => {
    const key = this.activeKey();
    return key === null
      ? null
      : this.groups().flatMap((group) => group.rows).find((row) => row.key === key) ?? null;
  });

  /** The dialog opens: an empty field, the recent sessions, one read of the projects. */
  start(): void {
    this.stop();
    this.reset();
    const project = projectOfPage(this.router.url);
    this.newChat.set(project ? `/?project=${encodeURIComponent(project)}` : '/');
    // Without them the projects and their names are missing, and the search still works.
    this.projectRequest = this.api.getProjects(undefined, ['active', 'archived']).subscribe({
      next: (projects) => this.projects.set(Array.isArray(projects) ? projects : []),
      error: () => this.projects.set([]),
    });
  }

  /** The dialog closes: nothing keeps running. */
  stop(): void {
    this.cancel();
    this.projectRequest?.unsubscribe();
    this.projectRequest = null;
  }

  ngOnDestroy(): void {
    this.stop();
  }

  /** The field changed. */
  type(value: string): void {
    const before = this.query();
    this.typed.set(value);
    if (this.query() === before) return;
    this.cancel();
    if (!this.query()) {
      this.reset(value);
      return;
    }
    this.chosen.set(null);
    this.delay = setTimeout(() => this.ask(), SEARCH_DELAY_MS);
  }

  /** Enter before the keys have rested: don't wait any longer. */
  askNow(): void {
    if (this.delay !== null) this.ask();
  }

  /** Up and Down; past the last row comes the first. */
  move(step: 1 | -1): void {
    const keys = this.keys();
    if (keys.length === 0) return;
    const active = this.activeKey();
    const next = active === null
      ? (step > 0 ? 0 : keys.length - 1)
      : (keys.indexOf(active) + step + keys.length) % keys.length;
    this.chosen.set(keys[next]);
  }

  select(key: string): void {
    this.chosen.set(key);
  }

  /** "Show more" or "Try again". */
  act(key: string): void {
    const id = ASKED.find((group) => key === moreKey(group) || key === retryKey(group));
    // Text typed since: its own requests are about to go out.
    if (!id || this.answers()[id].busy || this.asked() !== this.query()) return;
    const {limit} = this.answers()[id];
    this.fetch(id, key === retryKey(id) ? limit : limit < MORE ? MORE : MOST_SESSIONS);
  }

  private reset(text = ''): void {
    this.typed.set(text);
    this.asked.set('');
    this.answers.set(NO_ANSWERS);
    this.chosen.set(this.keys()[0] ?? null);
  }

  private ask(): void {
    this.clearDelay();
    this.asked.set(this.query());
    for (const id of this.groupsAsked()) this.fetch(id, FIRST[id]);
  }

  private fetch(id: AskedGroup, limit: number): void {
    const text = this.asked();
    // A failure is about the request with this limit, and "Try again" repeats it.
    this.patch(id, {busy: true, limit});
    this.requests.set(id, this.request(id, text, limit).subscribe({
      next: (answer) => {
        const before = this.answers()[id];
        this.patch(id, {...answer, text, failed: null, busy: false});
        this.selectAfter(id, before.text === text ? before.sessions.length : 0);
      },
      error: (error: unknown) => {
        this.patch(id, {failed: isTooSlow(error) ? 'slow' : 'error', busy: false});
        if (this.chosen() === moreKey(id)) this.chosen.set(retryKey(id));
        this.selectFirst();
      },
    }));
  }

  private request(id: AskedGroup, text: string, limit: number): Observable<Partial<Answer>> {
    if (id === 'jobs') {
      return this.search.jobs(text, limit).pipe(map((page) => ({jobs: page.jobs})));
    }
    return this.search.sessions(text, id === 'own' ? 'mine' : 'others', limit).pipe(
      map((answer) => ({sessions: answer.sessions, words: answer.words, hasMore: answer.has_more})),
    );
  }

  /** "Show more" was selected and its row is gone or moved down: go on with the first new result. */
  private selectAfter(id: AskedGroup, shownBefore: number): void {
    const chosen = this.chosen();
    if (id !== 'jobs' && shownBefore > 0 && (chosen === moreKey(id) || chosen === retryKey(id))) {
      const next = this.answers()[id].sessions[shownBefore];
      if (next) this.chosen.set(sessionKey(id, next.id));
    }
    this.selectFirst();
  }

  /**
   * Selects the first result that answers the text, once and only if nothing
   * is selected. It waits for the top group, or the selection would start
   * below results that are about to appear.
   */
  private selectFirst(): void {
    if (this.activeKey() !== null || this.asked() !== this.query() || this.answers().own.busy) return;
    const fresh = this.groups().find((group) => group.rows.length > 0 && this.isFresh(group.id));
    const failed = this.busy() ? undefined : this.groups().find((group) => group.action?.kind === 'retry');
    this.chosen.set(fresh?.rows[0].key ?? failed?.action?.key ?? null);
  }

  private isFresh(id: GroupId): boolean {
    if (id === 'own' || id === 'others' || id === 'jobs') return this.answers()[id].text === this.asked();
    return true;
  }

  private patch(id: AskedGroup, change: Partial<Answer>): void {
    this.answers.update((all) => ({...all, [id]: {...all[id], ...change}}));
  }

  private cancel(): void {
    this.clearDelay();
    for (const [id, request] of this.requests) {
      request.unsubscribe();
      this.patch(id, {busy: false});
    }
    this.requests.clear();
  }

  private clearDelay(): void {
    if (this.delay !== null) clearTimeout(this.delay);
    this.delay = null;
  }

  // What the rows show. Computed from the answers and not stored with them, so
  // project and people's names that arrive later still appear.

  private readonly projectNames = computed(() => new Map(
    this.projects().map((project) => [project.id, this.projectName(project.name, project.id)]),
  ));

  /** The words of the text as the server read it, or as well as this can tell before it answered. */
  private readonly words = computed(() => {
    const {own, others} = this.answers();
    const answered = [own, others].find((answer) => answer.text === this.asked());
    return answered?.words ?? this.asked().toLowerCase().split(/\s+/).filter(Boolean);
  });

  private startGroups(): ResultGroup[] {
    const recent = this.sessionList.grouped().flatMap((group) => group.threads).slice(0, RECENT);
    return [
      plainGroup('start', [{
        key: 'new-chat',
        icon: 'edit_square',
        href: this.newChat(),
        title: [{text: this.transloco.translate('nav.newChat'), hit: false}],
        passage: null, detail: null, person: null, date: null, target: null,
      }]),
      plainGroup('recent', recent.map((thread) => this.recentRow(thread))),
    ].filter((group) => group.rows.length > 0);
  }

  private answeredGroup(id: AskedGroup): ResultGroup {
    const answer = this.answers()[id];
    const more = answer.hasMore && answer.sessions.length < MOST_SESSIONS;
    const kind = answer.failed ? 'retry' : more ? 'more' : null;
    return {
      id,
      rows: id === 'jobs'
        ? answer.jobs.map((job) => this.jobRow(job, answer.text === this.asked() ? this.words() : []))
        : answer.sessions.map((hit) => this.sessionRow(id, hit, answer.words)),
      failed: answer.failed,
      action: kind && {key: kind === 'more' ? moreKey(id) : retryKey(id), kind, busy: answer.busy},
      tooMany: !answer.failed && answer.hasMore && !more,
    };
  }

  private recentRow(thread: Thread): ResultRow {
    return {
      key: sessionKey('recent', thread.id),
      icon: 'chat_bubble_outline',
      href: `/sessions/${thread.id}`,
      title: [{text: this.sessionTitle(thread.title), hit: false}],
      passage: null,
      detail: this.nameOfProject(thread.project_id),
      person: null,
      date: sessionDate(thread),
      target: null,
    };
  }

  private sessionRow(id: 'own' | 'others', hit: SessionSearchHit, words: readonly string[]): ResultRow {
    const target = hit.match && {
      threadId: hit.id,
      messageId: hit.match.message_id,
      turnNumber: hit.match.turn_number,
      words,
    };
    const address = new URLSearchParams();
    if (target) address.set(MESSAGE_PARAM, target.messageId);
    if (target && target.turnNumber !== null) address.set(TURN_PARAM, String(target.turnNumber));
    return {
      key: sessionKey(id, hit.id),
      icon: 'chat_bubble_outline',
      href: `/sessions/${hit.id}${target ? `?${address}` : ''}`,
      title: markedText(this.sessionTitle(hit.title), words),
      passage: hit.match && markedText(hit.match.passage, words),
      detail: this.nameOfProject(hit.project_id),
      person: this.otherPerson(hit.user_id),
      date: hit.shown_at,
      target,
    };
  }

  private jobRow(job: JobSummary, words: readonly string[]): ResultRow {
    const name = jobHeading(job);
    // The task text, when the name alone does not show why the job was found.
    const passage = hasEveryWord(name, words) ? null : passageAround(job.description ?? '', words);
    return {
      key: `job:${job.id}`,
      icon: 'work',
      href: `/jobs/${job.id}`,
      title: markedText(name, words),
      passage: passage === null ? null : markedText(passage, words),
      detail: this.nameOfProject(job.project_id) ?? this.projectName(job.project_name, job.project_id) ?? null,
      person: this.otherPerson(job.user_id),
      date: job.created_at,
      target: null,
    };
  }

  /** The projects whose name holds every word: they are all here, so no request. */
  private matchingProjects(): ResultRow[] {
    const {own} = this.answers();
    // Until the text is answered, the matches of the previous one stay, as in the other groups.
    const words = own.failed || own.text === this.asked() ? this.words() : own.words;
    if (words.length === 0) return [];
    const names = this.projectNames();
    const matching = this.projects().filter((project) => hasEveryWord(names.get(project.id) ?? '', words));
    return [
      ...matching.filter((project) => project.status !== 'archived'),
      ...matching.filter((project) => project.status === 'archived'),
    ].slice(0, MOST_PROJECTS).map((project) => ({
      key: `project:${project.id}`,
      icon: 'folder',
      href: `/projects/${project.id}`,
      title: markedText(names.get(project.id) ?? '', words),
      passage: null,
      detail: project.status === 'archived' ? this.transloco.translate('projects.status.archived') : null,
      person: null, date: null, target: null,
    }));
  }

  private sessionTitle(title: string | null | undefined): string {
    return title?.trim() || this.transloco.translate('sessions.untitledSession');
  }

  private nameOfProject(id: string | null | undefined): string | null {
    return (id && this.projectNames().get(id)) || null;
  }
}

function plainGroup(id: GroupId, rows: ResultRow[]): ResultGroup {
  return {id, rows, failed: null, action: null, tooMany: false};
}

const sessionKey = (group: 'recent' | 'own' | 'others', id: string) => `${group}:${id}`;
const moreKey = (id: AskedGroup) => `more:${id}`;
const retryKey = (id: AskedGroup) => `retry:${id}`;

/** Spaces and quotation marks alone are nothing to search for. */
function searchable(text: string): string {
  const trimmed = text.trim();
  return /[^\s"“”„]/.test(trimmed) ? trimmed : '';
}

function isTooSlow(error: unknown): boolean {
  return (error as {error?: {detail?: {code?: string}}} | null)?.error?.detail?.code === 'session_search_too_slow';
}
