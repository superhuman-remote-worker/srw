import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {formatDate} from '@angular/common';
import {TestBed} from '@angular/core/testing';
import {provideRouter} from '@angular/router';
import {TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {afterEach, beforeAll, describe, expect, it} from 'vitest';
import {
  costDisplay,
  formatCount,
  formatDurationSeconds,
  formatUsd,
  failureReason,
  heldForReviewReason,
  pausedReason,
  jobExpertLabel,
  jobModelLabel,
  jobModelNotices,
  jobModelSource,
  jobNetworkFactKeys,
  jobPhasesFactKey,
  liveSubjobCount,
  JobDetailPanelComponent,
  type JobDetailState,
  shortJobId,
  subagentElapsedSeconds,
  subagentStatusTone,
  subjobBlockedKey,
  subjobElapsedSeconds,
  waitingReason,
  workspaceBackendLabel,
} from './job-detail-panel.component';
import type {Job, JobCanceller, JobProgress, JobSubagent, JobSubjob, JobTask, JobUsage, WorkspaceLifecycleView} from '../../core/models/api.model';
import type {JobSummary} from '../../core/models/audit.model';
import en from '../../../assets/i18n/en.json';
import de from '../../../assets/i18n/de-DE.json';
import {JobLiveSessionPanelComponent} from './job-live-session-panel.component';
import {MemoryNameComponent} from '../memories/memory-name.component';
import {LiveSession} from '../../core/models/live-session.model';
import {liveSessionFixture} from '../../core/models/fixtures/live-session.fixture';

/**
 * The panel's job is to be honest about what it does not know, so that is what
 * is pinned here. `GET /api/jobs/{id}/usage` distinguishes four states and a
 * nullable price precisely because "unknown" and "zero" are different claims —
 * on the dev cluster a job with 1.05M tokens legitimately has no cost at all,
 * because the model it ran on has no rate card. Rendering that as $0.00 is the
 * failure this component exists to avoid.
 *
 * Pure helpers, tested directly: vitest runs Angular JIT, where signal inputs
 * cannot be property-bound (NG0303/NG0950) and `componentRef.setInput()` does
 * not work around it, so a rendered test would assert the harness.
 */

function usage(over: Partial<JobUsage> = {}): JobUsage {
  return {
    job_id: 'j',
    scope: 'job',
    job_count: 1,
    state: 'measured',
    window: {from: '2026-08-01T00:00:00Z', to: '2026-08-23T00:00:00Z'},
    freshness: {as_of: '2026-08-23T00:00:00Z', live: false, lag_seconds: 180},
    rows: [],
    llm: {
      prompt_tokens: 0,
      cached_prompt_tokens: 0,
      completion_tokens: 0,
      total_tokens: 0,
      cache_hit_ratio: 0,
    },
    by_category: [],
    cost: {usd: 0.94, complete: true, priced_events: 10, events: 10},
    ...over,
  };
}

describe('sessions above the subagent roster', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  function render(sessions: LiveSession[] | null, origin = 'user') {
    TestBed.configureTestingModule({
      imports: [JobDetailPanelComponent, TranslocoTestingModule.forRoot({
        langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
      })], providers: [provideRouter([])],
    });
    // Exercise the real parent placement/visibility; child behavior is covered
    // in job-live-session-panel.component.spec.ts. AOT checks its signal input binding.
    TestBed.overrideComponent(JobDetailPanelComponent, {
      remove: {imports: [JobLiveSessionPanelComponent]}, add: {schemas: [CUSTOM_ELEMENTS_SCHEMA]},
    });
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setActiveLang('en');
    const fixture = TestBed.createComponent(JobDetailPanelComponent);
    Object.defineProperty(fixture.componentInstance, 'job', {value: signal({
      id: 'job-1', status: 'processing', origin, created_at: '2026-10-12T08:00:00Z',
    } as JobSummary)});
    Object.defineProperty(fixture.componentInstance, 'data', {value: signal({
      loading: false, error: false, detail: null, usage: null, progress: null,
      usageSubtree: null, loadingSubtree: false, subtreeAttempted: false, subjobs: [], sessions,
      subagents: [{thread_id: 'thread-1', handle: 'phone', status: 'running',
        subagent_type: 'phone', started_at: '2026-10-12T08:00:00Z'} as JobSubagent],
    } satisfies JobDetailState)});
    fixture.detectChanges();
    return fixture.nativeElement as HTMLElement;
  }

  it.each([[], null])('hides the call panel when the call list is %s, even for telephony jobs', sessions => {
    expect(render(sessions as LiveSession[] | null, 'telephony').querySelector('app-job-live-session-panel')).toBeNull();
  });

  it('shows sessions on any origin job immediately above the subagents table', () => {
    const root = render([liveSessionFixture()]);
    const panel = root.querySelector('app-job-live-session-panel');
    const roster = root.querySelector('.detail-subagents');
    expect(panel).not.toBeNull();
    expect(panel?.nextElementSibling).toBe(roster);
  });
});

describe('whose memory the job has', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  function fact(detail: Partial<Job> | null) {
    TestBed.configureTestingModule({
      imports: [JobDetailPanelComponent, TranslocoTestingModule.forRoot({
        langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true,
      })], providers: [provideRouter([])],
    });
    // The name and its link are memory-name.component.spec.ts's.
    TestBed.overrideComponent(JobDetailPanelComponent, {
      remove: {imports: [MemoryNameComponent]}, add: {schemas: [CUSTOM_ELEMENTS_SCHEMA]},
    });
    const fixture = TestBed.createComponent(JobDetailPanelComponent);
    Object.defineProperty(fixture.componentInstance, 'job', {value: signal({
      id: 'job-1', status: 'processing', created_at: '2026-10-12T08:00:00Z',
    } as JobSummary)});
    Object.defineProperty(fixture.componentInstance, 'data', {value: signal({
      loading: false, error: false, detail, usage: null, progress: null, usageSubtree: null, loadingSubtree: false,
      subtreeAttempted: false, subjobs: [], sessions: null, subagents: [],
    } as unknown as JobDetailState)});
    fixture.detectChanges();
    return (fixture.nativeElement as HTMLElement).querySelector('[data-testid="job-memory-fact"]');
  }

  it('is a fact beside the expert, linked into the project of the job', () => {
    const memory = {id: 'a', name: 'Anna', deleted: false};
    const shown = fact({memory, project_id: 'p1'} as Partial<Job>);
    expect(shown?.textContent).toContain('Memory');
    expect(shown?.querySelector('app-memory-name')).toMatchObject({memory, projectId: 'p1'});
  });

  it.each([null, {memory: null}, {}])('is not mentioned for nobody in particular', (detail) => {
    expect(fact(detail as Partial<Job> | null)).toBeNull();
  });
});

describe('the task list of the agent', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  function render(tasks: JobTask[] | undefined, lang: 'en' | 'de' = 'en') {
    TestBed.configureTestingModule({
      imports: [JobDetailPanelComponent, TranslocoTestingModule.forRoot({
        langs: {en, de}, translocoConfig: {availableLangs: ['en', 'de'], defaultLang: lang},
      })], providers: [provideRouter([])],
    });
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(lang === 'en' ? en : de, lang);
    transloco.setActiveLang(lang);
    const fixture = TestBed.createComponent(JobDetailPanelComponent);
    Object.defineProperty(fixture.componentInstance, 'job', {value: signal({
      id: 'job-1', status: 'processing', created_at: '2026-12-23T08:00:00Z',
    } as JobSummary)});
    Object.defineProperty(fixture.componentInstance, 'data', {value: signal({
      loading: false, error: false, detail: null, usage: null,
      progress: {job_id: 'job-1', status: 'processing', tasks} as JobProgress,
      usageSubtree: null, loadingSubtree: false, subtreeAttempted: false, subjobs: [],
      subagents: [], sessions: [],
    } satisfies JobDetailState)});
    fixture.detectChanges();
    return (fixture.nativeElement as HTMLElement).querySelector('[data-testid="job-tasks"]');
  }

  const task = (over: Partial<JobTask>): JobTask => ({
    id: 'task_1', description: 'Read the reports', status: 'pending', priority: 'medium',
    notes: '', created_at: null, completed_at: null, ...over,
  });

  it.each([[undefined], [[]]])('is left out when the job keeps none (%s)', (tasks) => {
    expect(render(tasks as JobTask[] | undefined)).toBeNull();
  });

  it('shows every step in the order the agent wrote them, with what is done', () => {
    const list = render([
      task({status: 'completed', notes: 'three of them'}),
      task({id: 'task_2', description: 'Write the summary'}),
    ]);
    expect(list?.textContent).toContain('Task list (1 of 2 completed)');
    const steps = [...list!.querySelectorAll('li')];
    expect(steps.map((li) => li.querySelector('.task-desc')?.textContent)).toEqual([
      'Read the reports', 'Write the summary',
    ]);
    expect(steps.map((li) => li.classList.contains('task-completed'))).toEqual([true, false]);
    expect(steps[0].querySelector('.task-notes')?.textContent).toBe('three of them');
    expect(steps[1].querySelector('.task-notes')).toBeNull();
  });

  it('is worded in German', () => {
    expect(render([task({})], 'de')?.textContent).toContain('Aufgabenliste (0 von 1 erledigt)');
  });
});

describe('workspace recovery detail', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  it('renders only the safe recovery message, deadline, and cleanup state', () => {
    TestBed.configureTestingModule({
      imports: [
        JobDetailPanelComponent,
        TranslocoTestingModule.forRoot({
          langs: {en},
          translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
        }),
      ],
      providers: [provideRouter([])],
    });
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setActiveLang('en');
    const fixture = TestBed.createComponent(JobDetailPanelComponent);
    Object.defineProperty(fixture.componentInstance, 'job', {
      value: signal({
        id: 'job-1',
        description: 'Recover the workspace',
        status: 'paused',
        created_at: '2026-09-16T08:00:00Z',
        workspace_recovery: {
          operation_id: '22222222-bbbb-4222-8222-222222222222',
          state: 'paused_attention',
          reason_code: 'prior_runtime_unfenced',
          message: 'Previous workspace execution could not be proven stopped.',
          started_at: '2026-09-16T08:00:00Z',
          deadline_at: '2026-09-16T08:15:00Z',
          next_check_at: null,
          retryable: true,
          cleanup_pending: true,
          private_endpoint: '10.0.0.9',
          raw_diagnostic: 'controller credential material',
        },
      } as unknown as JobSummary),
    });
    Object.defineProperty(fixture.componentInstance, 'data', {value: signal(null)});

    fixture.detectChanges();

    const text = (fixture.nativeElement as HTMLElement).textContent ?? '';
    expect(text).toContain('Previous workspace execution could not be proven stopped.');
    expect(text).toContain('Recovery deadline');
    expect(text).toContain('Workspace cleanup remains pending');
    expect(text).not.toContain('10.0.0.9');
    expect(text).not.toContain('controller credential material');
  });
});

describe('workspace lifecycle detail', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  // The panel reads the list row, which carries a container job's state too.
  function renderLifecycle(lifecycle: WorkspaceLifecycleView): string {
    TestBed.configureTestingModule({
      imports: [JobDetailPanelComponent, TranslocoTestingModule.forRoot({
        langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
      })],
      providers: [provideRouter([])],
    });
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setActiveLang('en');
    const fixture = TestBed.createComponent(JobDetailPanelComponent);
    Object.defineProperty(fixture.componentInstance, 'job', {value: signal({
      id: 'job-asleep', description: 'Container job', status: 'paused',
      created_at: '2026-12-01T09:00:00Z',
      workspace_contract: {assigned_backend: 'sandbox', state: 'waiting'},
      workspace_lifecycle: lifecycle,
    } as JobSummary)});
    Object.defineProperty(fixture.componentInstance, 'data', {value: signal(null)});
    fixture.detectChanges();
    const section = (fixture.nativeElement as HTMLElement).querySelector('section[role="status"]');
    return (section?.textContent ?? '').replace(/\s+/g, ' ').trim();
  }

  it('shows "Workspace asleep" with the time since', () => {
    const text = renderLifecycle({state: 'suspended', since: '2026-12-01T10:00:00Z'});
    expect(text).toContain('Workspace asleep');
    expect(text).toContain('since');
    // In the user's locale, by the date pipe (the test bed's locale is en-US;
    // its narrow no-break space is folded like the rendered text's).
    const time = formatDate('2026-12-01T10:00:00Z', 'short', 'en-US').replace(/\s+/g, ' ');
    expect(text).toContain(`since ${time}`);
  });

  it('shows the held reason', () => {
    const text = renderLifecycle({state: 'wake_held', reason_code: 'restore_failed'});
    expect(text).toContain('Workspace start needs attention');
    expect(text).toContain('The saved workspace could not be restored. Continue, or send a message, to try again.');
  });

  it('shows the other two held reasons and the generic text for an unknown one', () => {
    expect(renderLifecycle({state: 'wake_held', reason_code: 'snapshot_store_unavailable'}))
      .toContain('The snapshot store cannot be reached.');
    TestBed.resetTestingModule();
    expect(renderLifecycle({state: 'wake_held', reason_code: 'workspace_start_failed'}))
      .toContain('The workspace could not be started. Continue, or send a message, to try again.');
    TestBed.resetTestingModule();
    expect(renderLifecycle({state: 'wake_held', reason_code: 'not_a_known_code'}))
      .toContain('The workspace is waiting for a safe retry.');
  });

  it('says that the files of a finished job are not saved, the next try and until when they are kept', () => {
    const at = (time: string) => formatDate(time, 'short', 'en-US').replace(/\s+/g, ' ');
    const text = renderLifecycle({
      state: 'unsaved', reason_code: 'snapshot_failed', since: '2026-12-01T10:00:00Z',
      next_retry_at: '2026-12-02T10:05:00Z', kept_until: '2026-12-08T10:00:00Z',
    });
    expect(text).toContain('Files not saved');
    expect(text).toContain('SRW keeps the workspace and tries again by itself.');
    expect(text).toContain(`Next retry: ${at('2026-12-02T10:05:00Z')}`);
    expect(text).toContain(`kept until ${at('2026-12-08T10:00:00Z')} and is deleted then`);
    TestBed.resetTestingModule();
    const forGood = renderLifecycle({state: 'unsaved', reason_code: 'workspace_unreachable', kept_until: null});
    expect(forGood).toContain('The workspace does not answer');
    expect(forGood).toContain('kept until you delete the job');
    expect(forGood).not.toContain('Next retry');
  });

  it('does not say that files are kept while their volume is being deleted', () => {
    const text = renderLifecycle({state: 'unsaved', reason_code: 'volume_being_deleted', kept_until: null});
    expect(text).toContain('Files not saved');
    expect(text).toContain('is being deleted before its files were saved');
    expect(text).not.toContain('is kept');
  });

  it('shows nothing extra without a since time', () => {
    const text = renderLifecycle({state: 'waking'});
    expect(text).toContain('Starting workspace…');
    expect(text).not.toContain('since');
  });

  it('shows nothing extra and does not throw for a since time that is null or not a date', () => {
    expect(renderLifecycle({state: 'suspended', since: null})).not.toContain('since');
    TestBed.resetTestingModule();
    const text = renderLifecycle({state: 'suspended', since: 'not a date'});
    expect(text).toContain('Workspace asleep');
    expect(text).not.toContain('since');
  });
});

describe('workspace rebuilt from Git', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  // The panel reads the list row, which says where the workspace came from.
  function renderRestored(job: Partial<JobSummary>, detail: Partial<Job> | null = null): HTMLElement {
    TestBed.configureTestingModule({
      imports: [JobDetailPanelComponent, TranslocoTestingModule.forRoot({
        langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
      })],
      providers: [provideRouter([])],
    });
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setActiveLang('en');
    const fixture = TestBed.createComponent(JobDetailPanelComponent);
    Object.defineProperty(fixture.componentInstance, 'job', {value: signal({
      id: 'job-rebuilt', description: 'Container job', status: 'paused',
      created_at: '2026-12-01T09:00:00Z',
      workspace_contract: {assigned_backend: 'sandbox', state: 'waiting'},
      ...job,
    } as JobSummary)});
    Object.defineProperty(fixture.componentInstance, 'data', {
      value: signal(detail && {loading: false, detail: {id: 'job-rebuilt', ...job, ...detail}}),
    });
    fixture.detectChanges();
    return fixture.nativeElement as HTMLElement;
  }

  const textOf = (element: Element | undefined): string =>
    (element?.textContent ?? '').replace(/\s+/g, ' ').trim();

  it('shows the Git rebuild line', () => {
    const text = textOf(renderRestored({
      workspace_restored_from: 'git',
      workspace_restored_at: '2026-12-07T10:00:00Z',
    }));
    expect(text).toContain('Workspace rebuilt from Git on');
    expect(text).toContain('Files that were never pushed were not carried over.');
    const time = formatDate('2026-12-07T10:00:00Z', 'short', 'en-US').replace(/\s+/g, ' ');
    expect(text).toContain(`Workspace rebuilt from Git on ${time}.`);
  });

  it('says until when the files of a finished job are kept', () => {
    const fact = (root: HTMLElement) => root.querySelector('[data-testid="job-files-kept-fact"]') ?? undefined;
    const spans = fact(renderRestored({snapshot_kept_until: '2027-03-23T10:00:00Z'}))!.querySelectorAll('span');
    expect(Array.from(spans).map(textOf)).toEqual(['Files kept until', 'Mar 23, 2027']);
    TestBed.resetTestingModule();
    expect(fact(renderRestored({snapshot_kept_until: null}))).toBeUndefined();
  });

  it.each([true, false, undefined])('says whether the old files were saved: %s', saved => {
    const text = textOf(renderRestored({
      workspace_restored_from: 'git',
      workspace_restored_at: '2026-12-07T10:00:00Z',
    }, {workspace_saved_copy: saved}));
    expect(text).toContain('Workspace rebuilt from Git on');
    expect(text.includes('A saved copy of the old files is in the snapshot store. It was not put back.'))
      .toBe(saved === true);
  });

  it('shows nothing for a snapshot restore', () => {
    const text = textOf(renderRestored({
      workspace_restored_from: 'snapshot',
      workspace_restored_at: '2026-12-07T10:00:00Z',
    }));
    expect(text).not.toContain('Workspace rebuilt from Git on');
    expect(text).not.toContain('Files that were never pushed were not carried over.');
  });

  it.each([['en', en], ['de-DE', de]])('says the same of the IDE that opened from Git (%s)', (_lang, {jobs}) => {
    expect(jobs.lifecycle.rebuiltFromGit).toMatch(/pushed|gepusht/);
    expect(jobs.ide.fromGit).toMatch(/pushed|gepusht/);
    expect(jobs.ide.fromGit).not.toMatch(/commit/);
    // The next sentence may be that a copy was saved.
    expect(jobs.lifecycle.rebuiltFromGit).not.toMatch(/not kept/);
  });

  it('shows the line beside the lifecycle block, not inside it', () => {
    const root = renderRestored({
      workspace_restored_from: 'git',
      workspace_restored_at: '2026-12-07T10:00:00Z',
      workspace_lifecycle: {state: 'ready'},
    });
    expect(textOf(root)).toContain('Workspace rebuilt from Git on');
    const sections = Array.from(root.querySelectorAll('section')).map(textOf);
    const lifecycle = sections.find(section => section.includes('Workspace ready'));
    expect(lifecycle).toBeDefined();
    expect(lifecycle).not.toContain('Workspace rebuilt from Git on');
  });
});

describe('typed workspace creation detail', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  function renderPanel(job: Partial<JobSummary>) {
    TestBed.configureTestingModule({
      imports: [JobDetailPanelComponent, TranslocoTestingModule.forRoot({
        langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
      })],
      providers: [provideRouter([])],
    });
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setActiveLang('en');
    const fixture = TestBed.createComponent(JobDetailPanelComponent);
    Object.defineProperty(fixture.componentInstance, 'job', {value: signal({
      id: 'job-startup', description: 'Start workspace', status: 'created',
      created_at: '2026-09-28T08:00:00Z', ...job,
    } as JobSummary)});
    const data = signal<JobDetailState | null>(null);
    Object.defineProperty(fixture.componentInstance, 'data', {value: data});
    fixture.detectChanges();
    return {fixture, data};
  }

  it('names the exit code of an exited Job container', () => {
    const {fixture} = renderPanel({workspace_creation: {stage: 'readiness', state: 'attention',
      reason_code: 'container_exited', readiness_deadline_at: null, exit_code: 3}});
    expect((fixture.nativeElement as HTMLElement).textContent)
      .toContain('Workspace needs attention: its container exited with code 3 before it was ready.');
  });

  it('says the workspace could not reach its network check probe', () => {
    const {fixture} = renderPanel({workspace_creation: {stage: 'readiness', state: 'attention',
      reason_code: 'network_gate_unreachable', readiness_deadline_at: null, exit_code: null}});
    expect((fixture.nativeElement as HTMLElement).textContent)
      .toContain('The workspace was not started: its network check could not reach the start-up probe on its node.');
  });

  function loadedDetail(workspace_creation?: Job['workspace_creation']): JobDetailState {
    return {
      loading: false, error: false,
      detail: {id: 'job-startup', status: 'created', workspace_creation} as Job,
      usage: null, progress: null, usageSubtree: null, loadingSubtree: false,
      subtreeAttempted: false, subjobs: null, subagents: null,
    };
  }

  const observing = {stage: 'scheduling', state: 'observing',
    reason_code: 'observation_pending', readiness_deadline_at: null, exit_code: null} as const;
  const attention = {stage: 'readiness', state: 'attention',
    reason_code: 'invalid_image', readiness_deadline_at: null, exit_code: null} as const;

  it('replaces the list observation with newer attention from the loaded detail', () => {
    const {fixture, data} = renderPanel({workspace_creation: observing});
    expect((fixture.nativeElement as HTMLElement).textContent).toContain('Checking workspace scheduling');

    data.set(loadedDetail(attention));
    fixture.detectChanges();
    const text = (fixture.nativeElement as HTMLElement).textContent ?? '';
    expect(text).toContain('Workspace needs attention: its image is invalid.');
    expect(text).not.toContain('Checking workspace scheduling');
  });

  it('shows typed creation supplied only by the loaded detail', () => {
    const {fixture, data} = renderPanel({});
    data.set(loadedDetail(attention));
    fixture.detectChanges();
    expect((fixture.nativeElement as HTMLElement).textContent)
      .toContain('Workspace needs attention: its image is invalid.');
  });

  it.each(['null', 'omitted'] as const)(
    'clears stale list creation when the fresh detail projection is %s',
    (kind) => {
      const {fixture, data} = renderPanel({workspace_creation: observing});
      expect((fixture.nativeElement as HTMLElement).textContent).toContain('Checking workspace scheduling');
      const state = loadedDetail(kind === 'null' ? null : undefined);
      if (kind === 'omitted') delete state.detail!.workspace_creation;
      data.set(state);
      fixture.detectChanges();
      expect((fixture.nativeElement as HTMLElement).textContent)
        .not.toContain('Checking workspace scheduling');
    },
  );

  it.each([true, false])(
    'retains the list observation when the detail GET fails and panel error is %s',
    (error) => {
      const {fixture, data} = renderPanel({workspace_creation: observing});
      data.set({...loadedDetail(), detail: null, error, usage: error ? null : usage()});
      fixture.detectChanges();
      expect((fixture.nativeElement as HTMLElement).textContent)
        .toContain('Checking workspace scheduling');
    },
  );

  it('shows scheduler uncertainty without exposing raw diagnostics or hiding legacy VM state', () => {
    TestBed.configureTestingModule({
      imports: [JobDetailPanelComponent, TranslocoTestingModule.forRoot({
        langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
      })],
      providers: [provideRouter([])],
    });
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setActiveLang('en');
    const fixture = TestBed.createComponent(JobDetailPanelComponent);
    Object.defineProperty(fixture.componentInstance, 'job', {value: signal({
      id: 'job-startup', description: 'Start workspace', status: 'created',
      created_at: '2026-09-28T08:00:00Z',
      workspace_creation: {stage: 'scheduling', state: 'waiting_capacity',
        reason_code: 'scheduler_unschedulable', readiness_deadline_at: null, exit_code: null,
        private_diagnostic: '0/3 nodes had taint secret'},
      vm_creation: {state: 'observing', message: 'VM observation', resumable: true},
    } as unknown as JobSummary)});
    Object.defineProperty(fixture.componentInstance, 'data', {value: signal(null)});

    fixture.detectChanges();
    const text = (fixture.nativeElement as HTMLElement).textContent ?? '';
    expect(text).toContain('Waiting for scheduling');
    expect(text).not.toContain('insufficient capacity');
    expect(text).not.toContain('0/3 nodes');
    expect(text).toContain('VM observation');
  });
});

describe('held-for-review reason', () => {
  const reason = 'Delivery unproven: the final commit did not land, so deliverable path(s) output/report.md are not in the pushed revision.';

  it('names why a job is waiting on review instead of sealed', () => {
    expect(heldForReviewReason({status: 'pending_review', error_message: reason})).toBe(reason);
  });

  it('stays silent for ordinary review items and other statuses', () => {
    expect(heldForReviewReason({status: 'pending_review', error_message: null})).toBeNull();
    expect(heldForReviewReason({status: 'pending_review', error_message: '  '})).toBeNull();
    // A failed job's reason already renders on the row itself.
    expect(heldForReviewReason({status: 'failed', error_message: reason})).toBeNull();
    expect(heldForReviewReason(null)).toBeNull();
  });

  it('defers to the VM-creation block, which already shows error_message', () => {
    expect(
      heldForReviewReason({
        status: 'pending_review',
        error_message: reason,
        vm_creation: {state: 'attention', message: 'x'} as unknown as JobSummary['vm_creation'],
      }),
    ).toBeNull();
  });

  describe('rendered', () => {
    beforeAll(async () => {
      await ɵresolveComponentResources(() => Promise.resolve(''));
    });
    afterEach(() => TestBed.resetTestingModule());

    it('shows the hold on the panel', () => {
      TestBed.configureTestingModule({
        imports: [
          JobDetailPanelComponent,
          TranslocoTestingModule.forRoot({
            langs: {en},
            translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
          }),
        ],
        providers: [provideRouter([])],
      });
      const transloco = TestBed.inject(TranslocoService);
      transloco.setTranslation(en, 'en');
      transloco.setActiveLang('en');
      const fixture = TestBed.createComponent(JobDetailPanelComponent);
      Object.defineProperty(fixture.componentInstance, 'job', {
        value: signal({
          id: 'job-2',
          description: 'Probe the stack',
          status: 'pending_review',
          created_at: '2026-09-16T08:00:00Z',
          error_message: reason,
        } as unknown as JobSummary),
      });
      Object.defineProperty(fixture.componentInstance, 'data', {value: signal(null)});

      fixture.detectChanges();

      const text = (fixture.nativeElement as HTMLElement).textContent ?? '';
      expect(text).toContain('Held for review');
      expect(text).toContain('output/report.md are not in the pushed revision');
    });
  });
});

describe('paused reason', () => {
  const reason =
    'workspace ran out of memory (limit 4 GiB) and was stopped; interrupted command outcome is ' +
    "unknown; explicit Resume required. Resume raises the job's memory limit to 8 GiB. Files " +
    'under /home/agent-host are kept; running processes and other paths such as /tmp are gone.';

  it('names why a paused job waits, as a failed job names why it failed', () => {
    expect(pausedReason({status: 'paused', error_message: reason})).toBe(reason);
  });

  it('stays silent without a reason and for other statuses', () => {
    expect(pausedReason({status: 'paused', error_message: null})).toBeNull();
    expect(pausedReason({status: 'paused', error_message: '  '})).toBeNull();
    expect(pausedReason({status: 'failed', error_message: reason})).toBeNull();
    expect(pausedReason({status: 'processing', error_message: reason})).toBeNull();
    expect(pausedReason(null)).toBeNull();
  });

  it('defers to the VM-creation and workspace recovery blocks', () => {
    expect(
      pausedReason({
        status: 'paused',
        error_message: reason,
        vm_creation: {state: 'attention', message: 'x'} as unknown as JobSummary['vm_creation'],
      }),
    ).toBeNull();
    expect(
      pausedReason({
        status: 'paused',
        error_message: reason,
        workspace_recovery: {state: 'paused_attention'} as unknown as JobSummary['workspace_recovery'],
      }),
    ).toBeNull();
  });

  describe('rendered', () => {
    beforeAll(async () => {
      await ɵresolveComponentResources(() => Promise.resolve(''));
    });
    afterEach(() => TestBed.resetTestingModule());

    const panelText = (job: Partial<JobSummary>, data: unknown) => {
      TestBed.configureTestingModule({
        imports: [
          JobDetailPanelComponent,
          TranslocoTestingModule.forRoot({
            langs: {en},
            translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
          }),
        ],
        providers: [provideRouter([])],
      });
      const transloco = TestBed.inject(TranslocoService);
      transloco.setTranslation(en, 'en');
      transloco.setActiveLang('en');
      const fixture = TestBed.createComponent(JobDetailPanelComponent);
      Object.defineProperty(fixture.componentInstance, 'job', {
        value: signal({
          id: 'job-oom',
          description: 'Transcribe the talk',
          status: 'paused',
          created_at: '2026-11-20T08:00:00Z',
          ...job,
        } as unknown as JobSummary),
      });
      Object.defineProperty(fixture.componentInstance, 'data', {value: signal(data)});

      fixture.detectChanges();

      return (fixture.nativeElement as HTMLElement).textContent ?? '';
    };

    it('shows the cause and what Resume does on the panel', () => {
      const text = panelText({error_message: reason}, null);
      expect(text).toContain('Why it is paused');
      expect(text).toContain('workspace ran out of memory (limit 4 GiB)');
      expect(text).toContain("Resume raises the job's memory limit to 8 GiB.");
    });

    it.each([
      ['its project was archived', {freeze_type: 'project_archived'}, en.jobs.detail.projectArchived],
      ['its last report is parked', {held_by: 'completion_report_parked'}, en.jobs.detail.reportParked],
      ['its parent is stopped', {held_by: null, held_by_job_id: 'parent-1'}, en.jobs.detail.parentStopped],
    ] as [string, Partial<JobSummary>, string][])('says why a job is paused: %s', (_what, held, why) => {
      const text = panelText({error_message: reason, ...held}, null);
      expect(text).toContain('Why it is paused');
      expect(text).toContain(why);
      expect(text).not.toContain(reason);
      expect(text.includes(en.jobs.action.openParent)).toBe('held_by_job_id' in held);
      TestBed.resetTestingModule();
      expect(panelText({...held, status: 'processing'}, null)).not.toContain('Why it is paused');
    });

    it('reads an archived project from the full job where the row has no field for it', () => {
      const detail = {freeze_data: JSON.stringify({freeze_type: 'project_archived'})};
      expect(panelText({}, {loading: true, detail})).toContain(en.jobs.detail.projectArchived);
    });
  });
});

describe('waiting reason', () => {
  const reason = 'The VM controller cannot be reached. The job keeps waiting and tries again.';
  const vm = {assigned_backend: 'vm', state: 'waiting'} as JobSummary['workspace_contract'];
  const container = {assigned_backend: 'sandbox', state: 'waiting'} as JobSummary['workspace_contract'];

  it('names what a job that has not started waits for', () => {
    expect(waitingReason({status: 'created', error_message: ` ${reason}\n`, workspace_contract: vm})).toBe(reason);
  });

  it('stays silent without a reason, without a VM, and for other statuses', () => {
    expect(waitingReason({status: 'created', error_message: null, workspace_contract: vm})).toBeNull();
    expect(waitingReason({status: 'created', error_message: '  ', workspace_contract: vm})).toBeNull();
    expect(waitingReason({status: 'created', error_message: reason, workspace_contract: container})).toBeNull();
    expect(waitingReason({status: 'created', error_message: reason})).toBeNull();
    for (const status of ['paused', 'failed', 'processing'] as const) {
      expect(waitingReason({status, error_message: reason, workspace_contract: vm})).toBeNull();
    }
    expect(waitingReason(null)).toBeNull();
  });

  it('defers to the VM-creation and workspace recovery blocks', () => {
    const waiting = {status: 'created', error_message: reason, workspace_contract: vm} as JobSummary;
    expect(waitingReason({...waiting, vm_creation: {state: 'reconciling'} as JobSummary['vm_creation']})).toBeNull();
    expect(
      waitingReason({...waiting, workspace_recovery: {state: 'recovering'} as JobSummary['workspace_recovery']}),
    ).toBeNull();
  });

  describe('rendered', () => {
    beforeAll(async () => {
      await ɵresolveComponentResources(() => Promise.resolve(''));
    });
    afterEach(() => TestBed.resetTestingModule());

    function text(lang: 'en' | 'de-DE', extra: Partial<JobSummary>): string {
      TestBed.configureTestingModule({
        imports: [
          JobDetailPanelComponent,
          TranslocoTestingModule.forRoot({
            langs: {en, 'de-DE': de},
            translocoConfig: {availableLangs: ['en', 'de-DE'], defaultLang: lang},
          }),
        ],
        providers: [provideRouter([])],
      });
      const transloco = TestBed.inject(TranslocoService);
      transloco.setTranslation(lang === 'en' ? en : de, lang);
      transloco.setActiveLang(lang);
      const fixture = TestBed.createComponent(JobDetailPanelComponent);
      Object.defineProperty(fixture.componentInstance, 'job', {
        value: signal({
          id: 'job-waiting', description: 'Build it', status: 'created',
          created_at: '2026-12-23T08:00:00Z', ...extra,
        } as JobSummary),
      });
      Object.defineProperty(fixture.componentInstance, 'data', {value: signal(null)});
      fixture.detectChanges();
      return (fixture.nativeElement as HTMLElement).textContent ?? '';
    }

    it.each([['en', 'Why it is waiting'], ['de-DE', 'Warum er wartet']] as const)(
      'shows the reason on the panel (%s)',
      (lang, label) => {
        const panel = text(lang, {error_message: reason, workspace_contract: vm});
        expect(panel).toContain(label);
        expect(panel).toContain(reason);
      },
    );

    it('shows nothing on an ordinary job that has not started', () => {
      expect(text('en', {workspace_contract: container})).not.toContain('Why it is waiting');
    });
  });
});

describe('costDisplay', () => {
  it('shows a complete price plainly', () => {
    expect(costDisplay(usage())).toEqual({amount: 0.94, isFloor: false, reasonKey: null});
  });

  it('marks a partially priced job as a floor', () => {
    // Real shape from job 5c0ed235: 599 of 827 events priced, because part of
    // the run used a model with no rate card. $0.94 is a lower bound.
    const display = costDisplay(
      usage({cost: {usd: 0.94, complete: false, priced_events: 599, events: 827}}),
    );
    expect(display.amount).toBe(0.94);
    expect(display.isFloor).toBe(true);
  });

  it('refuses to show a number when nothing was priced', () => {
    // Job 77bbb5bd: 1,053,666 tokens, 0 of 136 events priced.
    const display = costDisplay(
      usage({cost: {usd: null, complete: false, priced_events: 0, events: 136}}),
    );
    expect(display.amount).toBeNull();
    expect(display.reasonKey).toBe('jobs.detail.costUnpriced');
  });

  it.each([
    ['no_usage', 'jobs.detail.costNoUsage'],
    ['predates_ledger', 'jobs.detail.costPredatesLedger'],
    ['unavailable', 'jobs.detail.costMeteringOff'],
  ] as const)('explains the %s state instead of showing zero', (state, key) => {
    const display = costDisplay(usage({state}));
    expect(display.amount).toBeNull();
    expect(display.reasonKey).toBe(key);
  });

  it('does not let a stale cost leak through a non-measured state', () => {
    // The endpoint zeroes these itself, but the guard must not depend on that:
    // a state that says "no figures" outranks any number in the payload.
    const display = costDisplay(
      usage({state: 'predates_ledger', cost: {usd: 9.99, complete: true, priced_events: 1, events: 1}}),
    );
    expect(display.amount).toBeNull();
  });

  it('treats a failed load as unknown, not free', () => {
    expect(costDisplay(null)).toEqual({
      amount: null,
      isFloor: false,
      reasonKey: 'jobs.detail.costUnknown',
    });
  });
});

describe('formatUsd', () => {
  it('keeps sub-cent amounts visible instead of rounding them to $0.00', () => {
    // Most jobs on the cluster cost fractions of a cent; toFixed(2) would render
    // every one of them as free, which is the same lie by a different route.
    expect(formatUsd(0.0004)).not.toBe('$0.00');
    expect(formatUsd(0.0004)).toBe('$0.00040');
  });

  it('formats ordinary amounts to two decimals', () => {
    expect(formatUsd(0.94011774)).toBe('$0.94');
    expect(formatUsd(12)).toBe('$12.00');
  });

  it('renders a genuine zero as zero', () => {
    // A measured zero is a real answer and must be distinguishable from unknown,
    // which never reaches this function at all.
    expect(formatUsd(0)).toBe('$0.00');
  });
});

/** Mount the panel on a list row and, optionally, the loaded lazy state. */
function mountPanel(
  job: Partial<JobSummary>,
  data: Partial<JobDetailState> | null = null,
): HTMLElement {
  TestBed.configureTestingModule({
    imports: [
      JobDetailPanelComponent,
      TranslocoTestingModule.forRoot({
        langs: {en},
        translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
      }),
    ],
    providers: [provideRouter([])],
  });
  const transloco = TestBed.inject(TranslocoService);
  transloco.setTranslation(en, 'en');
  transloco.setActiveLang('en');
  const fixture = TestBed.createComponent(JobDetailPanelComponent);
  Object.defineProperty(fixture.componentInstance, 'job', {
    value: signal({
      id: 'job-9',
      description: 'A small task',
      status: 'completed',
      origin: 'user',
      created_at: '2026-11-27T08:00:00Z',
      ...job,
    } as unknown as JobSummary),
  });
  Object.defineProperty(fixture.componentInstance, 'data', {
    value: signal(
      data === null
        ? null
        : ({
            loading: false,
            error: false,
            detail: null,
            usage: null,
            progress: null,
            usageSubtree: null,
            loadingSubtree: false,
            subtreeAttempted: false,
            subjobs: [],
            subagents: [],
            ...data,
          } as JobDetailState),
    ),
  });
  fixture.detectChanges();
  return fixture.nativeElement as HTMLElement;
}

function factText(root: HTMLElement, testId: string): string | undefined {
  return root
    .querySelector(`[data-testid="${testId}"] .fact-value`)
    ?.textContent?.replace(/\s+/g, ' ')
    .trim();
}

/** The quieter line under the model: where it came from. */
function modelNote(root: HTMLElement): string | undefined {
  return root.querySelector('[data-testid="job-model-source"]')?.textContent?.trim();
}

describe('jobModelLabel', () => {
  it('names the model the server read from the frozen configuration', () => {
    // The job ran on the account default: nothing is in its own override.
    expect(
      jobModelLabel({
        model: 'DeepSeek-V4.1-Flash',
        config_override: {phases: false},
      } as unknown as Job),
    ).toBe('DeepSeek-V4.1-Flash');
    // The frozen model wins over what the override asked for.
    expect(
      jobModelLabel({model: 'frozen', config_override: {llm: {model: 'asked'}}} as unknown as Job),
    ).toBe('frozen');
  });

  it('reads the override when the read carries no model', () => {
    expect(jobModelLabel({config_override: {llm: {model: 'MiniMax-M3'}}} as unknown as Job)).toBe(
      'MiniMax-M3',
    );
    expect(
      jobModelLabel({model: null, config_override: {llm: {model: 'MiniMax-M3'}}} as unknown as Job),
    ).toBe('MiniMax-M3');
  });

  it('survives config_override arriving as a JSON string', () => {
    // JSONB comes back from asyncpg as text and is passed through, so indexing
    // straight in type-checks and then silently yields undefined at runtime.
    expect(
      jobModelLabel({config_override: '{"llm":{"model":"gemma-4-moe"}}'} as unknown as Job),
    ).toBe('gemma-4-moe');
  });

  it('returns null rather than inventing a model when nothing names one', () => {
    expect(jobModelLabel({config_override: {autonomy: 'full'}} as unknown as Job)).toBeNull();
    expect(jobModelLabel({model: '  ', config_override: null} as unknown as Job)).toBeNull();
    expect(jobModelLabel(null)).toBeNull();
    expect(jobModelLabel({config_override: 'not json'} as unknown as Job)).toBeNull();
  });
});

describe('jobModelSource', () => {
  it('says where a model came from when it was not set on the job', () => {
    for (const source of ['expert', 'account_default', 'system_default'] as const) {
      expect(jobModelSource({model: 'm', model_source: source} as unknown as Job)).toBe(source);
    }
  });

  it('says nothing for a model set on the job, an unknown source or no model', () => {
    expect(jobModelSource({model: 'm', model_source: 'job'} as unknown as Job)).toBeNull();
    // A job admitted before the source was recorded.
    expect(jobModelSource({model: 'm', model_source: null} as unknown as Job)).toBeNull();
    expect(jobModelSource({model: 'm'} as unknown as Job)).toBeNull();
    expect(jobModelSource({model: 'm', model_source: 'made-up'} as unknown as Job)).toBeNull();
    expect(jobModelSource({model: null, model_source: 'expert'} as unknown as Job)).toBeNull();
    expect(jobModelSource(null)).toBeNull();
  });

  describe('rendered', () => {
    beforeAll(async () => {
      await ɵresolveComponentResources(() => Promise.resolve(''));
    });
    afterEach(() => TestBed.resetTestingModule());

    it('names the model and the account default it came from, with the reason on hover', () => {
      const root = mountPanel(
        {config_name: 'worker_base'},
        {detail: {model: 'DeepSeek-V4.1-Flash', model_source: 'account_default'} as unknown as Job},
      );
      expect(factText(root, 'job-model-fact')).toBe('DeepSeek-V4.1-Flash');
      expect(modelNote(root)).toBe('account default');
      expect(root.querySelector('[data-testid="job-model-source"]')?.getAttribute('title')).toBe(
        en.jobs.detail.modelSourceHint.account_default,
      );
      expect(root.textContent).not.toContain('Expert default');
    });

    it('words every other source', () => {
      const cases = [
        ['system_default', 'system default'],
        ['expert', 'from the Expert'],
      ] as const;
      for (const [source, words] of cases) {
        const root = mountPanel({}, {detail: {model: 'm', model_source: source} as unknown as Job});
        expect(factText(root, 'job-model-fact')).toBe('m');
        expect(modelNote(root)).toBe(words);
        TestBed.resetTestingModule();
      }
    });

    it('shows a model set on the job without a note', () => {
      const root = mountPanel({}, {detail: {model: 'gpt-5-mini', model_source: 'job'} as unknown as Job});
      expect(factText(root, 'job-model-fact')).toBe('gpt-5-mini');
      expect(modelNote(root)).toBeUndefined();
    });

    it('shows a dash while the read is pending and "Unknown" once it named no model', () => {
      expect(factText(mountPanel({}), 'job-model-fact')).toBe('—');
      TestBed.resetTestingModule();
      expect(factText(mountPanel({}, {loading: true}), 'job-model-fact')).toBe('—');
      TestBed.resetTestingModule();
      const loaded = mountPanel({}, {detail: {model: null, model_source: null} as unknown as Job});
      expect(factText(loaded, 'job-model-fact')).toBe(en.jobs.detail.unknown);
    });
  });
});

describe('jobModelNotices', () => {
  const restricted = {slot: 'llm', skipped: 'gpt-restricted', reason: 'not_allowed', used: 'gpt-open', source: 'account.default_model'};
  const auxOff = {slot: 'auxiliary', skipped: 'aux-restricted', reason: 'not_allowed', used: null, source: 'dispatch'};

  it('reads admission notices from their own field and dispatch notices from the context', () => {
    const detail = {
      admission_model_notices: [restricted],
      context: {model_notices: [auxOff]},
    } as unknown as Job;
    expect(jobModelNotices(detail)).toEqual([restricted, auxOff]);
  });

  it('shows one skip recorded by both once, and ignores malformed entries', () => {
    const detail = {
      admission_model_notices: [restricted, {slot: 'x'}, 'junk'],
      context: JSON.stringify({model_notices: [restricted]}),
    } as unknown as Job;
    expect(jobModelNotices(detail)).toEqual([restricted]);
    expect(jobModelNotices(null)).toEqual([]);
    expect(jobModelNotices({} as Job)).toEqual([]);
  });

  describe('rendered', () => {
    beforeAll(async () => {
      await ɵresolveComponentResources(() => Promise.resolve(''));
    });
    afterEach(() => TestBed.resetTestingModule());

    it('lists what was replaced and what was turned off', () => {
      const root = mountPanel({}, {
        detail: {
          model: 'gpt-open',
          admission_model_notices: [restricted],
          context: {model_notices: [auxOff]},
        } as unknown as Job,
      });
      const items = Array.from(root.querySelectorAll('[data-testid="job-model-notices"] li')).map(
        (li) => li.textContent?.trim(),
      );
      expect(items).toEqual([
        'Your default main model gpt-restricted is not available to you, so this job uses gpt-open.',
        'The auxiliary model aux-restricted is not available to you, so the auxiliary model was turned off.',
      ]);
    });

    it('shows no notice section without notices', () => {
      const root = mountPanel({}, {detail: {model: 'm'} as unknown as Job});
      expect(root.querySelector('[data-testid="job-model-notices"]')).toBeNull();
    });
  });
});

describe('jobExpertLabel', () => {
  it("names a DB expert's job by its display name, not the worker_base root", () => {
    // What a live automation on an account expert creates: the expert is
    // selected by id and the stored selector is the framework root.
    expect(
      jobExpertLabel({
        config_name: 'worker_base',
        expert_display_name: 'Küppelsmühle Empfang (Demo)',
      }),
    ).toBe('Küppelsmühle Empfang (Demo)');
  });

  it('falls back to a config name only when it is an expert, never the framework root', () => {
    expect(jobExpertLabel({config_name: 'scholar', expert_display_name: null})).toBe('scholar');
    expect(jobExpertLabel({config_name: 'scholar', expert_display_name: '  '})).toBe('scholar');
    expect(jobExpertLabel({config_name: null, expert_display_name: null})).toBeNull();
    // What an inline Expert's job stores: the root names nothing.
    for (const root of ['worker_base', 'session_base', 'expert_base', 'default']) {
      expect(jobExpertLabel({config_name: root})).toBeNull();
      expect(jobExpertLabel({config_name: root, expert_display_name: null})).toBeNull();
    }
  });

  it('takes the name from the loaded job when the row has none', () => {
    // An inline Expert that only names itself: the list cannot name it, the
    // single-job read can.
    expect(
      jobExpertLabel({config_name: 'worker_base', expert_display_name: null}, {
        expert_display_name: 'Graph builder',
      }),
    ).toBe('Graph builder');
    // The loaded job wins over the row, and an unnamed one changes nothing.
    expect(
      jobExpertLabel({config_name: 'phone-desk'}, {expert_display_name: 'Phone Desk'}),
    ).toBe('Phone Desk');
    expect(
      jobExpertLabel({config_name: 'worker_base', expert_display_name: 'General Worker'}, {
        expert_display_name: null,
      }),
    ).toBe('General Worker');
    expect(jobExpertLabel({config_name: 'worker_base'}, {expert_display_name: null})).toBeNull();
  });

  describe('rendered', () => {
    beforeAll(async () => {
      await ɵresolveComponentResources(() => Promise.resolve(''));
    });
    afterEach(() => TestBed.resetTestingModule());

    it('shows the display name in the EXPERT fact', () => {
      TestBed.configureTestingModule({
        imports: [
          JobDetailPanelComponent,
          TranslocoTestingModule.forRoot({
            langs: {en},
            translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
          }),
        ],
        providers: [provideRouter([])],
      });
      const transloco = TestBed.inject(TranslocoService);
      transloco.setTranslation(en, 'en');
      transloco.setActiveLang('en');
      const fixture = TestBed.createComponent(JobDetailPanelComponent);
      Object.defineProperty(fixture.componentInstance, 'job', {
        value: signal({
          id: 'job-3',
          description: 'Answer the phone',
          status: 'processing',
          origin: 'automation',
          created_at: '2026-10-20T08:00:00Z',
          config_name: 'worker_base',
          expert_id: '44444444-4444-4444-8444-444444444444',
          expert_display_name: 'Küppelsmühle Empfang (Demo)',
        } as unknown as JobSummary),
      });
      Object.defineProperty(fixture.componentInstance, 'data', {value: signal(null)});

      fixture.detectChanges();

      const facts = Array.from(
        (fixture.nativeElement as HTMLElement).querySelectorAll('.detail-grid .fact'),
      );
      const expert = facts.find(
        (fact) => fact.querySelector('.fact-label')?.textContent?.trim() === en.jobs.detail.expert,
      );
      expect(expert?.querySelector('.fact-value')?.textContent?.trim()).toBe(
        'Küppelsmühle Empfang (Demo)',
      );
    });

    it('never prints the framework root for a job on an inline expert', () => {
      // The demo row: General Worker changed in the create form, so the job
      // has no expert id and stores worker_base.
      const row = {config_name: 'worker_base', expert_id: null, expert_display_name: null};
      const pending = mountPanel(row);
      expect(factText(pending, 'job-expert-fact')).toBe('—');
      expect(pending.textContent).not.toContain('worker_base');
      TestBed.resetTestingModule();

      const loaded = mountPanel(row, {
        detail: {expert_display_name: 'General Worker'} as unknown as Job,
      });
      expect(factText(loaded, 'job-expert-fact')).toBe('General Worker');
      expect(loaded.textContent).not.toContain('worker_base');
    });
  });
});

describe('jobPhasesFactKey', () => {
  it('says Yes or No for the value the server returned, preferring the loaded detail', () => {
    expect(jobPhasesFactKey({phases: true}, null)).toBe('jobs.detail.phasesYes');
    expect(jobPhasesFactKey({phases: false}, null)).toBe('jobs.detail.phasesNo');
    expect(jobPhasesFactKey({phases: false}, {phases: true})).toBe('jobs.detail.phasesYes');
    expect(jobPhasesFactKey({phases: true}, {phases: null})).toBe('jobs.detail.phasesYes');
  });

  it('has no value for an unknown job: null, missing or not a boolean', () => {
    expect(jobPhasesFactKey({phases: null}, null)).toBeNull();
    expect(jobPhasesFactKey({} as JobSummary, null)).toBeNull();
    expect(jobPhasesFactKey(null, {phases: null})).toBeNull();
    expect(jobPhasesFactKey({phases: 'on'} as unknown as JobSummary, null)).toBeNull();
  });

  it('never derives the value from config_override', () => {
    const detail = {config_override: {phases: true}} as unknown as Job;
    expect(jobPhasesFactKey({phases: null}, detail)).toBeNull();
  });

  describe('rendered', () => {
    beforeAll(async () => {
      await ɵresolveComponentResources(() => Promise.resolve(''));
    });
    afterEach(() => TestBed.resetTestingModule());

    function facts(phases: boolean | null | undefined): {labels: string[]; value: string | undefined} {
      TestBed.configureTestingModule({
        imports: [JobDetailPanelComponent, TranslocoTestingModule.forRoot({
          langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
        })],
        providers: [provideRouter([])],
      });
      const transloco = TestBed.inject(TranslocoService);
      transloco.setTranslation(en, 'en');
      transloco.setActiveLang('en');
      const fixture = TestBed.createComponent(JobDetailPanelComponent);
      Object.defineProperty(fixture.componentInstance, 'job', {value: signal({
        id: 'job-4', description: 'Rename the heading', status: 'completed',
        created_at: '2026-11-16T08:00:00Z', config_name: 'developer',
        ...(phases === undefined ? {} : {phases}),
      } as JobSummary)});
      Object.defineProperty(fixture.componentInstance, 'data', {value: signal(null)});
      fixture.detectChanges();
      const root = fixture.nativeElement as HTMLElement;
      return {
        labels: [...root.querySelectorAll('.detail-grid .fact-label')].map((el) => el.textContent?.trim() ?? ''),
        value: root.querySelector('[data-testid="job-phases-fact"] .fact-value')?.textContent?.trim(),
      };
    }

    it('shows "Plans in phases: Yes" right after the Expert fact', () => {
      const {labels, value} = facts(true);
      expect(value).toBe(en.jobs.detail.phasesYes);
      expect(labels.indexOf(en.jobs.detail.phases)).toBe(labels.indexOf(en.jobs.detail.expert) + 1);
    });

    it('shows "No" for a job that does its task directly', () => {
      expect(facts(false).value).toBe(en.jobs.detail.phasesNo);
    });

    it('shows no row when the value is unknown', () => {
      for (const phases of [null, undefined]) {
        const {labels} = facts(phases);
        expect(labels).not.toContain(en.jobs.detail.phases);
        expect(labels).toContain(en.jobs.detail.expert);
        TestBed.resetTestingModule();
      }
    });
  });
});

describe('the REVIEW fact', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  function reviewFact(detail: Partial<Job> | null): HTMLElement | null {
    TestBed.configureTestingModule({
      imports: [JobDetailPanelComponent, TranslocoTestingModule.forRoot({
        langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
      })],
      providers: [provideRouter([])],
    });
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setActiveLang('en');
    const fixture = TestBed.createComponent(JobDetailPanelComponent);
    Object.defineProperty(fixture.componentInstance, 'job', {value: signal({
      id: 'job-5', description: 'Draft the heritage page', status: 'completed',
      created_at: '2026-11-16T08:00:00Z', config_name: 'designer',
    } as JobSummary)});
    Object.defineProperty(fixture.componentInstance, 'data', {value: signal(detail && {detail})});
    fixture.detectChanges();
    return (fixture.nativeElement as HTMLElement).querySelector('[data-testid="job-review-fact"]');
  }

  it('says that the configured review was skipped', () => {
    const fact = reviewFact({review_skipped: true});
    expect(fact?.textContent?.replace(/\s+/g, ' ').trim()).toBe('Review Skipped');
    expect(fact?.querySelector('app-badge')?.getAttribute('title')).toBe(
      en.jobs.detail.reviewSkippedHint,
    );
  });

  it('is absent for a reviewed job, an older server and while details load', () => {
    for (const detail of [{review_skipped: false}, {}, null]) {
      expect(reviewFact(detail)).toBeNull();
      TestBed.resetTestingModule();
    }
  });
});

describe('who cancelled a job', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  const by = (value: Partial<JobCanceller>) => ({cancelled_by: value as JobCanceller});
  const fact = (status: string, detail: Partial<Job> | null) =>
    factText(mountPanel({status}, {detail: detail as Job | null}), 'job-cancelled-by-fact');

  it('names the person, or says what it was', () => {
    const cases: Array<[Partial<JobCanceller>, string]> = [
      [{kind: 'person', name: 'Anna Muster'}, 'Anna Muster'],
      [{kind: 'person', name: null}, 'A person'],
      [{kind: 'agent', name: null}, 'An agent'],
    ];
    for (const [value, text] of cases) {
      expect(fact('cancelled', by(value))).toBe(text);
      TestBed.resetTestingModule();
    }
  });

  it('has no row when nobody is known, before the detail loads, and for a job that runs again', () => {
    for (const [status, detail] of [
      ['cancelled', {cancelled_by: null}], ['cancelled', {}], ['cancelled', null],
      ['processing', by({kind: 'person', name: 'Anna Muster'})],
    ] as Array<[string, Partial<Job> | null]>) {
      expect(fact(status, detail)).toBeUndefined();
      TestBed.resetTestingModule();
    }
  });
});

describe('jobNetworkFactKeys', () => {
  it('names the network and where it came from, from the loaded detail', () => {
    expect(jobNetworkFactKeys({network_tier: 'no-internet', network_tier_source: 'project'}))
      .toEqual({tier: 'network.tier.no-internet', source: 'network.source.project'});
    expect(jobNetworkFactKeys({network_tier: 'home-allowed', network_tier_source: null}))
      .toEqual({tier: 'network.tier.home-allowed', source: null});
  });

  it('has no row for a job without a network of its own', () => {
    expect(jobNetworkFactKeys(null)).toBeNull();
    expect(jobNetworkFactKeys({network_tier: null, network_tier_source: null})).toBeNull();
    expect(jobNetworkFactKeys({network_tier: 'offline' as never})).toBeNull();
  });

  describe('rendered', () => {
    beforeAll(async () => {
      await ɵresolveComponentResources(() => Promise.resolve(''));
    });
    afterEach(() => TestBed.resetTestingModule());

    function networkFact(detail: Partial<Job> | null): {labels: string[]; value: string | undefined} {
      const root = mountPanel({config_name: 'developer'}, {detail: detail as Job | null});
      return {
        labels: [...root.querySelectorAll('.detail-grid .fact-label')].map((el) => el.textContent?.trim() ?? ''),
        value: factText(root, 'job-network-fact'),
      };
    }

    it('shows "Network: No internet (project default)" right after the Workspace fact', () => {
      const {labels, value} = networkFact({network_tier: 'no-internet', network_tier_source: 'project'});
      expect(value).toBe('No internet (project default)');
      expect(labels.indexOf(en.network.label)).toBe(labels.indexOf(en.jobs.detail.workspace) + 1);
    });

    it('says where the network came from, for each source', () => {
      const cases: Array<[Job['network_tier_source'], string]> = [
        ['job', 'Internet only (set on this job)'],
        ['session', 'Internet only (set on this session)'],
        ['lineage', 'Internet only (from the job or session that started it)'],
        ['project', 'Internet only (project default)'],
        ['installation', 'Internet only (installation default)'],
        [null, 'Internet only'],
      ];
      for (const [source, text] of cases) {
        expect(networkFact({network_tier: 'internet-only', network_tier_source: source}).value).toBe(text);
        TestBed.resetTestingModule();
      }
    });

    it('shows no row when the job has no network of its own, or before the detail loads', () => {
      for (const detail of [{network_tier: null, network_tier_source: null}, {}, null]) {
        const {labels} = networkFact(detail as Partial<Job> | null);
        expect(labels).not.toContain(en.network.label);
        expect(labels).toContain(en.jobs.detail.workspace);
        TestBed.resetTestingModule();
      }
    });
  });
});

describe('the WORKSPACE fact', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  it('says "Container" for a sandbox, with requested, assigned and in use on hover', () => {
    const root = mountPanel({
      status: 'processing',
      workspace_contract: {
        requested_backend: null,
        assigned_backend: 'sandbox',
        effective_backend: 'sandbox',
        state: 'ready',
      },
    });
    expect(factText(root, 'job-workspace-fact')).toBe('Container');
    expect(root.textContent).not.toContain('sandbox');
    expect(
      root.querySelector('[data-testid="job-workspace-fact"] .fact-value')?.getAttribute('title'),
    ).toBe(
      'Requested: default · assigned: Container · in use: Container\n' +
        'Workspace state: ready · detail: none',
    );
  });

  it('names the other kinds, shows an unknown id as it is and says "Unknown" without one', () => {
    const fact = (contract: JobSummary['workspace_contract']) => {
      const text = factText(mountPanel({workspace_contract: contract}), 'job-workspace-fact');
      TestBed.resetTestingModule();
      return text;
    };
    expect(fact({assigned_backend: 'vm', state: 'ready'})).toBe('VM');
    expect(fact({assigned_backend: 'virtual', state: 'ready'})).toBe('Virtual');
    expect(fact({assigned_backend: 'none', state: 'ready'})).toBe('No workspace');
    expect(fact({assigned_backend: 'pod' as never, state: 'ready'})).toBe('pod');
    expect(fact(null)).toBe(en.jobs.detail.unknown);
  });
});

describe('workspaceBackendLabel', () => {
  it('prefers effective over assigned over requested', () => {
    expect(
      workspaceBackendLabel({
        requested_backend: 'vm',
        assigned_backend: 'sandbox',
        effective_backend: 'virtual',
        state: 'ready',
      }),
    ).toBe('virtual');
    expect(workspaceBackendLabel({requested_backend: 'vm', state: 'waiting'})).toBe('vm');
  });

  it('is null when there is no contract at all', () => {
    expect(workspaceBackendLabel(null)).toBeNull();
    expect(workspaceBackendLabel({state: 'waiting'})).toBeNull();
  });
});

describe('formatDurationSeconds', () => {
  it('scales the unit to the magnitude', () => {
    expect(formatDurationSeconds(42)).toBe('42s');
    expect(formatDurationSeconds(90)).toBe('1m 30s');
    expect(formatDurationSeconds(3700)).toBe('1h 1m');
    expect(formatDurationSeconds(90000)).toBe('1d 1h');
  });

  it('returns null for absent or nonsensical input rather than "0s"', () => {
    expect(formatDurationSeconds(null)).toBeNull();
    expect(formatDurationSeconds(undefined)).toBeNull();
    expect(formatDurationSeconds(-1)).toBeNull();
    expect(formatDurationSeconds(NaN)).toBeNull();
  });
});

describe('formatCount', () => {
  it('separates thousands and dashes absent values', () => {
    expect(formatCount(1053666)).toBe((1053666).toLocaleString());
    expect(formatCount(0)).toBe('0');
    expect(formatCount(null)).toBe('—');
    expect(formatCount(undefined)).toBe('—');
  });
});

/**
 * The roster half of the panel.
 *
 * These helpers exist because a parent's status is not self-explanatory:
 * `waiting` means *blocked on a child*, and the jobs list is precisely where
 * those children are missing — the default `origin` filter excludes every
 * subjob, so a parked parent renders with no children and reads as stalled.
 * The panel is the only surface that can say otherwise, and `subjobBlockedKey`
 * is where it decides to.
 */

const HOUR = 3600_000;
const NOW = Date.parse('2026-08-23T12:00:00Z');

function sub(over: Partial<JobSubjob> = {}): JobSubjob {
  return {
    id: 'a2826a91-38a7-4d25-b889-46fabcc93b96',
    parent_job_id: 'cac3f2b1-be31-4e6a-9c07-ef84d535ae9b',
    depth: 0,
    description: 'Research phase for: build a calculator',
    status: 'processing',
    config_name: 'scholar',
    origin: 'subjob',
    error_message: null,
    created_at: '2026-08-23T10:00:00Z',
    completed_at: null,
    updated_at: '2026-08-23T11:00:00Z',
    ...over,
  };
}

describe('shortJobId', () => {
  it('keeps the first segment, which is what people actually match on', () => {
    expect(shortJobId('a2826a91-38a7-4d25-b889-46fabcc93b96')).toBe('a2826a91');
  });

  it('does not throw on an id shorter than the slice', () => {
    expect(shortJobId('abc')).toBe('abc');
  });
});

describe('subjobElapsedSeconds', () => {
  it('measures a running subjob against now, not against its last update', () => {
    // The whole point of the number: "is this thing progressing". A live row
    // measured to `updated_at` would freeze the moment the row stopped being
    // written to, which is exactly when a reader starts to worry.
    expect(subjobElapsedSeconds(sub(), NOW)).toBe(2 * 3600);
  });

  it('prefers completed_at once the subjob is terminal', () => {
    const elapsed = subjobElapsedSeconds(
      sub({status: 'completed', completed_at: '2026-08-23T10:30:00Z'}),
      NOW,
    );
    expect(elapsed).toBe(30 * 60);
  });

  it('falls back to updated_at for a terminal row that never stamped completed_at', () => {
    // Cancellation and older rows reach a terminal status without stamping it;
    // measuring those against `now` would show a finished job still counting up.
    const elapsed = subjobElapsedSeconds(
      sub({status: 'cancelled', completed_at: null, updated_at: '2026-08-23T11:00:00Z'}),
      NOW,
    );
    expect(elapsed).toBe(3600);
  });

  it('returns null rather than a negative age when the clocks disagree', () => {
    const elapsed = subjobElapsedSeconds(
      sub({status: 'completed', completed_at: '2026-08-23T09:00:00Z'}),
      NOW,
    );
    expect(elapsed).toBeNull();
  });

  it('returns null on an unparseable timestamp instead of NaN', () => {
    expect(subjobElapsedSeconds(sub({created_at: 'not a date'}), NOW)).toBeNull();
  });
});

describe('liveSubjobCount', () => {
  it('counts only what can still move on its own', () => {
    const rows = [
      sub({status: 'processing'}),
      sub({status: 'completed'}),
      sub({status: 'failed'}),
      sub({status: 'waiting'}),
    ];
    expect(liveSubjobCount(rows)).toBe(2);
  });

  it('treats pending_review as live, matching the shared vocabulary', () => {
    // Not terminal: an approval flips it to completed. A panel that called it
    // finished would stop explaining a parent that is still genuinely blocked.
    expect(liveSubjobCount([sub({status: 'pending_review'})])).toBe(1);
  });

  it('is zero for an empty roster', () => {
    expect(liveSubjobCount([])).toBe(0);
  });
});

describe('subjobBlockedKey', () => {
  it('explains a waiting parent that has a live child', () => {
    expect(subjobBlockedKey('waiting', [sub({status: 'processing'})])).toBe(
      'jobs.detail.waitingOnSubjobs',
    );
  });

  it('says so when a waiting parent has no live child left', () => {
    // A real state, and the more alarming one: the parent is parked but nothing
    // is working. Collapsing it into the same message would hide a stuck job.
    expect(subjobBlockedKey('waiting', [sub({status: 'completed'})])).toBe(
      'jobs.detail.waitingNoLiveSubjobs',
    );
  });

  it('stays silent for every other parent status', () => {
    // `waiting` is the only status whose meaning depends on the children.
    for (const status of ['processing', 'completed', 'failed', 'pending_review', 'paused']) {
      expect(subjobBlockedKey(status, [sub()])).toBeNull();
    }
  });

  it('stays silent when the status is missing', () => {
    expect(subjobBlockedKey(null, [sub()])).toBeNull();
    expect(subjobBlockedKey(undefined, [sub()])).toBeNull();
  });
});

function child(over: Partial<JobSubagent> = {}): JobSubagent {
  return {
    thread_id: '209c55c3-9fac-4a17-8dfa-40628688dd72',
    runtime_generation: null,
    handle: 'tester-7f3a',
    subagent_type: 'tester',
    status: 'running',
    thread_status: 'active',
    outcome: null,
    error: null,
    turns: 4,
    tokens: 12345,
    report_path: null,
    parent_tool_call_id: 'call-1',
    parent_thread_id: null,
    description: 'Run the focused Cockpit tests and report exact failures.',
    isolation: 'shared',
    write_policy: 'none',
    parent_iteration: 3,
    fork: false,
    started_at: '2026-08-23T10:00:00Z',
    ended_at: null,
    last_activity: '2026-08-23T11:00:00Z',
    ...over,
  };
}

describe('subagent roster', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  function render(subagents: JobSubagent[] | null) {
    TestBed.configureTestingModule({
      imports: [
        JobDetailPanelComponent,
        TranslocoTestingModule.forRoot({
          langs: {en},
          translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
        }),
      ],
      providers: [provideRouter([])],
    });
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setActiveLang('en');
    const fixture = TestBed.createComponent(JobDetailPanelComponent);
    const component = fixture.componentInstance;
    Object.defineProperty(component, 'job', {
      value: signal({
        id: 'job-1',
        description: 'Parent job',
        status: 'processing',
        created_at: '2026-08-23T09:00:00Z',
      } as JobSummary),
    });
    Object.defineProperty(component, 'data', {
      value: signal({
        loading: false,
        error: false,
        detail: null,
        usage: null,
        progress: null,
        usageSubtree: null,
        loadingSubtree: false,
        subtreeAttempted: false,
        subjobs: [],
        subagents,
      }),
    });
    fixture.detectChanges();
    return fixture;
  }

  it('renders child rows, transcript links, and the running marker', () => {
    const fixture = render([
      child(),
      child({
        thread_id: '32ca2166-1719-48d8-905f-8d846835ac1e',
        handle: 'reviewer-2a1c',
        subagent_type: 'reviewer',
        status: 'completed',
        thread_status: 'ended',
        ended_at: '2026-08-23T10:15:00Z',
      }),
    ]);
    const root = fixture.nativeElement as HTMLElement;
    const rows = root.querySelectorAll('.subagent-row');

    expect(rows).toHaveLength(2);
    expect(rows[0].textContent).toContain('tester-7f3a');
    expect(rows[0].textContent).toContain('Run the focused Cockpit tests');
    expect(rows[0].classList.contains('subagent-live')).toBe(true);
    expect(rows[1].classList.contains('subagent-live')).toBe(false);
    expect(rows[0].querySelector('a')?.getAttribute('href')).toBe(
      '/sessions/209c55c3-9fac-4a17-8dfa-40628688dd72',
    );
  });

  it.each([[], null])('hides the section for %s', (subagents) => {
    const root = render(subagents as JobSubagent[] | null).nativeElement as HTMLElement;
    expect(root.querySelector('.detail-subagents')).toBeNull();
  });

  it('renders queued children as live and surfaces terminal outcome and error evidence', () => {
    const fixture = render([
      child({status: 'queued', handle: 'probe-queued'}),
      child({
        status: 'interrupted',
        handle: 'probe-stopped',
        outcome: 'Partial report persisted.',
        error: 'Stopped after the grace window.',
      }),
    ]);
    const rows = fixture.nativeElement.querySelectorAll(
      '.subagent-row',
    ) as NodeListOf<HTMLElement>;

    expect(rows[0].classList.contains('subagent-live')).toBe(true);
    expect(rows[0].textContent).toContain('Queued');
    expect(rows[1].textContent).toContain('Outcome: Partial report persisted.');
    expect(rows[1].textContent).toContain('Error: Stopped after the grace window.');
  });

  it('uses child timestamps for elapsed time and lifecycle tones', () => {
    expect(subagentElapsedSeconds(child(), NOW)).toBe(2 * 3600);
    expect(subagentElapsedSeconds(child({status: 'queued'}), NOW)).toBe(2 * 3600);
    expect(
      subagentElapsedSeconds(child({status: 'completed', ended_at: '2026-08-23T10:30:00Z'}), NOW),
    ).toBe(30 * 60);
    expect(subagentStatusTone('running')).toBe('accent');
    expect(subagentStatusTone('queued')).toBe('info');
    expect(subagentStatusTone('completed')).toBe('success');
    expect(subagentStatusTone('error')).toBe('danger');
  });
});

/**
 * The prompt clamp.
 *
 * Whether the paragraph overflows is a layout question, and jsdom has no
 * layout — `scrollHeight` is 0 for everything, so the ResizeObserver path
 * cannot be exercised here (it is measured in the browser instead). What is
 * worth pinning is the wiring the measurement drives: the cap is on by
 * default, the toggle appears only when something is actually hidden, and
 * pressing it lifts the cap rather than merely relabelling itself.
 */
describe('prompt clamp', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  function render(description: string) {
    TestBed.configureTestingModule({
      imports: [
        JobDetailPanelComponent,
        TranslocoTestingModule.forRoot({
          langs: {en},
          translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
        }),
      ],
      providers: [provideRouter([])],
    });
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setActiveLang('en');
    const fixture = TestBed.createComponent(JobDetailPanelComponent);
    Object.defineProperty(fixture.componentInstance, 'job', {
      value: signal({
        id: 'job-1',
        description,
        status: 'processing',
        created_at: '2026-08-23T09:00:00Z',
      } as JobSummary),
    });
    Object.defineProperty(fixture.componentInstance, 'data', {value: signal(null)});
    fixture.detectChanges();
    return fixture;
  }

  it('caps the prompt and offers no toggle while nothing is hidden', () => {
    const fixture = render('Short prompt.');
    const root = fixture.nativeElement as HTMLElement;

    expect(root.querySelector('.detail-description')?.textContent).toBe('Short prompt.');
    expect(root.querySelector('.detail-description--capped')).not.toBeNull();
    expect(root.querySelector('.desc-toggle')).toBeNull();
    // The cap is harmless on text that never reaches it; the fade is not — a
    // gradient taller than a one-line prompt would dim the prompt itself.
    expect(root.querySelector('.detail-description--faded')).toBeNull();
  });

  it('lifts the cap when the toggle is pressed, and puts it back', () => {
    const fixture = render('A prompt far taller than the panel.');
    const component = fixture.componentInstance;
    component.descOverflowed.set(true);
    fixture.detectChanges();
    const root = fixture.nativeElement as HTMLElement;

    const toggle = root.querySelector('.desc-toggle') as HTMLButtonElement;
    expect(toggle.textContent?.trim()).toBe('Show more');
    expect(toggle.getAttribute('aria-expanded')).toBe('false');

    expect(root.querySelector('.detail-description--faded')).not.toBeNull();

    toggle.click();
    fixture.detectChanges();
    expect(root.querySelector('.detail-description--capped')).toBeNull();
    expect(root.querySelector('.detail-description--faded')).toBeNull();
    expect(root.querySelector('.desc-toggle')?.textContent?.trim()).toBe('Show less');
    expect(root.querySelector('.desc-toggle')?.getAttribute('aria-expanded')).toBe('true');

    (root.querySelector('.desc-toggle') as HTMLButtonElement).click();
    fixture.detectChanges();
    expect(root.querySelector('.detail-description--capped')).not.toBeNull();
  });

  it('renders no description block at all when the job has no prompt', () => {
    const root = render('').nativeElement as HTMLElement;
    expect(root.querySelector('.description-block')).toBeNull();
  });
});

describe('failure reason', () => {
  const reason = 'Workspace image `x:1` could not be pulled: not found';

  it('names why a failed job failed', () => {
    expect(failureReason({status: 'failed', error_message: ` ${reason}\n`})).toBe(reason);
  });

  it('stays silent for blanks, other statuses, and VM-creation failures', () => {
    expect(failureReason({status: 'failed', error_message: null})).toBeNull();
    expect(failureReason({status: 'failed', error_message: '  '})).toBeNull();
    expect(failureReason({status: 'running', error_message: reason})).toBeNull();
    expect(failureReason({status: 'pending_review', error_message: reason})).toBeNull();
    expect(failureReason(null)).toBeNull();
    const vm = {state: 'attention'} as never;
    expect(failureReason({status: 'failed', error_message: reason, vm_creation: vm})).toBeNull();
  });
});
