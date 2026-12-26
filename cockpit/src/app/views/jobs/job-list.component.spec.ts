import {CUSTOM_ELEMENTS_SCHEMA, EnvironmentProviders, Pipe, PipeTransform, Provider, signal, ɵresolveComponentResources} from '@angular/core';
import {ProjectNamePipe} from '../../core/pipes/project-name.pipe';
import {DatePipe} from '@angular/common';
import {provideHttpClient} from '@angular/common/http';
import {HttpTestingController, provideHttpClientTesting} from '@angular/common/http/testing';
import {TestBed} from '@angular/core/testing';
import {ActivatedRoute, Router} from '@angular/router';
import {TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {BehaviorSubject, Observable, Subject, of, throwError} from 'rxjs';
import {liveSessionFixture} from '../../core/models/fixtures/live-session.fixture';
import {LiveSession} from '../../core/models/live-session.model';
import {afterEach, beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import {ApiService} from '../../core/services/api.service';
import {LiveSessionService} from '../../core/services/live-session.service';
import {DataService} from '../../core/services/data.service';
import {UserService} from '../../core/services/user.service';
import {ViewportService} from '../../core/services/viewport.service';
import {AppToastService} from '../../ui/toast';
import {JobSummary} from '../../core/models/audit.model';
import {JobListComponent, jobCloudAction} from './job-list.component';

// The real catalogue, so these specs double as proof the jobs.* keys the
// template asks for actually exist — a key missing from BOTH locales passes
// the i18n parity gate and ships as the raw key string.
import en from '../../../assets/i18n/en.json';
import de from '../../../assets/i18n/de-DE.json';

@Pipe({name: 'transloco', standalone: true})
class WorkspaceCreationTranslocoPipe implements PipeTransform {
  transform(key: string, params: Record<string, unknown> = {}): string {
    if (key.startsWith('workspaceCreation.')) {
      const copy = (en.workspaceCreation as Record<string, string>)[key.split('.')[1]] ?? key;
      return copy.replace(/{{\s*(\w+)\s*}}/g, (_match, name: string) => String(params[name] ?? ''));
    }
    return key;
  }
}

/**
 * Most logic specs replace the template with an empty one. The typed startup
 * tests below render the actual row while stubbing unrelated UI children.
 *
 * Not laziness — the JIT compiler vitest runs cannot see initializer-based
 * inputs (`input()`/`model()`), so property-binding any signal input in a
 * TestBed template is NG0303, and this component binds a dozen of them across
 * `ui/` and its own children. Stubbing them all would test the stubs. The
 * template is covered by the AOT build and by driving the real page; what is
 * worth asserting here is the class logic, which the template only displays.
 */
function mountLogic(overrides: {
  api?: Partial<ApiService>;
  sessions?: Partial<LiveSessionService>;
  params?: BehaviorSubject<ReturnType<typeof paramMap>>;
  rendered?: boolean;
  /** Added last, so they replace a default (a toast stub, the HTTP testing backend). */
  providers?: Array<Provider | EnvironmentProviders>;
} = {}) {
  const navigate = vi.fn().mockResolvedValue(true);
  const api = {
    getJobsPage: vi.fn().mockReturnValue(of(page([]))),
    getJobStatisticsFiltered: vi.fn().mockReturnValue(of({total_jobs: 0, by_status: {}})),
    getSnapshotStats: vi.fn().mockReturnValue(of(null)),
    getProjects: vi.fn().mockReturnValue(of([])),
    // Expanding a row lazily loads the three things the list payload cannot
    // supply (model, duration, usage). Defaulted here so every test can expand.
    getJob: vi.fn().mockReturnValue(of(null)),
    getJobUsage: vi.fn().mockReturnValue(of(null)),
    getJobProgress: vi.fn().mockReturnValue(of(null)),
    getJobSubjobs: vi.fn().mockReturnValue(of(null)),
    getJobSubagents: vi.fn().mockReturnValue(of(null)),
    resumeJob: vi.fn().mockReturnValue(of({status: 'resumed'})),
    retryWorkspaceRecovery: vi.fn().mockReturnValue(of({status: 'recovering_workspace'})),
    cancelJob: vi.fn().mockReturnValue(of({status: 'cancelled'})),
    ...overrides.api,
  } as unknown as ApiService;
  const sessions = {getSessions: vi.fn().mockReturnValue(of({sessions: []})), ...overrides.sessions};

  TestBed.configureTestingModule({
    imports: [
      JobListComponent,
      TranslocoTestingModule.forRoot({
        langs: {en},
        translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
      }),
    ],
    providers: [
      {provide: ApiService, useValue: api},
      {provide: LiveSessionService, useValue: sessions},
      {provide: DataService, useValue: {setCurrentJob: vi.fn()}},
      {provide: UserService, useValue: {currentUser: signal({id: 'user-1'}), users: signal([])}},
      {provide: ViewportService, useValue: {isMobile: signal(false)}},
      {provide: Router, useValue: {navigate}},
      {
        provide: ActivatedRoute,
        useValue: {
          // A bare param map is the steady state and the default view.
          queryParamMap: overrides.params ?? new BehaviorSubject(paramMap({})),
        },
      },
      ...(overrides.providers ?? []),
    ],
  });
  TestBed.overrideComponent(JobListComponent, overrides.rendered
    ? {set: {imports: [WorkspaceCreationTranslocoPipe, DatePipe, ProjectNamePipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]}}
    : {set: {template: '', imports: []}});
  const transloco = TestBed.inject(TranslocoService);
  transloco.setTranslation(en, 'en');
  transloco.setActiveLang('en');
  const fixture = TestBed.createComponent(JobListComponent);
  return {fixture, component: fixture.componentInstance, api, sessions, navigate};
}

describe('typed workspace creation on job rows', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  it('renders waiting for scheduling with the native Cancel control', async () => {
    const {fixture, component} = mountLogic({rendered: true, api: {
      getJobsPage: vi.fn().mockReturnValue(of(page([job('startup', {
        status: 'created', workspace_creation: {stage: 'scheduling', state: 'waiting_capacity',
          reason_code: 'scheduler_unschedulable', readiness_deadline_at: null, exit_code: null},
      })]))),
    }});
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 0));
    fixture.detectChanges();
    const row = (fixture.nativeElement as HTMLElement).querySelector('tr:not(.detail-row) .prompt-cell') as HTMLElement;
    expect(row.textContent).toContain('Waiting for scheduling');
    const cancel = [...(fixture.nativeElement as HTMLElement).querySelectorAll('app-menu-item')]
      .find((item) => item.textContent?.includes('jobs.action.cancel'));
    expect(cancel).toBeTruthy();
    cancel!.dispatchEvent(new CustomEvent('activated'));
    expect(component.confirmCancelOpen()).toBe(true);
  });

  it('says before a delete what goes with the job and what stays', () => {
    const {fixture, component} = mountLogic({rendered: true});
    component.askDelete(job('talked', {status: 'completed'}));
    fixture.detectChanges();
    const hint = (fixture.nativeElement as HTMLElement).querySelector('app-dialog .delete-hint');
    expect(hint?.textContent).toBe('jobs.confirmDeleteHint');
    expect(hint?.closest('app-dialog')?.textContent).toContain('common.delete');
    for (const text of [en.jobs.confirmDeleteHint, de.jobs.confirmDeleteHint]) {
      expect(text).toMatch(/audit store|Audit-Speicher/);
      expect(text).toMatch(/until they expire|bis zu ihrem Ablauf/);
    }
  });

  it.each([[true, '3'], [false, '5']])('an open row spans only the columns that show (phone: %s)', async (phone, columns) => {
    const {fixture, component} = mountLogic({rendered: true,
      providers: [{provide: ViewportService, useValue: {isMobile: signal(phone)}}],
      api: {getJobsPage: vi.fn().mockReturnValue(of(page([job('open-row', {status: 'failed'})])))},
    });
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 0));
    component.toggleExpand('open-row');
    fixture.detectChanges();
    const cell = (fixture.nativeElement as HTMLElement).querySelector('tr.detail-row > td');
    expect(cell?.getAttribute('colspan')).toBe(columns);
  });

  it('shows typed attention without echoing a failed job raw scheduler diagnostic', async () => {
    const {fixture} = mountLogic({rendered: true, api: {
      getJobsPage: vi.fn().mockReturnValue(of(page([job('failed-startup', {
        status: 'failed', error_message: '0/3 nodes had a private taint',
        workspace_creation: {stage: 'readiness', state: 'attention',
          reason_code: 'invalid_configuration', readiness_deadline_at: null, exit_code: null},
      })]))),
    }});
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 0));
    fixture.detectChanges();
    const text = (fixture.nativeElement as HTMLElement).textContent ?? '';
    expect(text).toContain('Workspace needs attention');
    expect(text).not.toContain('0/3 nodes');
  });

  it('says what a job that has not started waits for its VM on, and nothing on other new jobs', async () => {
    const reason = 'The VM controller cannot be reached. The job keeps waiting and tries again.';
    const contract = (assigned_backend: string) =>
      ({assigned_backend, state: 'waiting'}) as JobSummary['workspace_contract'];
    const {fixture} = mountLogic({rendered: true, api: {
      getJobsPage: vi.fn().mockReturnValue(of(page([
        job('unreachable', {status: 'created', error_message: reason, workspace_contract: contract('vm')}),
        job('durable', {
          status: 'created', error_message: 'Waiting for VM capacity.', workspace_contract: contract('vm'),
          vm_creation: {
            request_id: 'creation-id', state: 'reconciling', stage: 'creation',
            reason_code: 'capacity_wait', message: 'Waiting for VM capacity.', resumable: false,
          },
        }),
        job('vm-queued', {status: 'created', error_message: null, workspace_contract: contract('vm')}),
        job('container-queued', {status: 'created', error_message: null, workspace_contract: contract('sandbox')}),
      ]))),
    }});
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 0));
    fixture.detectChanges();
    const cells = [...(fixture.nativeElement as HTMLElement).querySelectorAll('tr:not(.detail-row) .prompt-cell')];
    const label = 'jobs.detail.waitingReason';
    expect(cells.map((cell) => cell.textContent?.includes(label))).toEqual([true, false, false, false]);
    expect(cells[0].textContent).toContain(reason);
  });

  it('offers Resume on a created job only when its workspace ran out of time starting', async () => {
    // Owner 2026-12-06: created rows whose workspace was coming up showed a
    // green Resume, which answered 409 or parked the job as paused.
    const startup = (state: string, reason_code: string) => ({
      stage: 'readiness', state, reason_code, readiness_deadline_at: null, exit_code: null,
    }) as JobSummary['workspace_creation'];
    const {fixture} = mountLogic({rendered: true, api: {
      getJobsPage: vi.fn().mockReturnValue(of(page([
        job('created-observing', {status: 'created', workspace_creation: startup('observing', 'observation_pending')}),
        job('created-starting', {status: 'created', workspace_creation: startup('starting', 'scheduled')}),
        job('created-no-workspace', {status: 'created'}),
        job('created-timed-out', {status: 'created', workspace_creation: startup('attention', 'readiness_deadline')}),
        job('created-bad-image', {status: 'created', workspace_creation: startup('attention', 'invalid_image')}),
        job('paused-job', {status: 'paused'}),
        job('failed-job', {status: 'failed'}),
        job('cancelled-job', {status: 'cancelled'}),
        job('created-vm-retry', {status: 'created', vm_creation: {resumable: true} as JobSummary['vm_creation']}),
      ]))),
    }});
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 0));
    fixture.detectChanges();
    const offered = new Map<string, {button: boolean; menu: boolean}>();
    for (const row of (fixture.nativeElement as HTMLElement).querySelectorAll('tr:not(.detail-row)')) {
      const id = row.querySelector('.job-id')?.textContent?.trim();
      if (!id) continue;
      offered.set(id, {
        button: [...row.querySelectorAll('app-button')].some((b) => b.textContent?.includes('jobs.action.resume')),
        menu: [...row.querySelectorAll('app-menu-item')].some((m) => m.textContent?.includes('jobs.action.resume')),
      });
    }

    for (const id of ['created-observing', 'created-starting', 'created-no-workspace', 'created-bad-image']) {
      expect(offered.get(id), id).toEqual({button: false, menu: false});
    }
    for (const id of ['created-timed-out', 'paused-job', 'failed-job', 'cancelled-job', 'created-vm-retry']) {
      expect(offered.get(id), id).toEqual({button: true, menu: true});
    }
  });

  it('sends no Resume for a created job whose workspace is still starting', () => {
    const {fixture, component, api} = mountLogic();
    fixture.detectChanges();
    component.jobs.set([job('starting', {
      status: 'created', workspace_creation: {stage: 'scheduling', state: 'observing',
        reason_code: 'observation_pending', readiness_deadline_at: null, exit_code: null},
    }) as JobSummary]);

    component.resumeJob('starting');

    expect(api.resumeJob).not.toHaveBeenCalled();
  });

  it('says on a paused job who holds it, and offers Resume only where the server takes it', async () => {
    const paused = (id: string, extra: Partial<JobSummary>) => job(id, {status: 'paused', ...extra});
    const {fixture, component, api} = mountLogic({rendered: true, api: {
      getJobsPage: vi.fn().mockReturnValue(of(page([
        paused('held', {held_by: 'public_pause'}),
        paused('queued', {held_by: null}),
        paused('unknown', {held_by: 'worker_execution_outcome_unknown', error_message: 'The outcome is unknown.'}),
        paused('parked', {held_by: 'completion_report_parked', error_message: 'An older reason.'}),
        paused('below', {held_by: null, held_by_job_id: 'held'}),
        paused('archived', {held_by: null, freeze_type: 'project_archived'}),
      ]))),
    }});
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 0));
    fixture.detectChanges();
    const rows = new Map([...(fixture.nativeElement as HTMLElement).querySelectorAll('tr:not(.detail-row)')]
      .map((row) => [row.querySelector('.job-id')?.textContent?.trim() ?? '', row] as const)
      .filter(([id]) => id));
    const offers = (selector: string) => [...rows].filter(([, row]) =>
      [...row.querySelectorAll(selector)].some((item) => item.textContent?.includes('jobs.action.resume'))).map(([id]) => id);
    expect(offers('app-button')).toEqual(['held', 'archived']);
    expect(offers('app-menu-item')).toEqual(['held', 'archived']);
    for (const id of rows.keys()) component.resumeJob(id);
    expect(vi.mocked(api.resumeJob).mock.calls.map(([id]) => id)).toEqual(['held', 'archived']);

    const badges = [...rows].map(([, row]) => row.querySelector('.status-cell-inner app-badge')?.textContent?.trim());
    expect(badges).toEqual(['jobs.status.paused', 'jobResult.queued', ...Array(4).fill('jobs.status.paused')]);
    const text = (id: string) => rows.get(id)!.querySelector('.prompt-cell')!.textContent;
    expect(text('unknown')).toContain('The outcome is unknown.');
    expect(text('parked')).toContain('jobs.detail.reportParked');
    expect(text('parked')).not.toContain('An older reason.');
    expect(text('below')).toContain('jobs.detail.parentStopped');
    expect(text('archived')).toContain('jobs.detail.projectArchived');
    expect(text('queued')).not.toContain('jobs.detail.pausedReason');
  });

  it('names the exit code when a Job container exited before it was ready', async () => {
    const {fixture} = mountLogic({rendered: true, api: {
      getJobsPage: vi.fn().mockReturnValue(of(page([job('exited', {
        status: 'created', workspace_creation: {stage: 'readiness', state: 'attention',
          reason_code: 'container_exited', readiness_deadline_at: null, exit_code: 3},
      })]))),
    }});
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 0));
    fixture.detectChanges();
    const text = (fixture.nativeElement as HTMLElement).textContent ?? '';
    expect(text).toContain('its container exited with code 3 before it was ready');
    expect(text).not.toContain('{{exitCode}}');
  });

  it('says a Job workspace was not started when the cluster did not enforce its network policy', async () => {
    const {fixture} = mountLogic({rendered: true, api: {
      getJobsPage: vi.fn().mockReturnValue(of(page([job('unenforced', {
        status: 'created', workspace_creation: {stage: 'readiness', state: 'attention',
          reason_code: 'network_policy_unenforced', readiness_deadline_at: null, exit_code: null},
      })]))),
    }});
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 0));
    fixture.detectChanges();
    const text = (fixture.nativeElement as HTMLElement).textContent ?? '';
    expect(text).toContain('The workspace was not started: the cluster did not enforce its network policy in time.');
  });

  it('shows the reworded readiness deadline copy on a Job', async () => {
    const {fixture} = mountLogic({rendered: true, api: {
      getJobsPage: vi.fn().mockReturnValue(of(page([job('deadline', {
        status: 'created', workspace_creation: {stage: 'readiness', state: 'attention',
          reason_code: 'readiness_deadline', readiness_deadline_at: null, exit_code: null},
      })]))),
    }});
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 0));
    fixture.detectChanges();
    expect((fixture.nativeElement as HTMLElement).textContent)
      .toContain('The cluster may also have stopped it, for example when it ran out of memory: try a template with more memory.');
  });
});

describe('phases on job rows', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  it('says nothing about phases in the row; the expanded row has it', async () => {
    const {fixture} = mountLogic({rendered: true, api: {
      getJobsPage: vi.fn().mockReturnValue(of(page([
        job('phased-job', {phases: true}),
        job('direct-job', {phases: false}),
      ]))),
    }});
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 0));
    fixture.detectChanges();

    const ids = [...(fixture.nativeElement as HTMLElement).querySelectorAll('.job-id')]
      .map((cell) => cell.textContent?.trim());
    expect(ids).toEqual(['phased-job', 'direct-job']);
  });
});

describe('a project viewer on job rows', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  async function rows() {
    const {fixture, component} = mountLogic({rendered: true, api: {
      getProjects: vi.fn().mockReturnValue(of([
        {id: 'p-view', name: 'Viewed', user_role: 'viewer'},
        {id: 'p-edit', name: 'Edited', user_role: 'editor'},
      ])),
      getJobsPage: vi.fn().mockReturnValue(of(page([
        job('viewed-job', {status: 'processing', project_id: 'p-view', user_id: 'someone-else'}),
        job('edited-job', {status: 'processing', project_id: 'p-edit', user_id: 'someone-else'}),
        job('own-job', {status: 'processing', project_id: 'p-view', user_id: 'user-1'}),
      ]))),
    }});
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 0));
    fixture.detectChanges();
    const byJob = new Map<string, HTMLElement>();
    for (const row of (fixture.nativeElement as HTMLElement).querySelectorAll('tr:not(.detail-row)')) {
      const id = row.querySelector('.job-id')?.textContent?.trim();
      if (id) byJob.set(id, row as HTMLElement);
    }
    return {component, byJob};
  }

  function menu(row: HTMLElement): string {
    return [...row.querySelectorAll('app-menu-item')].map((item) => item.textContent?.trim()).join(' | ');
  }

  it('offers no rename, pause or cancel on a job of a project they only view', async () => {
    const {byJob} = await rows();
    const viewed = byJob.get('viewed-job')!;

    expect(viewed.querySelector('app-inline-editable-text')).toBeNull();
    expect(viewed.querySelector('[data-testid="job-name"]')?.textContent).toContain('viewed-job');
    expect(menu(viewed)).toContain('jobs.action.view');
    expect(menu(viewed)).not.toContain('jobs.action.pause');
    expect(menu(viewed)).not.toContain('jobs.action.cancel');
  });

  it('offers a viewer no IDE and no cloud export or re-sync, and keeps them for an editor', async () => {
    const {fixture} = mountLogic({rendered: true, api: {
      getProjects: vi.fn().mockReturnValue(of([
        {id: 'p-view', name: 'Viewed', user_role: 'viewer'},
        {id: 'p-edit', name: 'Edited', user_role: 'editor'},
      ])),
      getJobsPage: vi.fn().mockReturnValue(of(page([
        job('viewed-done', {status: 'completed', project_id: 'p-view', user_id: 'someone-else', repo_name: 'job-a', exported_at: '2026-12-01T00:00:00Z', exported_folder_url: 'https://cloud.example/f/1'}),
        job('edited-done', {status: 'completed', project_id: 'p-edit', user_id: 'someone-else', repo_name: 'job-b', exported_at: '2026-12-01T00:00:00Z', exported_folder_url: 'https://cloud.example/f/2'}),
      ]))),
    }});
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 0));
    fixture.detectChanges();
    const rows = new Map<string, string>();
    for (const row of (fixture.nativeElement as HTMLElement).querySelectorAll('tr:not(.detail-row)')) {
      const id = row.querySelector('.job-id')?.textContent?.trim();
      if (id) rows.set(id, [...row.querySelectorAll('app-menu-item')].map((item) => item.textContent?.trim()).join(' | '));
    }

    expect(rows.get('viewed-done')).not.toContain('jobs.action.ide');
    expect(rows.get('viewed-done')).not.toContain('jobs.action.resyncCloudFolder');
    expect(rows.get('viewed-done')).not.toContain('jobs.action.exportToCloud');
    expect(rows.get('edited-done')).toContain('jobs.action.ide');
    expect(rows.get('edited-done')).toMatch(/jobs\.action\.(resyncCloudFolder|exportToCloud)/);
  });

  it('keeps them for an editor and for the job owner', async () => {
    const {byJob} = await rows();

    for (const id of ['edited-job', 'own-job']) {
      const row = byJob.get(id)!;
      expect(row.querySelector('app-inline-editable-text'), id).not.toBeNull();
      expect(menu(row), id).toContain('jobs.action.pause');
      expect(menu(row), id).toContain('jobs.action.cancel');
    }
  });

  it('does not offer a viewer the resume or retry of a stopped job', async () => {
    const {component} = await rows();
    const stopped = {id: 'x', status: 'paused', project_id: 'p-view', user_id: 'someone-else'} as JobSummary;

    expect(component.canChange(stopped)).toBe(false);
    expect(component.canChange({...stopped, project_id: 'p-edit'})).toBe(true);
    // A project the loaded list does not hold: offered, the server answers.
    expect(component.canChange({...stopped, project_id: 'p-unknown'})).toBe(true);
  });
});

function paramMap(values: Record<string, string | string[]>) {
  const normalised = new Map<string, string[]>(
    Object.entries(values).map(([key, value]) => [key, Array.isArray(value) ? value : [value]]),
  );
  return {
    keys: [...normalised.keys()],
    has: (key: string) => normalised.has(key),
    get: (key: string) => normalised.get(key)?.[0] ?? null,
    getAll: (key: string) => normalised.get(key) ?? [],
  };
}

function page(jobs: Partial<JobSummary>[], extra: Record<string, unknown> = {}) {
  return {
    jobs: jobs as JobSummary[],
    total: jobs.length,
    total_is_capped: false,
    has_more: false,
    limit: 25,
    offset: 0,
    as_of: '2026-08-21T00:00:00Z',
    ...extra,
  };
}

function job(id: string, over: Partial<JobSummary> = {}): Partial<JobSummary> {
  return {
    id,
    description: id,
    status: 'completed',
    created_at: '2026-08-20T00:00:00Z',
    is_display_root: true,
    display_root_id: id,
    ...over,
  };
}

/** The bytes of a blob, as plain numbers (jsdom's and Node's typed arrays
 *  live in different realms and never compare equal). */
function blobBytes(blob: Blob): Promise<number[]> {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(Array.from(new Uint8Array(reader.result as ArrayBuffer)));
    reader.onerror = () => reject(reader.error);
    reader.readAsArrayBuffer(blob);
  });
}

/**
 * The run record sits in the row menu, next to the cloud export: the other
 * way a job's output leaves SRW. These go through the real `ApiService`
 * request and the HTTP testing backend, so the URL, the blob response type
 * and the saved bytes are what the browser would get.
 */
describe('run record from the job row menu', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  let toast: {danger: ReturnType<typeof vi.fn>; warning: ReturnType<typeof vi.fn>};
  let saved: {href: string; download: string}[];
  let objectBlobs: Blob[];

  beforeEach(() => {
    toast = {danger: vi.fn(), warning: vi.fn()};
    saved = [];
    objectBlobs = [];
    vi.spyOn(URL, 'createObjectURL').mockImplementation((blob: Blob | MediaSource) => {
      objectBlobs.push(blob as Blob);
      return 'blob:record';
    });
    vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => undefined);
    vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function (
      this: HTMLAnchorElement,
    ) {
      saved.push({href: this.href, download: this.download});
    });
  });

  afterEach(() => {
    vi.restoreAllMocks();
    TestBed.resetTestingModule();
  });

  /** The list with the real run-record request behind its API stub. */
  function mountWithHttp() {
    let realApi: ApiService | undefined;
    const mounted = mountLogic({
      api: {
        downloadRunRecord: (kind, id) => realApi!.downloadRunRecord(kind, id),
      } as Partial<ApiService>,
      providers: [
        provideHttpClient(),
        provideHttpClientTesting(),
        {provide: AppToastService, useValue: toast},
      ],
    });
    realApi = TestBed.runInInjectionContext(() => new ApiService());
    return {...mounted, http: TestBed.inject(HttpTestingController)};
  }

  it('is offered on every row, a viewer\'s too: reading the record changes nothing', async () => {
    const {fixture} = mountLogic({rendered: true, api: {
      getProjects: vi.fn().mockReturnValue(of([{id: 'p-view', name: 'Viewed', user_role: 'viewer'}])),
      getJobsPage: vi.fn().mockReturnValue(of(page([
        job('viewed-job', {status: 'processing', project_id: 'p-view', user_id: 'someone-else'}),
        job('own-job', {status: 'completed', user_id: 'user-1'}),
      ]))),
    }});
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 0));
    fixture.detectChanges();
    const menus = new Map<string, string[]>();
    for (const row of (fixture.nativeElement as HTMLElement).querySelectorAll('tr:not(.detail-row)')) {
      const id = row.querySelector('.job-id')?.textContent?.trim();
      if (id) menus.set(id, [...row.querySelectorAll('app-menu-item')].map((item) => item.textContent?.trim() ?? ''));
    }

    expect(menus.get('viewed-job')).toContain('jobs.action.downloadRunRecord');
    expect(menus.get('own-job')).toContain('jobs.action.downloadRunRecord');
    expect(en.jobs.action.downloadRunRecord).toBe('Download run record');
    expect(de.jobs.action.downloadRunRecord).toBeTruthy();
  });

  it('fetches the job\'s record as a blob and saves the bytes as sent', async () => {
    const {component, http} = mountWithHttp();
    // Not what JSON.stringify(JSON.parse(...)) would give back.
    const body = '{"digest":"sha256:ab","n":1.0e2,"name":"Größe ✓"}';

    component.downloadRunRecord('job-1');
    const request = http.expectOne((r) => r.url.endsWith('/api/jobs/job-1/run-record'));
    expect(request.request.method).toBe('GET');
    expect(request.request.responseType).toBe('blob');
    expect(component.runRecords.isDownloading('job', 'job-1')).toBe(true);
    request.flush(new Blob([new TextEncoder().encode(body)], {type: 'application/json'}), {
      headers: {'Content-Disposition': 'attachment; filename="run-record-job-1.json"'},
    });
    await vi.waitFor(() => expect(saved).toHaveLength(1));

    expect(saved[0]).toEqual({href: 'blob:record', download: 'run-record-job-1.json'});
    expect(await blobBytes(objectBlobs[0])).toEqual(Array.from(new TextEncoder().encode(body)));
    expect(component.runRecords.isDownloading('job', 'job-1')).toBe(false);
    expect(toast.danger).not.toHaveBeenCalled();
    http.verify();
  });

  it.each([
    [404, 'Not Found', 'Run record not available.'],
    [503, 'Service Unavailable', 'The audit store is unreachable; try again later.'],
  ])('a %s says why and saves nothing', async (status, statusText, message) => {
    const {component, http} = mountWithHttp();

    component.downloadRunRecord('job-1');
    http
      .expectOne((r) => r.url.endsWith('/api/jobs/job-1/run-record'))
      .flush(new Blob(['{"detail":"Not Found"}']), {status, statusText});
    await vi.waitFor(() => expect(toast.warning).toHaveBeenCalledWith(message));

    expect(saved).toEqual([]);
    expect(toast.danger).not.toHaveBeenCalled();
    http.verify();
  });

  it('any other failure takes the usual error toast', async () => {
    const {component, http} = mountWithHttp();

    component.downloadRunRecord('job-1');
    http
      .expectOne((r) => r.url.endsWith('/api/jobs/job-1/run-record'))
      .flush(new Blob(['oops']), {status: 500, statusText: 'Internal Server Error'});
    await vi.waitFor(() => expect(toast.danger).toHaveBeenCalledTimes(1));

    expect(toast.danger).toHaveBeenCalledWith(en.errors.http['5xx']);
    expect(saved).toEqual([]);
  });
});

describe('phone sessions in lazy job detail', () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => {
    TestBed.resetTestingModule();
    vi.useRealTimers();
  });

  it('discovers sessions for an ordinary job without a telephony origin', () => {
    const row = job('job-1', {status: 'processing', origin: 'user'});
    const getSessions = vi.fn().mockReturnValue(of({sessions: [liveSessionFixture()]}));
    const {fixture, component} = mountLogic({
      api: {getJobsPage: vi.fn().mockReturnValue(of(page([row])))}, sessions: {getSessions},
    });
    fixture.detectChanges();
    component.toggleExpand('job-1');
    expect(getSessions).toHaveBeenCalledWith('job-1');
    expect(component.jobDetails()['job-1'].sessions).toEqual([liveSessionFixture()]);
  });

  it('uses the 30s panel poll and preserves sessions while the refresh is in flight', async () => {
    const pending = new Subject<{sessions: LiveSession[]}>();
    const getSessions = vi.fn().mockReturnValueOnce(of({sessions: [liveSessionFixture()]})).mockReturnValue(pending);
    const {fixture, component} = mountLogic({
      api: {getJobsPage: vi.fn().mockReturnValue(of(page([job('job-1', {status: 'processing'})])))},
      sessions: {getSessions},
    });
    fixture.detectChanges();
    component.toggleExpand('job-1');
    await vi.advanceTimersByTimeAsync(30_000);
    expect(getSessions).toHaveBeenCalledTimes(2);
    expect(component.jobDetails()['job-1'].loading).toBe(false);
    expect(component.jobDetails()['job-1'].refreshing).toBe(true);
    expect(component.jobDetails()['job-1'].sessions).toEqual([liveSessionFixture()]);
    const ended = liveSessionFixture({status: 'ended'});
    pending.next({sessions: [ended]});
    pending.complete();
    expect(component.jobDetails()['job-1'].sessions).toEqual([ended]);
    expect(component.jobDetails()['job-1'].refreshing).toBe(false);
  });

  it('keeps the figures on screen while the 30s poll refreshes an open panel', async () => {
    // Resetting to the first-load state swapped the figures for a spinner on
    // every poll, which made the open panel blink and shift the rows below.
    const detail = {id: 'job-1'} as never;
    const usage = {job_count: 1, state: 'measured'} as never;
    const pendingUsage = new Subject<never>();
    const getJobUsage = vi.fn().mockReturnValueOnce(of(usage)).mockReturnValue(pendingUsage);
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('job-1', {status: 'processing'})]))),
        getJob: vi.fn().mockReturnValue(of(detail)),
        getJobUsage,
      } as Partial<ApiService>,
    });
    fixture.detectChanges();
    component.toggleExpand('job-1');

    await vi.advanceTimersByTimeAsync(30_000);
    expect(getJobUsage).toHaveBeenCalledTimes(2);
    let state = component.jobDetails()['job-1'];
    expect(state.loading).toBe(false);
    expect(state.detail).toBe(detail);
    expect(state.usage).toBe(usage);

    // A source that fails on refresh keeps its last answer rather than
    // dropping the figure to "unknown" until the next poll.
    pendingUsage.next(null as never);
    pendingUsage.complete();
    state = component.jobDetails()['job-1'];
    expect(state.usage).toBe(usage);
    expect(state.refreshing).toBe(false);
    expect(state.error).toBe(false);
  });

  it('refreshes sessions on completed jobs for post-call follow-ups and retains them on failed reads', async () => {
    const ended = liveSessionFixture({status: 'ended'});
    const getSessions = vi.fn().mockReturnValueOnce(of({sessions: [ended]}))
      .mockReturnValue(throwError(() => ({status: 503})));
    const {fixture, component} = mountLogic({
      api: {getJobsPage: vi.fn().mockReturnValue(of(page([job('job-1', {status: 'completed'})])))},
      sessions: {getSessions},
    });
    fixture.detectChanges();
    component.toggleExpand('job-1');
    await vi.advanceTimersByTimeAsync(30_000);
    expect(getSessions).toHaveBeenCalledTimes(2);
    expect(component.jobDetails()['job-1'].sessions).toEqual([ended]);
  });

  it('keeps unrelated panel data usable when the sessions endpoint is not available', () => {
    const roster = {job_id: 'job-1', count: 0, subagents: []};
    const {fixture, component} = mountLogic({
      api: {getJobSubagents: vi.fn().mockReturnValue(of(roster))},
      sessions: {getSessions: vi.fn().mockReturnValue(throwError(() => ({status: 404})))},
    });
    fixture.detectChanges();
    component.toggleExpand('job-1');
    expect(component.jobDetails()['job-1'].sessions).toBeNull();
    expect(component.jobDetails()['job-1'].subagents).toEqual([]);
    expect(component.jobDetails()['job-1'].error).toBe(false);
  });
});

describe('JobListComponent — server-resolved tree', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  it('has no workspace URL for a job without a repository', () => {
    const {component} = mountLogic();
    for (const repo of [null, undefined, '', '   ']) {
      expect(component.getWorkspaceUrl(job('j1', {repo_name: repo}) as JobSummary)).toBeNull();
    }
  });

  it('builds the workspace URL for a job with a repository', () => {
    const {component} = mountLogic();
    expect(component.getWorkspaceUrl(job('j1', {repo_name: 'my-repo'}) as JobSummary)).toMatch(
      /\/my-repo$/,
    );
    expect(
      component.getWorkspaceUrl(job('j1', {repo_name: 'my-repo', branch_name: 'feat'}) as JobSummary),
    ).toMatch(/\/my-repo\/src\/branch\/feat$/);
  });

  it("links the server's repository URL, which names the installation's owner", () => {
    const {component} = mountLogic();
    const giteaUrl = 'https://srw.example.org/git/srw-admin/job-647db6e7';
    expect(
      component.getWorkspaceUrl(job('j1', {repo_name: 'job-647db6e7', gitea_url: giteaUrl}) as JobSummary),
    ).toBe(giteaUrl);
  });

  describe('the IDE of a sleeping VM', () => {
    const cold = {status: 'ready', requires_activation: true, access_lease_id: 'original-lease'};
    const active = {status: 'active', access_lease_id: 'original-lease', code_server_url: 'https://example.test/ide'};

    /** One click on "Open IDE"; the VM is asleep and the server admits one lease. */
    function clickOpen(activation: Observable<any>, poll: unknown) {
      vi.useFakeTimers();
      const startIdeSession = vi.fn()
        .mockReturnValueOnce(of({status: 'restoring', access_lease_id: 'original-lease'}))
        .mockReturnValue(activation);
      const getIdeSession = vi.fn().mockReturnValue(of(poll));
      const closeVmIdeLease = vi.fn(() => of(void 0));
      const toast = {warning: vi.fn()};
      const {fixture, component} = mountLogic({
        api: {startIdeSession, getIdeSession, closeVmIdeLease} as Partial<ApiService>,
        providers: [{provide: AppToastService, useValue: toast}],
      });
      fixture.detectChanges();
      component.jobs.set([job('vm', {
        status: 'waiting', workspace_lifecycle: {state: 'suspended'},
        workspace_contract: {assigned_backend: 'vm', state: 'waiting'},
      }) as JobSummary]);
      const tab = {
        opener: null, document: {title: '', body: {textContent: ''}},
        location: {href: ''}, close: vi.fn(), closed: false,
      };
      const opened = vi.spyOn(window, 'open').mockReturnValue(tab as unknown as Window);
      component.openIde('vm');
      const done = () => {
        fixture.destroy();
        opened.mockRestore();
        vi.useRealTimers();
      };
      return {component, fixture, opened, startIdeSession, getIdeSession, closeVmIdeLease, toast, tab, done};
    }

    it('completes cold VM IDE startup once on the original lease', async () => {
      const {startIdeSession, getIdeSession, tab, done} = clickOpen(of(active), {status: 'restoring'});
      try {
        await vi.advanceTimersByTimeAsync(360_000);
        expect(tab.close).not.toHaveBeenCalled();
        getIdeSession.mockReturnValue(of(cold));
        await vi.advanceTimersByTimeAsync(9000);
        expect(startIdeSession.mock.calls).toEqual([['vm'], ['vm', 'original-lease']]);
        expect(tab.location.href).toBe('https://example.test/ide');
        expect(tab.close).not.toHaveBeenCalled();
      } finally {
        done();
      }
    });

    it.each(['lost reply', 'closed tab'])('does not replay cold IDE activation after %s', async failure => {
      const activation = new Subject<any>();
      const {startIdeSession, closeVmIdeLease, toast, tab, done} = clickOpen(activation, cold);
      try {
        await vi.advanceTimersByTimeAsync(12_000);
        expect(startIdeSession.mock.calls).toEqual([['vm'], ['vm', 'original-lease']]);
        if (failure === 'closed tab') tab.closed = true;
        activation.next(failure === 'lost reply' ? null : active);
        await vi.advanceTimersByTimeAsync(12_000);
        expect(startIdeSession).toHaveBeenCalledTimes(2);
        expect(tab.location.href).toBe('');
        expect(closeVmIdeLease).toHaveBeenCalledWith('vm', 'original-lease');
        // Whoever closed the tab knows why there is no IDE.
        expect(toast.warning).toHaveBeenCalledTimes(failure === 'lost reply' ? 1 : 0);
      } finally {
        done();
      }
    });

    it('stops waiting after 15 minutes by the clock', async () => {
      const {component, closeVmIdeLease, toast, tab, done} = clickOpen(of(active), {status: 'restoring'});
      try {
        vi.setSystemTime(Date.now() + 15 * 60_000);
        await vi.advanceTimersByTimeAsync(3000);
        expect(tab.close).toHaveBeenCalledTimes(1);
        expect(closeVmIdeLease).toHaveBeenCalledExactlyOnceWith('vm', 'original-lease');
        expect(toast.warning).toHaveBeenCalledExactlyOnceWith(en.jobs.lifecycle.wakeTimedOut);
        expect(component.ideLoadingJobIds().has('vm')).toBe(false);
      } finally {
        done();
      }
    });

    it.each(['leaving the list', 'a second click'])('closes the waiting tab and its lease on %s', async way => {
      const {component, fixture, opened, startIdeSession, closeVmIdeLease, toast, tab, done} =
        clickOpen(of({status: 'restoring', access_lease_id: 'second-lease'}), {status: 'restoring'});
      const second = {...tab, document: {title: '', body: {textContent: ''}}, close: vi.fn()};
      try {
        await vi.advanceTimersByTimeAsync(3000);
        if (way === 'leaving the list') {
          fixture.destroy();
        } else {
          opened.mockReturnValue(second as unknown as Window);
          component.openIde('vm');
        }
        expect(tab.close).toHaveBeenCalledTimes(1);
        expect(closeVmIdeLease).toHaveBeenCalledExactlyOnceWith('vm', 'original-lease');
        expect(toast.warning).not.toHaveBeenCalled();
        if (way === 'a second click') {
          expect(startIdeSession.mock.calls).toEqual([['vm'], ['vm']]);
          expect(second.close).not.toHaveBeenCalled();
          expect(component.ideLoadingJobIds().has('vm')).toBe(true);
        }
      } finally {
        done();
      }
    });
  });

  it('opens a suspended VM IDE from the click and uses the admitted URL', () => {
    const startIdeSession = vi.fn().mockReturnValue(of({
      status: 'active', access_lease_id: 'lease-1',
      code_server_url: 'https://example.test/api/ide/vm/proxy/_vm/lease-1/',
    }));
    const getIdeSession = vi.fn();
    const {fixture, component} = mountLogic({
      api: {startIdeSession, getIdeSession} as Partial<ApiService>,
    });
    fixture.detectChanges();
    const vm = job('vm', {
      status: 'waiting', workspace_lifecycle: {state: 'suspended'},
      workspace_contract: {assigned_backend: 'vm', state: 'waiting'},
    }) as JobSummary;
    component.jobs.set([vm]);
    const tab = {
      opener: null, document: {title: '', body: {textContent: ''}},
      location: {href: ''}, close: vi.fn(), closed: false,
    };
    const opened = vi.spyOn(window, 'open').mockReturnValue(tab as unknown as Window);
    try {
      expect(component.canOpenIde(vm)).toBe(true);
      component.openIde('vm');
      expect(opened).toHaveBeenCalledWith('', '_blank');
      expect(startIdeSession).toHaveBeenCalledWith('vm');
      expect(getIdeSession).not.toHaveBeenCalled();
      expect(tab.location.href).toContain('/api/ide/vm/proxy/_vm/lease-1/');
      expect(tab.close).not.toHaveBeenCalled();
    } finally {
      opened.mockRestore();
    }
  });

  describe('a container job with a lifecycle state', () => {
    const CONTAINER = {assigned_backend: 'sandbox', state: 'waiting'} as JobSummary['workspace_contract'];

    function mountIde() {
      const startIdeSession = vi.fn().mockReturnValue(of({status: 'restoring'}));
      const getIdeSession = vi.fn().mockReturnValue(of({status: 'unavailable', error: 'No workspace to open'}));
      const mounted = mountLogic({api: {startIdeSession, getIdeSession} as Partial<ApiService>});
      mounted.fixture.detectChanges();
      return {...mounted, startIdeSession, getIdeSession};
    }

    it.each(['suspended', 'waking', 'releasing', 'wake_held'] as const)(
      'takes the container IDE path when it is %s, not the VM start',
      state => {
        const {component, startIdeSession, getIdeSession} = mountIde();
        const asleep = job('c', {
          status: 'paused', snapshot_status: 'available',
          workspace_contract: CONTAINER, workspace_lifecycle: {state},
        }) as JobSummary;
        component.jobs.set([asleep]);
        const opened = vi.spyOn(window, 'open').mockReturnValue(null);
        try {
          expect(component.canOpenIde(asleep)).toBe(true);
          component.openIde('c');
          expect(getIdeSession).toHaveBeenCalledWith('c');
          expect(startIdeSession).not.toHaveBeenCalled();
          expect(opened).not.toHaveBeenCalled();
        } finally {
          opened.mockRestore();
        }
      },
    );

    it.each([
      ['active', []],
      ['idle', [{status: 'restoring'}]],
    ] as const)('says that the IDE is a copy and when it goes, until it is dismissed (%s)', (status, before) => {
      const {component, getIdeSession} = mountIde();
      const toasts = TestBed.inject(AppToastService);
      for (const answer of before) getIdeSession.mockReturnValueOnce(of(answer));
      getIdeSession.mockReturnValue(of({
        status, code_server_url: 'u', restore_type: 'k8s_container', expires_at: '2026-12-25T18:04:59+00:00',
      }));
      const opened = vi.spyOn(window, 'open').mockReturnValue(null);
      vi.useFakeTimers();
      try {
        component.openIde('c');
        vi.advanceTimersByTime(60_000);
        expect(opened).toHaveBeenCalledExactlyOnceWith('u', '_blank');
        expect(toasts.toasts()).toHaveLength(1);
        const [{message, tone}] = toasts.toasts();
        expect(tone).toBe('info');
        expect(message).toMatch(/changes here are not saved, and the copy is deleted by Dec 25, 2026, .+ at the latest\./);
      } finally {
        vi.useRealTimers();
        opened.mockRestore();
      }
    });

    it('has no note for the IDE of the job\'s own workspace', () => {
      const {component, getIdeSession} = mountIde();
      getIdeSession.mockReturnValue(of({status: 'active', source: 'live_workspace', code_server_url: 'u'}));
      const opened = vi.spyOn(window, 'open').mockReturnValue(null);
      try {
        component.openIde('c');
        expect(opened).toHaveBeenCalledExactlyOnceWith('u', '_blank');
        expect(TestBed.inject(AppToastService).toasts()).toHaveLength(0);
      } finally {
        opened.mockRestore();
      }
    });

    describe('while the IDE is being prepared', () => {
      beforeEach(() => vi.useFakeTimers());
      afterEach(() => vi.useRealTimers());

      function opening(...answers: {status: string; snapshot_type?: string; code_server_url?: string}[]) {
        const mounted = mountIde();
        const toast = vi.spyOn(TestBed.inject(AppToastService), 'warning');
        for (const answer of answers) mounted.getIdeSession.mockReturnValueOnce(of(answer));
        mounted.getIdeSession.mockReturnValue(of(answers.at(-1)));
        mounted.component.openIde('c');
        return {...mounted, toast};
      }

      /** The job's own workspace is saved and its Pod gone. */
      const ASLEEP = {status: 'available', snapshot_type: 'workspace'};

      it.each(['vm', 'pod', 'gitea'])(
        'keeps waiting while a new IDE Pod is not there yet (%s), then opens it',
        snapshot_type => {
          // After an expired IDE session the server answers `available`, with
          // the source it restores from, until the new Pod exists.
          const starting = {status: 'available', snapshot_type};
          const {component, startIdeSession, toast} = opening(
            starting, starting, starting, starting, {status: 'active', code_server_url: 'u'},
          );
          const opened = vi.spyOn(window, 'open').mockReturnValue(null);
          try {
            vi.advanceTimersByTime(9000);
            expect(component.ideLoadingJobIds().has('c')).toBe(true);
            vi.advanceTimersByTime(3000);
            expect(opened).toHaveBeenCalledExactlyOnceWith('u', '_blank');
            expect(startIdeSession).toHaveBeenCalledExactlyOnceWith('c');
            expect(toast).not.toHaveBeenCalled();
          } finally {
            opened.mockRestore();
          }
        },
      );

      it('stops asking after 100 polls and says so', () => {
        const {component, getIdeSession, toast} = opening({status: 'restoring'});
        vi.advanceTimersByTime(100 * 3000);
        expect(getIdeSession).toHaveBeenCalledTimes(101);
        expect(component.ideLoadingJobIds().has('c')).toBe(true);

        vi.advanceTimersByTime(3000);
        expect(component.ideLoadingJobIds().has('c')).toBe(false);
        expect(toast).toHaveBeenCalledExactlyOnceWith(en.jobs.lifecycle.wakeTimedOut);
        vi.advanceTimersByTime(60_000);
        expect(getIdeSession).toHaveBeenCalledTimes(101);
      });

      it('starts the IDE once more when the workspace fell asleep meanwhile, then gives up', () => {
        const {component, startIdeSession, getIdeSession, toast} = opening(
          {status: 'restoring'}, ASLEEP, {status: 'restoring'}, ASLEEP,
        );
        vi.advanceTimersByTime(3000);
        expect(startIdeSession).toHaveBeenCalledExactlyOnceWith('c');
        expect(component.ideLoadingJobIds().has('c')).toBe(true);
        expect(toast).not.toHaveBeenCalled();

        vi.advanceTimersByTime(6000);
        expect(startIdeSession).toHaveBeenCalledTimes(1);
        expect(component.ideLoadingJobIds().has('c')).toBe(false);
        expect(toast).toHaveBeenCalledExactlyOnceWith(en.jobs.lifecycle.wakeTimedOut);
        vi.advanceTimersByTime(60_000);
        expect(getIdeSession).toHaveBeenCalledTimes(4);
      });
    });

    it('offers the IDE exactly when the same job without the state would', () => {
      const {component} = mountIde();
      const variants: Partial<JobSummary>[] = [
        {status: 'paused', snapshot_status: null, repo_name: null},
        {status: 'paused', snapshot_status: 'available', repo_name: null},
        {status: 'queued', snapshot_status: 'capturing', repo_name: 'job-c'},
        {status: 'processing', snapshot_status: null, repo_name: null},
      ];
      for (const variant of variants) {
        const without = job('c', {...variant, workspace_contract: CONTAINER}) as JobSummary;
        const asleep = {...without, workspace_lifecycle: {state: 'suspended'}} as JobSummary;
        expect(component.canOpenIde(asleep)).toBe(component.canOpenIde(without));
      }
      expect(component.canOpenIde(job('c', {
        status: 'paused', repo_name: null, workspace_contract: CONTAINER, workspace_lifecycle: {state: 'suspended'},
      }) as JobSummary)).toBe(false);
    });

    it('without a lifecycle state opens the IDE as before', () => {
      const {component, startIdeSession, getIdeSession} = mountIde();
      const plain = job('c', {
        status: 'paused', snapshot_status: 'available', workspace_contract: CONTAINER, workspace_lifecycle: null,
      }) as JobSummary;
      component.jobs.set([plain]);
      const opened = vi.spyOn(window, 'open').mockReturnValue(null);
      try {
        expect(component.canOpenIde(plain)).toBe(true);
        component.openIde('c');
        expect(getIdeSession).toHaveBeenCalledWith('c');
        expect(startIdeSession).not.toHaveBeenCalled();
        expect(opened).not.toHaveBeenCalled();
      } finally {
        opened.mockRestore();
      }
    });
  });

  it('keeps blocked/undelivered distinct from cancellation and non-actionable', () => {
    const {fixture, component} = mountLogic();
    fixture.detectChanges();
    const blocked = job('blocked-1', {
      status: 'cancelled',
      completion_outcome_kind: 'blocked_undelivered',
    }) as JobSummary;

    expect(component.effectiveJobStatus(blocked)).toBe('blocked_undelivered');
    expect(component.isBlockedUndelivered(blocked)).toBe(true);
    expect(component.jobStatusTone(component.effectiveJobStatus(blocked))).toBe('warning');
    expect(en.jobs.status.blocked_undelivered).toBe('Blocked / undelivered');
  });

  it('does not send stale Resume after creation advice becomes non-resumable', () => {
    const {fixture, component, api} = mountLogic();
    fixture.detectChanges();
    component.jobs.set([job('creation-job', {
      status: 'paused', vm_creation: {
        request_id: 'creation-id', state: 'reconciling', stage: 'creation',
        reason_code: 'capacity_wait', message: 'Waiting for VM capacity.', resumable: false,
      },
    }) as JobSummary]);
    component.resumeJob('creation-job');
    expect(api.resumeJob).not.toHaveBeenCalled();
    component.jobs.update(rows => rows.map(row => ({...row, vm_creation: {...row.vm_creation!, resumable: true}})));
    component.resumeJob('creation-job');
    expect(api.resumeJob).toHaveBeenCalledWith('creation-job', undefined, undefined, expect.anything());
  });

  it('asks before a Resume that gives up files that are not saved, and sends it once', () => {
    const {fixture, component, api} = mountLogic();
    fixture.detectChanges();
    component.jobs.set([job('kept', {status: 'failed'}) as JobSummary]);
    const resume = vi.mocked(api.resumeJob);
    resume.mockImplementation((_id, _feedback, _agent, options) => {
      options?.unsaved?.();
      return of(options?.discard ? {status: 'queued', job_id: 'kept', agent_id: ''} : null);
    });

    component.resumeJob('kept');
    expect(component.unsavedResumeJobId()).toBe('kept');
    expect(resume.mock.calls[0][3]?.discard).toBeUndefined();

    component.resumeWithoutUnsavedFiles();
    component.resumeWithoutUnsavedFiles();
    expect(resume).toHaveBeenCalledTimes(2);
    expect(resume).toHaveBeenLastCalledWith('kept', undefined, undefined, {discard: true});
    expect(component.unsavedResumeJobId()).toBeNull();
  });

  it('reads the jobs again after every Resume, refused or not', () => {
    const {fixture, component, api} = mountLogic();
    fixture.detectChanges();
    component.jobs.set([job('stuck', {status: 'cancelled'}) as JobSummary]);
    const refresh = vi.spyOn(component, 'refresh');
    vi.mocked(api.resumeJob).mockReturnValue(of(null));
    component.resumeJob('stuck');
    expect(refresh).toHaveBeenCalledTimes(1);
  });

  it('routes paused workspace recovery through Retry and keeps Cancel available', () => {
    const retryWorkspaceRecovery = vi
      .fn()
      .mockReturnValue(of({status: 'recovering_workspace'}));
    const resumeJob = vi.fn().mockReturnValue(of({status: 'resumed'}));
    const cancelJob = vi.fn().mockReturnValue(of({status: 'cancelled'}));
    const recovering = job('recovery-owner', {
      status: 'paused',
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
      },
    }) as JobSummary;
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([recovering]))),
        retryWorkspaceRecovery,
        resumeJob,
        cancelJob,
      } as Partial<ApiService>,
    });
    fixture.detectChanges();

    expect(component.effectiveJobStatus(recovering)).toBe('recovery_paused');
    component.retryWorkspaceRecovery(recovering);
    component.cancelJob(recovering.id);

    expect(retryWorkspaceRecovery).toHaveBeenCalledWith(
      recovering.id,
      recovering.workspace_recovery?.operation_id,
      expect.any(String),
    );
    expect(cancelJob).toHaveBeenCalledWith(recovering.id);
    expect(resumeJob).not.toHaveBeenCalled();
    expect(en.jobs.action.retryRecovery).toBe('Retry recovery');
    expect(en.jobs.action.cancel).toBe('Cancel');
  });

  it('does not offer recovery retry for a shared child participant', () => {
    const retryWorkspaceRecovery = vi.fn().mockReturnValue(of(null));
    const child = job('recovery-child', {
      is_display_root: false,
      display_root_id: 'recovery-owner',
      status: 'paused',
      workspace_recovery: {
        operation_id: '22222222-bbbb-4222-8222-222222222222',
        state: 'paused_attention',
        reason_code: 'prior_runtime_unfenced',
        message: 'Previous workspace execution could not be proven stopped.',
        started_at: '2026-09-16T08:00:00Z',
        deadline_at: '2026-09-16T08:15:00Z',
        next_check_at: null,
        retryable: false,
        cleanup_pending: true,
      },
    }) as JobSummary;
    const {fixture, component} = mountLogic({
      api: {retryWorkspaceRecovery} as Partial<ApiService>,
    });
    fixture.detectChanges();

    component.retryWorkspaceRecovery(child);

    expect(retryWorkspaceRecovery).not.toHaveBeenCalled();
  });

  it('replays one recovery request id until read-back shows a successor', () => {
    const randomUUID = vi
      .spyOn(crypto, 'randomUUID')
      .mockReturnValueOnce('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa')
      .mockReturnValueOnce('bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb');
    const paused = job('recovery-owner', {
      status: 'paused',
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
      },
    }) as JobSummary;
    const successor = job('recovery-owner', {
      ...paused,
      workspace_recovery: {
        ...paused.workspace_recovery!,
        operation_id: '33333333-cccc-4333-8333-333333333333',
      },
    }) as JobSummary;
    const getJobsPage = vi
      .fn()
      .mockReturnValueOnce(of(page([paused])))
      .mockReturnValueOnce(of(page([paused])))
      .mockReturnValueOnce(of(page([successor])))
      .mockReturnValue(of(page([successor])));
    const retryWorkspaceRecovery = vi.fn().mockReturnValue(of(null));
    const {fixture, component} = mountLogic({
      api: {getJobsPage, retryWorkspaceRecovery} as Partial<ApiService>,
    });
    fixture.detectChanges();

    component.retryWorkspaceRecovery(component.jobs()[0]);
    component.retryWorkspaceRecovery(component.jobs()[0]);
    component.retryWorkspaceRecovery(component.jobs()[0]);

    expect(retryWorkspaceRecovery.mock.calls).toEqual([
      [
        'recovery-owner',
        '22222222-bbbb-4222-8222-222222222222',
        'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa',
      ],
      [
        'recovery-owner',
        '22222222-bbbb-4222-8222-222222222222',
        'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa',
      ],
      [
        'recovery-owner',
        '33333333-cccc-4333-8333-333333333333',
        'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb',
      ],
    ]);
    expect(getJobsPage).toHaveBeenCalledTimes(4);
    randomUUID.mockRestore();
  });

  it('renders each display root once, with children only when expanded', () => {
    const rows = [
      job('root-1'),
      job('kid-a', {is_display_root: false, display_root_id: 'root-1', parent_job_id: 'root-1'}),
      job('kid-b', {is_display_root: false, display_root_id: 'root-1', parent_job_id: 'root-1'}),
      job('root-2'),
    ];
    const {fixture, component} = mountLogic({
      api: {getJobsPage: vi.fn().mockReturnValue(of(page(rows)))} as Partial<ApiService>,
    });
    fixture.detectChanges();

    expect(component.displayRows().map((row) => row.job.id)).toEqual(['root-1', 'root-2']);
    expect(component.displayRows()[0].hasChildren).toBe(true);

    component.toggleExpand('root-1');
    // Expanding now yields the detail panel first, then the children still
    // nested under it — one gesture, one expansion, both meanings. The panel
    // shares the root's job id, which is why the @for tracks kind + id.
    expect(component.displayRows().map((row) => `${row.kind}:${row.job.id}`)).toEqual([
      'job:root-1',
      'detail:root-1',
      'job:kid-a',
      'job:kid-b',
      'job:root-2',
    ]);
  });

  it('loads panel data once per job and never again on re-expand', () => {
    const getJob = vi.fn().mockReturnValue(of(null));
    const getJobUsage = vi.fn().mockReturnValue(of(null));
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')]))),
        getJob,
        getJobUsage,
      } as Partial<ApiService>,
    });
    fixture.detectChanges();

    component.toggleExpand('root-1');
    component.toggleExpand('root-1'); // collapse
    component.toggleExpand('root-1'); // re-expand — must be free

    expect(getJob).toHaveBeenCalledTimes(1);
    expect(getJobUsage).toHaveBeenCalledTimes(1);
  });

  it('opens the panel when the row itself is clicked, not just the chevron', () => {
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')]))),
      } as Partial<ApiService>,
    });
    fixture.detectChanges();

    component.onRowClick('root-1');
    expect(component.isExpanded('root-1')).toBe(true);
    expect(component.selectedJobId()).toBe('root-1');

    component.onRowClick('root-1');
    expect(component.isExpanded('root-1')).toBe(false);
  });

  it('does not toggle when the click ended a text selection', () => {
    // The job id lives in the row and gets copied constantly. Selecting it must
    // not collapse the panel out from under the cursor.
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')]))),
      } as Partial<ApiService>,
    });
    fixture.detectChanges();

    const selection = {
      isCollapsed: false,
      toString: () => 'root-1',
    } as unknown as Selection;
    const spy = vi.spyOn(window, 'getSelection').mockReturnValue(selection);
    try {
      component.onRowClick('root-1', new MouseEvent('click'));
      expect(component.isExpanded('root-1')).toBe(false);
      // Selection still counts as picking the row out, just not as expanding it.
      expect(component.selectedJobId()).toBe('root-1');
    } finally {
      spy.mockRestore();
    }
  });

  it('fetches the subtree figure only when asked, and only once', () => {
    // Most jobs are leaves, so a subtree call made eagerly would usually return
    // the number already on screen. It is worth an extra request only when
    // someone actually reaches for it — a tree can be many times its root.
    const getJobUsage = vi.fn().mockReturnValue(of(null));
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')]))),
        getJobUsage,
      } as Partial<ApiService>,
    });
    fixture.detectChanges();

    component.toggleExpand('root-1');
    expect(getJobUsage).toHaveBeenCalledTimes(1);
    expect(getJobUsage).toHaveBeenLastCalledWith('root-1');

    component.loadSubtreeUsage('root-1');
    expect(getJobUsage).toHaveBeenCalledTimes(2);
    expect(getJobUsage).toHaveBeenLastCalledWith('root-1', true);

    // A null result means the call failed; asking again on every click would
    // hammer it, so the loaded flag has to stop that.
    component.loadSubtreeUsage('root-1');
    expect(getJobUsage).toHaveBeenCalledTimes(2);
  });

  it('does not request a subtree for a job whose panel was never opened', () => {
    const getJobUsage = vi.fn().mockReturnValue(of(null));
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')]))),
        getJobUsage,
      } as Partial<ApiService>,
    });
    fixture.detectChanges();

    component.loadSubtreeUsage('root-1');
    expect(getJobUsage).not.toHaveBeenCalled();
  });

  it('keeps the own-scope figure when the subtree loads', () => {
    // Two independent figures, not one that overwrites the other — switching
    // scope back must not refetch or show the wrong number.
    const own = {job_count: 1, state: 'measured'} as never;
    const subtree = {job_count: 3, state: 'measured'} as never;
    const getJobUsage = vi
      .fn()
      .mockReturnValueOnce(of(own))
      .mockReturnValueOnce(of(subtree));
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')]))),
        getJobUsage,
      } as Partial<ApiService>,
    });
    fixture.detectChanges();

    component.toggleExpand('root-1');
    component.loadSubtreeUsage('root-1');

    const state = component.jobDetails()['root-1'];
    expect(state.usage).toBe(own);
    expect(state.usageSubtree).toBe(subtree);
    expect(state.loadingSubtree).toBe(false);
  });

  it('refreshes an open panel — cost must not stay frozen at first-open', () => {
    // The cache lives for the whole view, so before this an explicit Refresh
    // reloaded the rows underneath an open panel while its tokens and cost
    // stayed at whatever they were when it was first expanded.
    const getJob = vi.fn().mockReturnValue(of(null));
    const getJobUsage = vi.fn().mockReturnValue(of(null));
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')]))),
        getJob,
        getJobUsage,
      } as Partial<ApiService>,
    });
    fixture.detectChanges();

    component.toggleExpand('root-1');
    expect(getJobUsage).toHaveBeenCalledTimes(1);

    component.refresh();
    expect(getJobUsage).toHaveBeenCalledTimes(2);
    expect(getJob).toHaveBeenCalledTimes(2);
  });

  it('keeps the subtree scope loaded across a refresh', () => {
    // Dropping the reader back to own-spend on refresh would be its own lie —
    // the two figures differ by more than 10x on a real tree.
    const getJobUsage = vi.fn().mockReturnValue(of(null));
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')]))),
        getJobUsage,
      } as Partial<ApiService>,
    });
    fixture.detectChanges();

    component.toggleExpand('root-1');
    component.loadSubtreeUsage('root-1');
    expect(getJobUsage).toHaveBeenCalledTimes(2);

    component.refresh();
    // own + subtree again, not own alone.
    expect(getJobUsage).toHaveBeenCalledTimes(4);
    expect(getJobUsage).toHaveBeenLastCalledWith('root-1', true);
  });

  it('keeps the subtree figure on screen while a refresh re-asks for it', () => {
    const subtree = {job_count: 3, state: 'measured'} as never;
    const pendingSubtree = new Subject<never>();
    const getJobUsage = vi
      .fn()
      .mockImplementation((_id: string, includeSubtree?: boolean) =>
        includeSubtree ? pendingSubtree : of(null),
      )
      .mockReturnValueOnce(of(null))
      .mockReturnValueOnce(of(subtree));
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')]))),
        getJobUsage,
      } as Partial<ApiService>,
    });
    fixture.detectChanges();

    component.toggleExpand('root-1');
    component.loadSubtreeUsage('root-1');
    component.refresh();
    let state = component.jobDetails()['root-1'];
    expect(state.loadingSubtree).toBe(false);
    expect(state.usageSubtree).toBe(subtree);

    pendingSubtree.next(null as never);
    pendingSubtree.complete();
    state = component.jobDetails()['root-1'];
    expect(state.usageSubtree).toBe(subtree);
    expect(state.subtreeAttempted).toBe(true);
  });

  it('refreshes nothing when no panel is open', () => {
    const getJob = vi.fn().mockReturnValue(of(null));
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')]))),
        getJob,
      } as Partial<ApiService>,
    });
    fixture.detectChanges();

    component.refresh();
    expect(getJob).not.toHaveBeenCalled();
  });

  it('expands a row that has no children at all', () => {
    // The chevron used to appear only on parents. Details are worth reading on
    // a leaf job too, so every row now carries the gesture.
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('lonely')]))),
      } as Partial<ApiService>,
    });
    fixture.detectChanges();

    expect(component.displayRows()[0].hasChildren).toBe(false);
    component.toggleExpand('lonely');
    expect(component.displayRows().map((row) => row.kind)).toEqual(['job', 'detail']);
  });

  it('counts display roots, not rows — the page size is expressed in roots', () => {
    const rows = [
      job('root-1'),
      job('kid-a', {is_display_root: false, display_root_id: 'root-1'}),
      job('root-2'),
    ];
    const {fixture, component} = mountLogic({
      api: {getJobsPage: vi.fn().mockReturnValue(of(page(rows)))} as Partial<ApiService>,
    });
    fixture.detectChanges();

    expect(component.rootCount()).toBe(2);
    expect(component.getChildCount('root-1')).toBe(1);
  });

  /**
   * The subjob roster.
   *
   * A parent parked in `waiting` is blocked on a child, but the default origin
   * filter (`user`, `session`) excludes every subjob from the matched set, so
   * the row rides along with no children and reads as stalled work. The panel
   * asks the server for the real tree instead; these pin the wiring that makes
   * that possible and the escape hatch back to real rows.
   */

  it('fetches the roster with the rest of the panel, not lazily', () => {
    // Unlike the subtree COST figure, which is lazy because most jobs are
    // leaves and its answer usually repeats what is already shown. The roster
    // is the opposite: the reader cannot know to ask for it.
    const getJobSubjobs = vi.fn().mockReturnValue(of(null));
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')]))),
        getJobSubjobs,
      } as Partial<ApiService>,
    });
    fixture.detectChanges();

    component.toggleExpand('root-1');

    expect(getJobSubjobs).toHaveBeenCalledTimes(1);
    expect(getJobSubjobs).toHaveBeenCalledWith('root-1');
  });

  it('fetches and unwraps subagents with the rest of the panel', () => {
    const roster = {
      job_id: 'root-1',
      count: 1,
      subagents: [{thread_id: 'thread-a', handle: 'tester-7f3a', status: 'running'}],
    };
    const getJobSubagents = vi.fn().mockReturnValue(of(roster));
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')]))),
        getJobSubagents,
      } as Partial<ApiService>,
    });
    fixture.detectChanges();

    component.toggleExpand('root-1');

    expect(getJobSubagents).toHaveBeenCalledWith('root-1');
    expect(component.jobDetails()['root-1'].subagents).toEqual(roster.subagents);
  });

  it('unwraps the roster envelope into the panel state', () => {
    const roster = {
      job_id: 'root-1',
      count: 1,
      subjobs: [{id: 'kid-a', status: 'processing', config_name: 'scholar'}],
    };
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')]))),
        getJobSubjobs: vi.fn().mockReturnValue(of(roster)),
      } as Partial<ApiService>,
    });
    fixture.detectChanges();

    component.toggleExpand('root-1');

    expect(component.jobDetails()['root-1'].subjobs).toEqual(roster.subjobs);
  });

  it('keeps the panel alive when only the roster call fails', () => {
    // Each source degrades to null independently; `error` is reserved for a
    // total failure, so a missing roster must not blank out the cost figures.
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')]))),
        getJob: vi.fn().mockReturnValue(of({id: 'root-1'})),
        getJobSubjobs: vi.fn().mockReturnValue(of(null)),
      } as Partial<ApiService>,
    });
    fixture.detectChanges();

    component.toggleExpand('root-1');

    const state = component.jobDetails()['root-1'];
    expect(state.error).toBe(false);
    expect(state.subjobs).toBeNull();
  });

  it('adds subjob to the origin filter when asked to show hidden rows', () => {
    const {fixture, component, navigate} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')]))),
      } as Partial<ApiService>,
    });
    fixture.detectChanges();
    navigate.mockClear();

    component.revealSubjobRows();

    const extras = navigate.mock.calls[0][1];
    expect(extras.queryParams.origin).toEqual(['user', 'session', 'subjob']);
  });

  it('widens the filter rather than clearing it', () => {
    // The reader asked to see subjobs, not to also unhide automation, loop,
    // officer and bench work. Clearing would be a much larger change than the
    // one the button offers.
    const {fixture, component, navigate} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')]))),
      } as Partial<ApiService>,
    });
    fixture.detectChanges();
    navigate.mockClear();

    component.revealSubjobRows();

    expect(navigate.mock.calls[0][1].queryParams.origin).not.toBe('all');
  });

  it('does not touch an origin filter that already shows everything', () => {
    // An empty origin list is the "every origin" sentinel; appending `subjob`
    // to it would NARROW the view to three origins while the reader was asking
    // to see more.
    const params = new BehaviorSubject(paramMap({origin: 'all'}));
    const {fixture, component, navigate} = mountLogic({
      api: {getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')])))} as Partial<ApiService>,
      params,
    });
    fixture.detectChanges();
    navigate.mockClear();

    component.revealSubjobRows();

    expect(navigate).not.toHaveBeenCalled();
  });

  it('does not re-add subjob when it is already in the filter', () => {
    const params = new BehaviorSubject(paramMap({origin: ['user', 'subjob']}));
    const {fixture, component, navigate} = mountLogic({
      api: {getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')])))} as Partial<ApiService>,
      params,
    });
    fixture.detectChanges();
    navigate.mockClear();

    component.revealSubjobRows();

    expect(navigate).not.toHaveBeenCalled();
  });

  it('opens a roster subjob that is also on screen, expanding its panel', () => {
    const rows = [
      job('root-1'),
      job('kid-a', {is_display_root: false, display_root_id: 'root-1'}),
    ];
    const {fixture, component} = mountLogic({
      api: {getJobsPage: vi.fn().mockReturnValue(of(page(rows)))} as Partial<ApiService>,
    });
    fixture.detectChanges();

    component.openSubjob('kid-a');

    expect(component.selectedJobId()).toBe('kid-a');
    expect(component.isExpanded('kid-a')).toBe(true);
  });

  it.each(['app-button', 'app-menu-item'])('"Open in Workbench" (%s) opens the workbench at that job', async (tag) => {
    const {fixture, navigate} = mountLogic({
      rendered: true,
      api: {getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')])))} as Partial<ApiService>,
    });
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 0));
    fixture.detectChanges();
    navigate.mockClear();

    const open = [...(fixture.nativeElement as HTMLElement).querySelectorAll(tag)]
      .find((item) => item.textContent?.includes('jobs.action.view'))!;
    open.dispatchEvent(new CustomEvent(tag === 'app-button' ? 'clicked' : 'activated'));

    expect(navigate).toHaveBeenCalledWith(['/workbench'], {queryParams: {job: 'root-1'}});
  });

  it('selects a roster subjob that is not on screen without inventing a row', () => {
    // The common case: the roster lists a child the filter is hiding, so there
    // is nothing in the list to expand. Selecting it must still work rather
    // than throwing or leaving a phantom expanded id behind.
    const {fixture, component, navigate} = mountLogic({
      api: {getJobsPage: vi.fn().mockReturnValue(of(page([job('root-1')])))} as Partial<ApiService>,
    });
    fixture.detectChanges();
    navigate.mockClear();

    component.openSubjob('hidden-kid');

    expect(navigate).not.toHaveBeenCalled();
    expect(component.selectedJobId()).toBe('hidden-kid');
    expect(component.isExpanded('hidden-kid')).toBe(false);
  });

  it('reports the FILTERED child count, so the expander cannot overpromise', () => {
    // The server sent one child because the filter excluded the sibling.
    const rows = [
      job('root-1'),
      job('kid-a', {is_display_root: false, display_root_id: 'root-1'}),
    ];
    const {fixture, component} = mountLogic({
      api: {getJobsPage: vi.fn().mockReturnValue(of(page(rows)))} as Partial<ApiService>,
    });
    fixture.detectChanges();
    expect(component.getChildCount('root-1')).toBe(1);
  });

  it('treats a row with no tree fields as a root, so an older server still renders', () => {
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([{id: 'a'} as Partial<JobSummary>]))),
      } as Partial<ApiService>,
    });
    fixture.detectChanges();
    expect(component.displayRows().map((row) => row.job.id)).toEqual(['a']);
  });

  it('names the workspace kind in the line and keeps requested, assigned and in use for the hover', async () => {
    const workspaceJob = job('vm-job', {
      workspace_contract: {
        requested_backend: 'vm',
        assigned_backend: 'vm',
        effective_backend: null,
        state: 'mismatch',
        failure: 'sandbox_ready_for_vm_assignment',
        stale_backend: 'sandbox',
      },
    }) as JobSummary;
    const {fixture, component} = mountLogic();
    fixture.detectChanges();
    await fixture.whenStable();
    fixture.detectChanges();

    expect(component.workspaceContractSummary(workspaceJob)).toBe(
      'Workspace: VM · a different one is running',
    );
    expect(component.workspaceContractTitle(workspaceJob)).toBe(
      'Requested: VM · assigned: VM · in use: none\n' +
        'Workspace state: mismatch · detail: sandbox_ready_for_vm_assignment',
    );
    expect(component.workspaceContractSummary(workspaceJob)).not.toContain('ssh');
  });

  it('says the product name of every workspace kind, never the backend id', () => {
    const {fixture, component} = mountLogic();
    fixture.detectChanges();
    const line = (backend: 'sandbox' | 'vm' | 'virtual' | 'none') =>
      component.workspaceContractSummary(job(backend, {
        status: 'processing',
        workspace_contract: {
          requested_backend: null, assigned_backend: backend,
          effective_backend: backend, state: 'ready',
        },
      }) as JobSummary);

    expect(line('sandbox')).toBe('Workspace: Container');
    expect(line('vm')).toBe('Workspace: VM');
    expect(line('virtual')).toBe('Workspace: Virtual');
    expect(line('none')).toBe('Workspace: No workspace');
    // The demo row: nothing requested, a Container assigned and running.
    const running = job('running', {
      status: 'processing',
      workspace_contract: {
        requested_backend: null, assigned_backend: 'sandbox',
        effective_backend: 'sandbox', state: 'ready',
      },
    }) as JobSummary;
    expect(component.workspaceContractWarns(running)).toBe(false);
    expect(component.workspaceContractTitle(running)).toBe(
      'Requested: default · assigned: Container · in use: Container\n' +
        'Workspace state: ready · detail: none',
    );
    // A job that never dispatched has only what it asked for.
    expect(component.workspaceContractSummary(job('asked', {
      status: 'created',
      workspace_contract: {requested_backend: 'vm', state: 'waiting'},
    }) as JobSummary)).toBe('Workspace: VM · not ready');
    // A backend id the Cockpit does not know is shown as it is.
    expect(component.workspaceContractSummary(job('new-kind', {
      status: 'processing',
      workspace_contract: {
        assigned_backend: 'pod' as never, effective_backend: 'pod' as never, state: 'ready',
      },
    }) as JobSummary)).toBe('Workspace: pod');
  });

  it('describes a terminal VM without a runtime without claiming cleanup finished', () => {
    const {fixture, component} = mountLogic();
    fixture.detectChanges();
    const missingRuntime = {
      requested_backend: 'vm' as const,
      assigned_backend: 'vm' as const,
      effective_backend: null,
      state: 'waiting',
      failure: 'vm_runtime_not_ready',
    };
    const disposed = job('disposed', {
      status: 'cancelled', workspace_contract: missingRuntime,
    }) as JobSummary;
    const cleanupHeld = job('held', {
      status: 'cancelled', workspace_contract: missingRuntime,
      vm_creation: {
        request_id: 'd4c87f23-fa0b-4d5a-93dc-2a37b2e4a6a9',
        stage: 'creation', state: 'cancel_requested', reason_code: 'job_cancelled',
        message: 'Waiting for VM creation cancellation to be reconciled.',
        resumable: false,
      },
    }) as JobSummary;

    const contract = 'Requested: VM · assigned: VM · in use: none\n';
    expect(component.workspaceContractTitle(disposed)).toBe(contract + 'VM workspace unavailable');
    for (const status of ['completed', 'failed']) {
      expect(component.workspaceContractTitle(job(status, {
        status, workspace_contract: missingRuntime,
      }) as JobSummary)).toBe(contract + 'VM workspace unavailable');
    }
    expect(component.workspaceContractTitle(job('blocked', {
      status: 'cancelled', completion_outcome_kind: 'blocked_undelivered',
      workspace_contract: missingRuntime,
    }) as JobSummary)).toBe(contract + 'VM workspace unavailable');
    expect(component.workspaceContractTitle(cleanupHeld)).toBe(
      contract + 'VM workspace unavailable · Waiting for VM creation cancellation to be reconciled.',
    );
    expect(component.workspaceContractSummary(disposed)).toBe('Workspace: VM');
    expect(component.workspaceContractWarns(disposed)).toBe(false);
    // A creation record still pending keeps the note and the warning.
    expect(component.workspaceContractSummary(cleanupHeld)).toBe('Workspace: VM · not ready');
    expect(component.workspaceContractWarns(cleanupHeld)).toBe(true);
  });

  it('says nothing but the kind once a stopped job released its sandbox', () => {
    const {fixture, component} = mountLogic();
    fixture.detectChanges();
    const released = {
      requested_backend: null,
      assigned_backend: 'sandbox' as const,
      effective_backend: null,
      state: 'waiting',
      failure: 'sandbox_runtime_not_ready',
    };

    for (const status of ['completed', 'pending_review', 'failed', 'cancelled']) {
      const stopped = job(status, {status, workspace_contract: released}) as JobSummary;
      expect(component.workspaceContractSummary(stopped)).toBe('Workspace: Container');
      expect(component.workspaceContractWarns(stopped)).toBe(false);
      // The hover still says nothing is in use and what the runtime reports.
      expect(component.workspaceContractTitle(stopped)).toBe(
        'Requested: default · assigned: Container · in use: none\n' +
          'Workspace state: waiting · detail: sandbox_runtime_not_ready',
      );
    }
    for (const status of ['processing', 'paused', 'created']) {
      const live = job(status, {status, workspace_contract: released}) as JobSummary;
      expect(component.workspaceContractSummary(live)).toBe('Workspace: Container · not ready');
      expect(component.workspaceContractWarns(live)).toBe(true);
    }
    const recovering = job('recovering', {
      status: 'cancelled', workspace_contract: released,
      workspace_recovery: {
        operation_id: '22222222-bbbb-4222-8222-222222222222',
        state: 'recovering', reason_code: 'prior_runtime_unfenced',
        message: 'Workspace recovery is running.',
        started_at: '2026-09-16T08:00:00Z',
        deadline_at: '2026-09-16T08:15:00Z',
        next_check_at: null, retryable: false, cleanup_pending: true,
      },
    }) as JobSummary;
    expect(component.workspaceContractSummary(recovering)).toBe('Workspace: Container · not ready');
    expect(component.workspaceContractWarns(recovering)).toBe(true);
    const failedProvisioning = job('failed-provisioning', {
      status: 'failed',
      workspace_contract: {...released, state: 'failed', failure: 'sandbox_provisioning_failed'},
    }) as JobSummary;
    expect(component.workspaceContractSummary(failedProvisioning)).toBe('Workspace: Container · failed');
    expect(component.workspaceContractWarns(failedProvisioning)).toBe(true);
  });

  it('keeps active waits and terminal retained runtimes in their existing workspace states', () => {
    const {fixture, component} = mountLogic();
    fixture.detectChanges();
    const waiting = {
      requested_backend: 'vm' as const,
      assigned_backend: 'vm' as const,
      effective_backend: null,
      state: 'waiting',
      failure: 'vm_runtime_not_ready',
    };

    const vmContract = 'Requested: VM · assigned: VM · in use: none\n';
    for (const status of ['processing', 'paused', 'pending_review']) {
      expect(component.workspaceContractTitle(job(status, {
        status, workspace_contract: waiting,
      }) as JobSummary)).toBe(vmContract + 'Workspace state: waiting · detail: vm_runtime_not_ready');
    }
    expect(component.workspaceContractTitle(job('capacity', {
      status: 'paused', workspace_contract: waiting,
      vm_creation: {
        request_id: 'd4c87f23-fa0b-4d5a-93dc-2a37b2e4a6a9',
        stage: 'creation', state: 'reconciling', reason_code: 'capacity_wait',
        message: 'Waiting for VM capacity.', resumable: false,
      },
    }) as JobSummary)).toBe(vmContract + 'Workspace state: waiting · detail: vm_runtime_not_ready');
    expect(component.workspaceContractTitle(job('retained', {
      status: 'completed',
      workspace_contract: {...waiting, state: 'ready', failure: null, effective_backend: 'vm'},
    }) as JobSummary)).toBe(
      'Requested: VM · assigned: VM · in use: VM\nWorkspace state: ready · detail: none',
    );
    expect(component.workspaceContractTitle(job('recovering', {
      status: 'cancelled', workspace_contract: waiting,
      workspace_recovery: {
        operation_id: '22222222-bbbb-4222-8222-222222222222',
        state: 'recovering', reason_code: 'prior_runtime_unfenced',
        message: 'Workspace recovery is running.',
        started_at: '2026-09-16T08:00:00Z',
        deadline_at: '2026-09-16T08:15:00Z',
        next_check_at: null, retryable: false, cleanup_pending: true,
      },
    }) as JobSummary)).toBe(vmContract + 'Workspace state: waiting · detail: vm_runtime_not_ready');
    expect(component.workspaceContractTitle(job('sandbox', {
      status: 'cancelled',
      workspace_contract: {...waiting, assigned_backend: 'sandbox', failure: 'sandbox_runtime_not_ready'},
    }) as JobSummary)).toBe(
      'Requested: VM · assigned: Container · in use: none\n' +
        'Workspace state: waiting · detail: sandbox_runtime_not_ready',
    );
  });
});

describe('JobListComponent — filters drive the URL', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => {
    vi.useRealTimers();
    TestBed.resetTestingModule();
  });

  it('debounces search into a single replaceUrl navigation', async () => {
    const {fixture, component, navigate} = mountLogic();
    fixture.detectChanges();
    navigate.mockClear();

    component.onSearchInput('d3');
    component.onSearchInput('d30');
    component.onSearchInput('d30d6e8a');
    expect(navigate).not.toHaveBeenCalled();

    await vi.advanceTimersByTimeAsync(300);

    expect(navigate).toHaveBeenCalledTimes(1);
    const [, extras] = navigate.mock.calls[0];
    expect(extras.queryParams.search).toBe('d30d6e8a');
    // replaceUrl while typing, or the back button steps through every keystroke.
    expect(extras.replaceUrl).toBe(true);
  });

  it('resets to page 1 on any filter change', () => {
    const params = new BehaviorSubject(paramMap({page: '3'}));
    const {fixture, component, navigate} = mountLogic({params});
    fixture.detectChanges();
    expect(component.filters().page).toBe(3);
    navigate.mockClear();

    component.toggleStatus('failed');

    const [, extras] = navigate.mock.calls[0];
    expect(extras.queryParams.status).toEqual(['failed']);
    expect(extras.queryParams.page).toBeNull();
    expect(extras.replaceUrl).toBe(false);
  });

  it('a bare URL IS the default view — hides system-created work, no redirect', async () => {
    const params = new BehaviorSubject(paramMap({}));
    const {fixture, component, api, navigate} = mountLogic({params});
    fixture.detectChanges();
    await Promise.resolve();

    // parseJobFilters treats an absent `origin` as the default rather than as
    // "no filter", so there is nothing to redirect to and the URL stays clean.
    expect(component.filters().origin).toEqual(['user', 'session']);
    expect(navigate).not.toHaveBeenCalled();
    // The default is the cockpit's, not the API's — so it must be SENT.
    expect(api.getJobsPage).toHaveBeenCalled();
    const query = (api.getJobsPage as unknown as {mock: {calls: unknown[][]}}).mock.calls[0][0];
    expect((query as Record<string, unknown>)['origin']).toEqual(['user', 'session']);
  });

  it('collapses the default pair into one honest token', () => {
    const {fixture, component} = mountLogic();
    fixture.detectChanges();

    // Two tokens reading "Source: user" and "Source: session" would describe
    // a default the user never set.
    const tokens = component.tokens();
    expect(tokens.filter((t) => t.kind === 'origin')).toHaveLength(0);
    expect(tokens.map((t) => t.id)).toContain('systemHidden');
  });

  it('removing that token shows every origin, and says so in the URL', () => {
    const {fixture, component, navigate} = mountLogic();
    fixture.detectChanges();
    navigate.mockClear();

    const token = component.tokens().find((t) => t.id === 'systemHidden')!;
    component.onRemoveToken(token);

    // NOT an absent param: absence means the default, so clearing the filter
    // would silently re-apply it. The sentinel is what makes "everything"
    // expressible and shareable.
    const [, extras] = navigate.mock.calls[0];
    expect(extras.queryParams.origin).toBe('all');
  });

  it('round-trips the all-origins sentinel back to every origin', () => {
    const params = new BehaviorSubject(paramMap({origin: 'all'}));
    const {fixture, component} = mountLogic({params});
    fixture.detectChanges();
    expect(component.filters().origin).toEqual([]);
  });

  it('discards an invalid status from the URL instead of erroring', () => {
    const params = new BehaviorSubject(paramMap({status: ['failed', 'nonsense']}));
    const {fixture, component} = mountLogic({params});
    fixture.detectChanges();
    expect(component.filters().status).toEqual(['failed']);
  });

  it('freezes the window when leaving page 1 and thaws on return', () => {
    const {fixture, component, navigate} = mountLogic();
    fixture.detectChanges();
    navigate.mockClear();

    component.goToPage(2);
    expect(navigate.mock.calls[0][1].queryParams.as_of).toBe('2026-08-21T00:00:00Z');

    navigate.mockClear();
    component.goToPage(1);
    expect(navigate.mock.calls[0][1].queryParams.as_of).toBeNull();
  });

  it('keeps a capped total when the next HTTP page skips counting', () => {
    const params = new BehaviorSubject(paramMap({}));
    const stamp = '2026-09-06T09:00:00Z';
    const getJobsPage = vi.fn()
      .mockReturnValueOnce(of(page([job('a')], {total: 10_000, total_is_capped: true, has_more: true, as_of: stamp})))
      .mockReturnValueOnce(of(page([job('b')], {total: null, total_is_capped: false, has_more: false, offset: 25, as_of: stamp})));
    const {fixture, component} = mountLogic({params, api: {getJobsPage} as Partial<ApiService>});
    fixture.detectChanges();
    params.next(paramMap({page: '2', as_of: stamp}));

    const query = getJobsPage.mock.calls[1][0] as Record<string, unknown>;
    expect(query['include_total']).toBe(false);
    expect(query['as_of']).toBe(stamp);
    expect(component.total()).toBe(10_000);
    expect(component.totalIsCapped()).toBe(true);
    expect(component.hasMore()).toBe(false);
    expect(component.jobs().map((row) => row.id)).toEqual(['b']);
  });
});

describe('JobListComponent — a link opens one job\'s panel (?job=)', () => {
  // The legion's job dots: /jobs?search=<id>&origin=all&job=<id>.
  const id = '0f8fad5b-d9cb-469f-a165-70867728950e';
  const link = {search: id, origin: 'all', job: id};

  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  it('filters the list to that job and opens its panel', () => {
    const params = new BehaviorSubject(paramMap(link));
    const {fixture, component, api} = mountLogic({
      params,
      api: {getJobsPage: vi.fn().mockReturnValue(of(page([job(id)])))} as Partial<ApiService>,
    });
    fixture.detectChanges();

    expect(component.filters().search).toBe(id);
    expect(component.filters().origin).toEqual([]);
    expect(component.selectedJobId()).toBe(id);
    expect(component.expandedJobIds().has(id)).toBe(true);
    expect(api.getJob).toHaveBeenCalledWith(id);
    expect(component.displayRows().map((row) => [row.job.id, row.kind])).toEqual([[id, 'job'], [id, 'detail']]);
  });

  it('does not reopen a panel the reader closed when a later filter change keeps the parameter', () => {
    const params = new BehaviorSubject(paramMap(link));
    const {fixture, component, api} = mountLogic({params});
    fixture.detectChanges();
    component.toggleExpand(id);
    expect(component.expandedJobIds().has(id)).toBe(false);

    // writeUrl merges, so ?job= rides along with the next filter.
    params.next(paramMap({...link, status: 'failed'}));

    expect(component.expandedJobIds().has(id)).toBe(false);
    expect(api.getJob).toHaveBeenCalledTimes(1);
  });

  it('ignores a value that is not a job id', () => {
    const params = new BehaviorSubject(paramMap({job: '../../etc'}));
    const {fixture, component, api} = mountLogic({params});
    fixture.detectChanges();
    expect(component.expandedJobIds().size).toBe(0);
    expect(component.selectedJobId()).toBeNull();
    expect(api.getJob).not.toHaveBeenCalled();
  });
});

describe('JobListComponent — live refresh', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => {
    vi.useRealTimers();
    TestBed.resetTestingModule();
  });

  it('polls on page 1 but not past it', async () => {
    const getJobsPage = vi.fn().mockReturnValue(of(page([job('a')])));
    const {fixture, component, api} = mountLogic({api: {getJobsPage} as Partial<ApiService>});
    fixture.detectChanges();
    const afterLoad = getJobsPage.mock.calls.length;

    await vi.advanceTimersByTimeAsync(30_000);
    expect(getJobsPage.mock.calls.length).toBeGreaterThan(afterLoad);

    // Auto-refresh plus offset paging skips and duplicates rows, so the poller
    // is hard-gated to the first page.
    component.filters.set({...component.filters(), page: 3});
    const beforeIdle = getJobsPage.mock.calls.length;
    await vi.advanceTimersByTimeAsync(30_000);
    expect(getJobsPage.mock.calls.length).toBe(beforeIdle);
    expect(api).toBeDefined();
  });

  it('does not poll while paused', async () => {
    const getJobsPage = vi.fn().mockReturnValue(of(page([job('a')])));
    const {fixture, component} = mountLogic({api: {getJobsPage} as Partial<ApiService>});
    fixture.detectChanges();

    component.toggleLive();
    expect(component.livePaused()).toBe(true);
    const before = getJobsPage.mock.calls.length;
    await vi.advanceTimersByTimeAsync(30_000);
    expect(getJobsPage.mock.calls.length).toBe(before);
  });

  it('refreshes an expanded live job roster and stops after the parent is terminal', async () => {
    let row = job('root-1', {status: 'processing'});
    const getJobsPage = vi.fn().mockImplementation(() => of(page([row])));
    const getJobSubagents = vi.fn().mockReturnValue(of({
      job_id: 'root-1',
      count: 0,
      subagents: [],
    }));
    const {fixture, component} = mountLogic({
      api: {getJobsPage, getJobSubagents} as Partial<ApiService>,
    });
    fixture.detectChanges();
    component.toggleExpand('root-1');
    expect(getJobSubagents).toHaveBeenCalledTimes(1);

    await vi.advanceTimersByTimeAsync(30_000);
    expect(getJobSubagents).toHaveBeenCalledTimes(2);

    row = job('root-1', {status: 'completed'});
    component.jobs.set([row as JobSummary]);
    await vi.advanceTimersByTimeAsync(30_000);
    expect(getJobSubagents).toHaveBeenCalledTimes(2);
  });

  it('keeps the task list of a running job live while its panel is open', async () => {
    const step = (id: string, status: string) => ({id, status, description: id});
    let tasks = [step('task_1', 'pending')];
    const getJobProgress = vi.fn().mockImplementation(() => of({job_id: 'a', tasks}));
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(of(page([job('a', {status: 'processing'})]))),
        getJob: vi.fn().mockReturnValue(of({id: 'a', phases: false})),
        getJobProgress,
      } as unknown as Partial<ApiService>,
    });
    fixture.detectChanges();
    await vi.advanceTimersByTimeAsync(5_000);
    expect(getJobProgress).not.toHaveBeenCalled();

    component.toggleExpand('a');
    tasks = [step('task_1', 'completed'), step('task_2', 'pending')];
    await vi.advanceTimersByTimeAsync(5_000);
    expect(getJobProgress).toHaveBeenCalledTimes(2);
    expect(component.jobDetails()['a'].progress?.tasks).toEqual(tasks);

    // Paused, and then finished: nothing more to ask for.
    component.toggleLive();
    await vi.advanceTimersByTimeAsync(5_000);
    component.toggleLive();
    component.jobs.set([job('a', {status: 'completed'}) as JobSummary]);
    await vi.advanceTimersByTimeAsync(5_000);
    expect(getJobProgress).toHaveBeenCalledTimes(2);
  });

  it('does not ask again for a job with phases that keeps no list, or while an answer is due', async () => {
    const pending = new Subject<never>();
    const getJobProgress = vi.fn().mockImplementation((id: string) =>
      id === 'slow' && getJobProgress.mock.calls.filter(([asked]) => asked === id).length > 1
        ? pending
        : of({job_id: id, tasks: []}),
    );
    const {fixture, component} = mountLogic({
      api: {
        getJobsPage: vi.fn().mockReturnValue(
          of(page([job('phased', {status: 'processing'}), job('slow', {status: 'processing'})])),
        ),
        getJob: vi.fn().mockImplementation((id: string) => of({id, phases: id === 'phased'})),
        getJobProgress,
      } as unknown as Partial<ApiService>,
    });
    fixture.detectChanges();
    component.toggleExpand('phased');
    component.toggleExpand('slow');
    await vi.advanceTimersByTimeAsync(20_000);
    const asked = getJobProgress.mock.calls.map(([id]) => id);
    expect(asked.filter((id) => id === 'phased')).toHaveLength(1);
    expect(asked.filter((id) => id === 'slow')).toHaveLength(2);
  });

  it('announces new jobs instead of splicing them above the cursor', async () => {
    const first = page([job('a')]);
    const grown = page([job('new'), job('a')]);
    const getJobsPage = vi.fn().mockReturnValueOnce(of(first)).mockReturnValue(of(grown));
    const {fixture, component} = mountLogic({api: {getJobsPage} as Partial<ApiService>});
    fixture.detectChanges();
    expect(component.jobs().map((j) => j.id)).toEqual(['a']);

    await vi.advanceTimersByTimeAsync(30_000);

    // Every row here carries Cancel and Delete; inserting above the pointer
    // moves the target under the user's cursor.
    expect(component.pendingNewCount()).toBe(1);
    expect(component.jobs().map((j) => j.id)).toEqual(['a']);
  });
});

describe('jobCloudAction', () => {
  const base = {status: 'completed', cloud_review_mode: 'open_folder'} as Partial<JobSummary>;

  it('offers nothing until the output is stable, or while its diff waits for review', () => {
    expect(jobCloudAction({...base, status: 'processing'} as JobSummary)).toBe('none');
    expect(jobCloudAction({...base, status: 'failed'} as JobSummary)).toBe('none');
    expect(jobCloudAction({...base, diff_status: 'pending'} as JobSummary)).toBe('none');
  });

  it("offers the outbox for a cloud project's job and a job in review too", () => {
    // The outbox is the job's deliverables; the project folder's copy has
    // its own diff review.
    expect(jobCloudAction({...base, cloud_review_mode: 'diff'} as JobSummary)).toBe('export');
    expect(jobCloudAction({...base, cloud_review_mode: 'diff', diff_status: 'accepted'} as JobSummary)).toBe('export');
    expect(jobCloudAction({...base, status: 'pending_review'} as JobSummary)).toBe('export');
    expect(jobCloudAction({...base, status: 'reviewing'} as JobSummary)).toBe('export');
  });

  it('offers export first, then the folder once a URL exists', () => {
    expect(jobCloudAction(base as JobSummary)).toBe('export');
    expect(
      jobCloudAction({
        ...base,
        exported_at: '2026-08-20T00:00:00Z',
        exported_folder_url: 'https://cloud.example/f/1',
      } as JobSummary),
    ).toBe('open');
  });

  it('degrades to "exported" when the backend cannot hand back a URL', () => {
    // Export happened, but there is nothing to link to — two separate actions
    // exist precisely so this state is representable.
    expect(
      jobCloudAction({...base, exported_at: '2026-08-20T00:00:00Z'} as JobSummary),
    ).toBe('exported');
  });
});

describe('a job is listed by its name and renamed from its row', () => {
  afterEach(() => TestBed.resetTestingModule());

  function mountWith(jobs: Partial<JobSummary>[], renameJob = vi.fn()) {
    const ctx = mountLogic({
      api: {getJobsPage: vi.fn().mockReturnValue(of(page(jobs))), renameJob} as Partial<ApiService>,
    });
    ctx.fixture.detectChanges();
    return {...ctx, renameJob};
  }

  it('shows the task text until someone names the job, then the name', () => {
    const {component} = mountWith([
      job('j1', {description: 'Summarise the attached contract', title: null}),
      job('j2', {description: 'Summarise the attached contract', title: 'Lease review'}),
    ]);

    expect(component.jobs().map((j) => component.jobName(j))).toEqual([
      'Summarise the attached contract',
      'Lease review',
    ]);
  });

  it('starts the rename editor from a short first line, not the whole task', () => {
    const {component} = mountWith([
      job('j1', {description: 'Summarise the attached contract\n\nThen list every risk you find.', title: null}),
    ]);

    expect(component.jobNameSuggestion(component.jobs()[0])).toBe('Summarise the attached contract');
  });

  it('a rename shows at once and keeps the title the server stored', () => {
    const answer = new Subject<{job_id: string; title: string | null} | null>();
    const {component, renameJob} = mountWith(
      [job('j1', {description: 'Summarise the attached contract', title: null})],
      vi.fn().mockReturnValue(answer),
    );

    component.onRenameJob(component.jobs()[0], 'Lease  review');

    expect(renameJob).toHaveBeenCalledExactlyOnceWith('j1', 'Lease  review');
    expect(component.jobs()[0].title).toBe('Lease  review');

    // The server collapses whitespace; its answer is what the row keeps.
    answer.next({job_id: 'j1', title: 'Lease review'});
    expect(component.jobs()[0].title).toBe('Lease review');
    expect(component.jobs()[0].description).toBe('Summarise the attached contract');
  });

  it('a refused rename puts the previous name back', () => {
    const {component} = mountWith(
      [job('j1', {description: 'Summarise the attached contract', title: 'Lease review'})],
      vi.fn().mockReturnValue(of(null)),
    );

    component.onRenameJob(component.jobs()[0], 'Something else');

    expect(component.jobs()[0].title).toBe('Lease review');
  });

  it('a refused first rename leaves the job unnamed', () => {
    const {component} = mountWith(
      [job('j1', {description: 'Summarise the attached contract'})],
      vi.fn().mockReturnValue(of(null)),
    );

    component.onRenameJob(component.jobs()[0], 'Lease review');

    expect(component.jobs()[0].title).toBeNull();
    expect(component.jobName(component.jobs()[0])).toBe('Summarise the attached contract');
  });
});

describe('JobListComponent — a new job gets its name without a reload', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => {
    vi.useRealTimers();
    TestBed.resetTestingModule();
  });

  const TASK = 'Read every pull request merged this week and write the release notes';
  const secondsAgo = (seconds: number) => new Date(Date.now() - seconds * 1000).toISOString();

  function mountWithServerRow(row: Partial<JobSummary>) {
    const server = {row};
    const getJobsPage = vi.fn(() => of(page([server.row])));
    const ctx = mountLogic({api: {getJobsPage} as Partial<ApiService>});
    ctx.fixture.detectChanges();
    return {...ctx, server, getJobsPage, afterLoad: getJobsPage.mock.calls.length};
  }

  it('shows the name seconds after the server stored it, not at the next 30 s poll', async () => {
    const created_at = secondsAgo(2);
    const {component, server} = mountWithServerRow(job('new', {description: TASK, title: null, created_at}));
    expect(component.jobName(component.jobs()[0])).toBe(TASK);

    // The auxiliary model has answered by now.
    server.row = job('new', {description: TASK, title: 'Weekly release notes', created_at});
    await vi.advanceTimersByTimeAsync(4_000);

    expect(component.jobName(component.jobs()[0])).toBe('Weekly release notes');
    expect(component.jobs()[0].description).toBe(TASK);
  });

  it('looks twice and then leaves it to the ordinary poll', async () => {
    const {getJobsPage, afterLoad} = mountWithServerRow(
      job('new', {description: TASK, title: null, created_at: secondsAgo(2)}),
    );

    await vi.advanceTimersByTimeAsync(4_000);
    expect(getJobsPage.mock.calls.length).toBe(afterLoad + 1);
    await vi.advanceTimersByTimeAsync(10_000);
    expect(getJobsPage.mock.calls.length).toBe(afterLoad + 2);
    // Nothing more until the 30 s poll.
    await vi.advanceTimersByTimeAsync(15_000);
    expect(getJobsPage.mock.calls.length).toBe(afterLoad + 2);
  });

  it('does not look again when no row is waiting for a name', async () => {
    const {getJobsPage, afterLoad} = mountWithServerRow(
      job('old', {description: TASK, title: null, created_at: secondsAgo(600)}),
    );

    await vi.advanceTimersByTimeAsync(20_000);

    expect(getJobsPage.mock.calls.length).toBe(afterLoad);
  });

  it('does not look again for a job that already has its name', async () => {
    const {getJobsPage, afterLoad} = mountWithServerRow(
      job('named', {description: TASK, title: 'Weekly release notes', created_at: secondsAgo(2)}),
    );

    await vi.advanceTimersByTimeAsync(20_000);

    expect(getJobsPage.mock.calls.length).toBe(afterLoad);
  });

  it('respects the pause switch like every other refresh', async () => {
    const {component, getJobsPage, afterLoad} = mountWithServerRow(
      job('new', {description: TASK, title: null, created_at: secondsAgo(2)}),
    );
    component.toggleLive();

    await vi.advanceTimersByTimeAsync(20_000);

    expect(getJobsPage.mock.calls.length).toBe(afterLoad);
  });
});
