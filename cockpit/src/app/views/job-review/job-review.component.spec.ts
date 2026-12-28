import { HttpErrorResponse } from '@angular/common/http';
import { NgTemplateOutlet } from '@angular/common';
import { CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources } from '@angular/core';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { Router } from '@angular/router';
import { TranslocoPipe, TranslocoTestingModule } from '@jsverse/transloco';
import { MARKED_EXTENSIONS, MarkdownComponent, SANITIZE, provideMarkdown } from 'ngx-markdown';
import { of, Subject, throwError } from 'rxjs';
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';

import en from '../../../assets/i18n/en.json';
import readyFixture from '../../core/models/fixtures/job-result.json';
import problemFixture from '../../core/models/fixtures/job-result-problem.json';
import type { JobResult } from '../../core/models/job-result.model';
import { markdownLinkExtension } from '../../core/markdown/link-extension';
import { sanitizeMarkdownHtml } from '../../core/markdown/markdown-sanitizer';
import { WorkspaceFileLinkDirective } from '../../core/markdown/workspace-file-link.directive';
import { Datasource, Job, PullRequestStatus } from '../../core/models/api.model';
import { ApiService } from '../../core/services/api.service';
import { CapabilitiesService } from '../../core/services/capabilities.service';
import { DataService } from '../../core/services/data.service';
import { JobArtifactService } from '../../core/services/job-artifact.service';
import { UserService } from '../../core/services/user.service';
import { AppToastService } from '../../ui/toast';
import { JobResultContentService } from './job-result-content.service';
import type { DeskItem } from './job-result-presentation';
import {
  JobReviewComponent,
  deliverableFilePath,
  pullRequestFromJob,
  repositoryBranchUrl,
  repositoryWebUrl,
  selectDeliveryRepository,
} from './job-review.component';

const JOB_ID = '29c28492-df7c-4eb3-847f-38892557ac4e';
const PR_URL = 'https://github.com/Acme/WidgetShop/pull/1';
const OPEN_STATUS: PullRequestStatus = {
  forge: 'github',
  repo: 'Acme/WidgetShop',
  number: 1,
  url: PR_URL,
  state: 'open',
  head: 'design/hotel-rheinland-theme',
  base: 'main',
  draft: false,
};

function repository(id: string, connectionUrl: string): Datasource {
  return {
    id,
    name: id,
    description: null,
    type: 'repository',
    connection_url: connectionUrl,
    cli_hint: null,
    default_branch: 'main',
    config: { forge: 'github' },
    job_id: JOB_ID,
    created_at: '',
    updated_at: '',
  };
}

function reviewJob(context: Job['context'], overrides: Partial<Job> = {}): Job {
  return {
    id: JOB_ID,
    description: 'Design the Hotel Rheinland theme',
    config_name: 'worker_base',
    status: 'pending_review',
    created_at: '2026-08-14T08:00:00Z',
    repo_name: 'job-29c28492',
    branch_name: null,
    context,
    ...overrides,
  };
}

describe('job-review delivery URL helpers', () => {
  it('turns HTTPS and SSH clone URLs into credential-free repository pages', () => {
    expect(repositoryWebUrl('https://token@github.com/acme/widget.git')).toBe(
      'https://github.com/acme/widget',
    );
    expect(repositoryWebUrl('git@github.com:acme/widget.git')).toBe(
      'https://github.com/acme/widget',
    );
    expect(repositoryWebUrl('ssh://git@git.example.test/acme/widget.git')).toBe(
      'https://git.example.test/acme/widget',
    );
  });

  it('builds forge-specific branch pages without losing slash-delimited refs', () => {
    const repoUrl = 'https://github.com/acme/widget.git';
    expect(repositoryBranchUrl(repoUrl, 'design/hotel theme', 'github')).toBe(
      'https://github.com/acme/widget/tree/design/hotel%20theme',
    );
    expect(repositoryBranchUrl(repoUrl, 'feature/a', 'gitlab')).toBe(
      'https://github.com/acme/widget/-/tree/feature/a',
    );
    expect(repositoryBranchUrl(repoUrl, 'feature/a', 'gitea')).toBe(
      'https://github.com/acme/widget/src/branch/feature/a',
    );
  });

  it('reads the persisted PR from raw JSONB text and rejects unsafe links', () => {
    const pullRequest = pullRequestFromJob(
      reviewJob(
        JSON.stringify({
          pull_request: {
            forge: 'github',
            repo: 'Acme/WidgetShop',
            number: 1,
            url: PR_URL,
            head: 'design/hotel-rheinland-theme',
            base: 'main',
          },
        }),
      ),
    );
    expect(pullRequest?.url).toBe(PR_URL);
    expect(pullRequest?.head).toBe('design/hotel-rheinland-theme');

    const unsafe = pullRequestFromJob(
      reviewJob({
        pull_request: {
          forge: 'github',
          repo: 'acme/widget',
          number: 1,
          url: 'javascript:alert(1)',
          head: 'feature/a',
          base: 'main',
        },
      }),
    );
    expect(unsafe).toBeNull();
  });

  it('matches the source connector to the PR instead of taking an unrelated repo', () => {
    const pullRequest = pullRequestFromJob(
      reviewJob({
        pull_request: {
          forge: 'github',
          repo: 'Acme/WidgetShop',
          number: 1,
          url: PR_URL,
          head: 'design/hotel-rheinland-theme',
          base: 'main',
        },
      }),
    );
    const selected = selectDeliveryRepository(
      [
        repository('unrelated', 'https://github.com/acme/other.git'),
        repository('widget-shop', 'https://github.com/Acme/WidgetShop.git'),
      ],
      pullRequest,
    );
    expect(selected?.id).toBe('widget-shop');
  });

  it('does not substitute the same owner/repo from another forge host', () => {
    const pullRequest = pullRequestFromJob(
      reviewJob({
        pull_request: {
          forge: 'github',
          repo: 'Acme/WidgetShop',
          number: 1,
          url: PR_URL,
          head: 'design/hotel-rheinland-theme',
          base: 'main',
        },
      }),
    );
    const selected = selectDeliveryRepository(
      [
        repository(
          'enterprise-lookalike',
          'https://github.enterprise.test/Acme/WidgetShop.git',
        ),
        repository(
          'github-delivery',
          'https://github.com/Acme/WidgetShop.git',
        ),
      ],
      pullRequest,
    );

    expect(selected?.id).toBe('github-delivery');
    expect(
      selectDeliveryRepository(
        [
          repository(
            'enterprise-lookalike',
            'https://github.enterprise.test/Acme/WidgetShop.git',
          ),
        ],
        pullRequest,
      ),
    ).toBeNull();
  });

  it('does not label an unrelated connector as the source when several are attached', () => {
    const pullRequest = pullRequestFromJob(
      reviewJob({
        pull_request: {
          forge: 'github',
          repo: 'Acme/WidgetShop',
          number: 1,
          url: PR_URL,
          head: 'design/hotel-rheinland-theme',
          base: 'main',
        },
      }),
    );
    expect(
      selectDeliveryRepository(
        [
          repository('first', 'https://github.com/acme/first.git'),
          repository('second', 'https://github.com/acme/second.git'),
        ],
        pullRequest,
      ),
    ).toBeNull();
  });
});

/** jsdom's Blob has no `arrayBuffer()`. */
function bytesOf(blob: Blob): Promise<number[]> {
  return new Promise((resolve) => {
    const reader = new FileReader();
    reader.onload = () => resolve([...new Uint8Array(reader.result as ArrayBuffer)]);
    reader.readAsArrayBuffer(blob);
  });
}

describe('deliverableFilePath', () => {
  it.each([
    ['output/report.docx', 'output/report.docx'],
    ['./output/report.docx', 'output/report.docx'],
    ['/output/report.docx', 'output/report.docx'],
    ['repo/output/report.docx', 'output/report.docx'],
    ['  output/Bericht für Köln.xlsx ', 'output/Bericht für Köln.xlsx'],
  ])('reads %s as a file of the job repository', (deliverable, path) => {
    expect(deliverableFilePath(deliverable)).toBe(path);
  });

  it.each([
    'kb:decision-log',
    'pr:Acme/WidgetShop',
    'https://example.org/report',
    'repos/WidgetShop/README.md',
    'output/',
    '../secrets.txt',
    '',
  ])('leaves %s as text', (deliverable) => {
    expect(deliverableFilePath(deliverable)).toBeNull();
  });
});

describe('JobReviewComponent delivery section', () => {
  let fixture: ComponentFixture<JobReviewComponent>;
  let api: Record<string, ReturnType<typeof vi.fn>>;
  let router: {navigate: ReturnType<typeof vi.fn>};
  // Who looks at the review and what their projects are; a test that cares
  // sets these before it renders.
  let viewer: {id: string; is_admin?: boolean} | null = {id: 'user-1'};
  let memberships: {id: string; name?: string; user_role?: 'viewer' | 'editor' | 'owner'}[] = [];
  // What the job handed in; null is the server's 404.
  let handedIn: JobResult | null = null;
  let heldBy: string | null = null;
  let heldByJob: string | null = null;
  let frozen: Record<string, unknown> = {summary: 'Theme delivered'};
  // Whether the caller may complete a job whose pull request is not merged.
  let mayCompleteUnmergedPr = true;
  let toast: {danger: ReturnType<typeof vi.fn>};
  let artifacts: {reset: ReturnType<typeof vi.fn>; description: ReturnType<typeof signal<string | null>>};

  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  afterEach(() => {
    TestBed.resetTestingModule();
    viewer = {id: 'user-1'};
    memberships = [];
    handedIn = null;
    heldBy = null;
    heldByJob = null;
    frozen = {summary: 'Theme delivered'};
    mayCompleteUnmergedPr = true;
  });

  async function render(
    context: Job['context'] = JSON.stringify({
      pull_request: {
        forge: 'github',
        repo: 'Acme/WidgetShop',
        number: 1,
        url: PR_URL,
        head: 'design/hotel-rheinland-theme',
        base: 'main',
      },
    }),
    liveStatus: PullRequestStatus | null = OPEN_STATUS,
    workspaceContract: Job['workspace_contract'] | undefined = undefined,
    jobOverrides: Partial<Job> = {},
  ): Promise<HTMLElement> {
    const job = reviewJob(context, jobOverrides);
    job.workspace_contract = workspaceContract;
    api = {
      getJob: vi.fn().mockReturnValue(of(job)),
      getFrozenJobData: vi.fn().mockReturnValue(of(frozen)),
      getRepoFile: vi.fn().mockReturnValue(of(null)),
      getJobResult: vi.fn().mockReturnValue(
        handedIn ? of(handedIn) : throwError(() => ({ status: 404 })),
      ),
      approveJob: vi.fn().mockReturnValue(of({ status: 'completed' })),
      resumeJob: vi.fn().mockReturnValue(of({ status: 'processing' })),
      downloadJobFile: vi.fn(),
      getJobPullRequestStatus: vi.fn().mockReturnValue(of(liveStatus)),
      createJobReviewSession: vi.fn().mockReturnValue(of({
        job_id: JOB_ID,
        thread_id: 'thread-review',
        status: 'created',
      })),
      getJobProgress: vi.fn().mockReturnValue(of({held_by: heldBy, held_by_job_id: heldByJob})),
      getJobDatasources: vi
        .fn()
        .mockReturnValue(
          of([repository('widget-shop', 'https://github.com/Acme/WidgetShop.git')]),
        ),
      ensureWorkspaceAccess: vi.fn().mockReturnValue(of({ status: 'ready' })),
      getIdeSession: vi.fn().mockReturnValue(of({ status: 'unavailable', error: 'No workspace to open' })),
      startIdeSession: vi.fn().mockReturnValue(of({
        status: 'active',
        access_lease_id: 'lease-1',
        code_server_url: 'https://example.test/api/ide/vm/proxy/_vm/lease-1/',
      })),
      getProjects: vi.fn().mockReturnValue(of(memberships)),
    };
    router = {navigate: vi.fn().mockResolvedValue(true)};
    toast = {danger: vi.fn()};
    artifacts = {reset: vi.fn(), description: signal<string | null>(null)};

    TestBed.configureTestingModule({
      imports: [
        JobReviewComponent,
        TranslocoTestingModule.forRoot({
          langs: { en },
          translocoConfig: { availableLangs: ['en'], defaultLang: 'en' },
        }),
      ],
      providers: [
        { provide: ApiService, useValue: api },
        { provide: DataService, useValue: { currentJobId: signal(JOB_ID) } },
        { provide: UserService, useValue: { currentUser: signal(viewer) } },
        { provide: Router, useValue: router },
        { provide: CapabilitiesService, useValue: { mayCompleteUnmergedPr: signal(mayCompleteUnmergedPr) } },
        { provide: AppToastService, useValue: toast },
        { provide: JobArtifactService, useValue: artifacts },
        provideMarkdown({
          markedExtensions: [
            { provide: MARKED_EXTENSIONS, multi: true, useValue: markdownLinkExtension() },
          ],
          sanitize: { provide: SANITIZE, useValue: sanitizeMarkdownHtml },
        }),
      ],
    });
    // Signal-input metadata on the design-system children is unavailable in
    // this Vitest JIT pipeline. Keep the real host template and translation
    // pipe, while treating its child elements as inert render containers.
    TestBed.overrideComponent(JobReviewComponent, {
      set: {
        imports: [NgTemplateOutlet, TranslocoPipe, MarkdownComponent, WorkspaceFileLinkDirective],
        schemas: [CUSTOM_ELEMENTS_SCHEMA],
      },
    });
    await TestBed.compileComponents();
    fixture = TestBed.createComponent(JobReviewComponent);
    fixture.detectChanges();
    await fixture.whenStable();
    fixture.detectChanges();
    expect(api.getJobDatasources).toHaveBeenCalledWith(JOB_ID);
    if (pullRequestFromJob(job)) {
      expect(api.getJobPullRequestStatus).toHaveBeenCalledWith(JOB_ID);
    } else {
      expect(api.getJobPullRequestStatus).not.toHaveBeenCalled();
    }
    return fixture.nativeElement as HTMLElement;
  }

  it('names whose memory the job has beside its expert, and nobody where it has none', async () => {
    const memory = {id: 'a', name: 'Anna', deleted: false};
    const root = await render(undefined, OPEN_STATUS, undefined, {memory, project_id: 'p1'} as Partial<Job>);
    const line = root.querySelector('.byline [data-testid="job-memory"]')!;
    expect(line.textContent).toContain(en.jobResult.byline.memory);
    expect(line.querySelector('app-memory-name')).toMatchObject({memory, projectId: 'p1'});
    TestBed.resetTestingModule();
    expect((await render(undefined, OPEN_STATUS, undefined, {memory: null} as Partial<Job>))
      .querySelector('[data-testid="job-memory"]')).toBeNull();
  });

  it('completes cold VM IDE startup once on the original review lease', async () => {
    await render(undefined, OPEN_STATUS, undefined, {status: 'waiting_for_reply', workspace_lifecycle: {state: 'suspended'}} as Partial<Job>);
    api['startIdeSession'] = vi.fn().mockReturnValueOnce(of({status: 'restoring', access_lease_id: 'original-lease'})).mockReturnValue(of({status: 'active', access_lease_id: 'original-lease', code_server_url: 'https://example.test/ide'}));
    api['getIdeSession'] = vi.fn().mockReturnValue(of({status: 'restoring'}));
    api['closeVmIdeLease'] = vi.fn(() => of(void 0));
    const tab = {opener: null, document: {title: '', body: {textContent: ''}}, location: {href: ''}, close: vi.fn(), closed: false};
    const opened = vi.spyOn(window, 'open').mockReturnValue(tab as unknown as Window);
    vi.useFakeTimers();
    try {
      (fixture.componentInstance as any).openVmIde(JOB_ID);
      await vi.advanceTimersByTimeAsync(360_000);
      expect(tab.close).not.toHaveBeenCalled();
      api['getIdeSession'].mockReturnValue(of({status: 'ready', requires_activation: true, access_lease_id: 'original-lease'}));
      await vi.advanceTimersByTimeAsync(9000);
      expect(api['startIdeSession'].mock.calls).toEqual([[JOB_ID], [JOB_ID, 'original-lease']]);
      expect(tab.location.href).toBe('https://example.test/ide');
      expect(tab.close).not.toHaveBeenCalled();
    } finally {
      fixture.destroy(); opened.mockRestore(); vi.useRealTimers();
    }
  });

  it.each(['the limit', 'leaving the page', 'showing another job', 'a second click'])('closes the tab that waits for a VM and its lease on %s', async way => {
    await render(undefined, OPEN_STATUS, undefined, {status: 'waiting_for_reply', workspace_lifecycle: {state: 'suspended'}} as Partial<Job>);
    api['startIdeSession'] = vi.fn()
      .mockReturnValueOnce(of({status: 'restoring', access_lease_id: 'original-lease'}))
      .mockReturnValue(of({status: 'restoring', access_lease_id: 'second-lease'}));
    api['getIdeSession'] = vi.fn().mockReturnValue(of({status: 'restoring'}));
    api['closeVmIdeLease'] = vi.fn(() => of(void 0));
    const reserved = () => ({opener: null, document: {title: '', body: {textContent: ''}}, location: {href: ''}, close: vi.fn(), closed: false});
    const [tab, second] = [reserved(), reserved()];
    const opened = vi.spyOn(window, 'open')
      .mockReturnValueOnce(tab as unknown as Window).mockReturnValue(second as unknown as Window);
    vi.useFakeTimers();
    try {
      const component = fixture.componentInstance as any;
      component.openVmIde(JOB_ID);
      await vi.advanceTimersByTimeAsync(3000);
      expect(tab.close).not.toHaveBeenCalled();
      if (way === 'the limit') vi.setSystemTime(Date.now() + 15 * 60_000);
      if (way === 'leaving the page') fixture.destroy();
      if (way === 'showing another job') component.open('another-job');
      if (way === 'a second click') component.openVmIde(JOB_ID);
      await vi.advanceTimersByTimeAsync(3000);
      expect(tab.close).toHaveBeenCalledTimes(1);
      expect(api['closeVmIdeLease'].mock.calls).toEqual([[JOB_ID, 'original-lease']]);
      expect(component.ideLoading()).toBe(way === 'a second click');
      expect(second.close).not.toHaveBeenCalled();
    } finally {
      fixture.destroy(); opened.mockRestore(); vi.useRealTimers();
    }
  });

  it('links the real delivery and labels the scratch repository as a job workspace', async () => {
    const root = await render();
    const text = (root.textContent ?? '').replace(/\s+/g, ' ').trim();

    expect(text).toContain(en.jobResult.next.code);
    expect(text).toContain('Source repository');
    expect(text).toContain('Branch design/hotel-rheinland-theme');
    expect(text).toContain('Pull request #1 Open');
    expect(text).toContain('Review in session');
    // What a review session is and is not, on the button that starts one.
    expect(root.querySelector('[title*="read-only session"][title*="fresh sandbox"]')).not.toBeNull();
    expect(text).toContain('Job workspace');
    expect(text).not.toContain('Browse workspace in Gitea');

    expect(fixture.componentInstance.sourceRepositoryUrl()).toBe(
      'https://github.com/Acme/WidgetShop',
    );
    expect(fixture.componentInstance.deliveryBranchUrl()).toBe(
      'https://github.com/Acme/WidgetShop/tree/design/hotel-rheinland-theme',
    );
    expect(fixture.componentInstance.pullRequest()?.url).toBe(PR_URL);
    expect(fixture.componentInstance.getJobWorkspaceUrl()).toMatch(/\/job-29c28492$/);
  });

  it('has no workspace link when the job has no repository', async () => {
    for (const repo of [null, '', '   ']) {
      TestBed.resetTestingModule();
      await render(undefined, OPEN_STATUS, undefined, {repo_name: repo as unknown as string});
      expect(fixture.componentInstance.getJobWorkspaceUrl()).toBeNull();
    }
  });

  it('links the workspace when the job has a repository', async () => {
    await render(undefined, OPEN_STATUS, undefined, {repo_name: 'my-repo'});
    expect(fixture.componentInstance.getJobWorkspaceUrl()).toMatch(/\/my-repo$/);
  });

  it("links the server's repository URL, which names the installation's owner", async () => {
    const giteaUrl = 'https://srw.example.org/git/srw-admin/job-29c28492';
    await render(undefined, OPEN_STATUS, undefined, {gitea_url: giteaUrl});
    expect(fixture.componentInstance.getJobWorkspaceUrl()).toBe(giteaUrl);
  });

  it('creates the server-derived session and navigates to it', async () => {
    await render();

    fixture.componentInstance.reviewInSession();
    await fixture.whenStable();

    expect(api['createJobReviewSession']).toHaveBeenCalledWith(JOB_ID);
    expect(router.navigate).toHaveBeenCalledWith(['/sessions', 'thread-review']);
  });

  it('keeps the PR link and states when the live read is unavailable', async () => {
    const root = await render(undefined, null);
    const text = (root.textContent ?? '').replace(/\s+/g, ' ').trim();

    expect(text).toContain('Pull request #1 Status unavailable');
    expect(fixture.componentInstance.pullRequest()?.url).toBe(PR_URL);
  });

  it('offers a project viewer no approve, continue or feedback', async () => {
    memberships = [{id: 'project-1', user_role: 'viewer'}];
    const root = await render(undefined, OPEN_STATUS, undefined, {
      project_id: 'project-1',
      user_id: 'someone-else',
    });

    expect(root.querySelector('[data-testid="review-viewer-hint"]')?.textContent).toContain(
      "Only the job's owner and project editors",
    );
    const text = (root.textContent ?? '').replace(/\s+/g, ' ');
    expect(root.querySelector('[data-testid="review-request-changes"]')).toBeNull();
    expect(text).not.toContain('Approve');
  });

  it('offers a project viewer no IDE and no cloud export, and an editor both', async () => {
    // A job in review with a repository: the IDE button and the cloud export
    // are both on offer to whoever may change the job.
    const job = {project_id: 'project-1', user_id: 'someone-else'};

    memberships = [{id: 'project-1', user_role: 'viewer'}];
    let root = await render(undefined, OPEN_STATUS, undefined, job);
    let text = (root.textContent ?? '').replace(/\s+/g, ' ');
    expect(text).not.toContain('Open in Web IDE');
    expect(root.querySelector('[data-testid="review-export"]')).toBeNull();

    TestBed.resetTestingModule();
    memberships = [{id: 'project-1', user_role: 'editor'}];
    root = await render(undefined, OPEN_STATUS, undefined, job);
    text = (root.textContent ?? '').replace(/\s+/g, ' ');
    expect(text).toContain('Open in Web IDE');
    expect(root.querySelector('[data-testid="review-export"]')).not.toBeNull();
  });

  it.each([
    ['a project editor', {id: 'user-1'}, 'editor', 'someone-else'],
    ['the job owner who only views the project', {id: 'user-1'}, 'viewer', 'user-1'],
    ['an admin', {id: 'user-1', is_admin: true}, 'viewer', 'someone-else'],
  ] as const)('offers the review actions to %s', async (_who, user, role, jobOwner) => {
    viewer = user;
    memberships = [{id: 'project-1', user_role: role}];
    const root = await render(undefined, OPEN_STATUS, undefined, {
      project_id: 'project-1',
      user_id: jobOwner,
    });

    expect(root.querySelector('[data-testid="review-viewer-hint"]')).toBeNull();
    expect(root.querySelector('[data-testid="review-approve"]')).not.toBeNull();
    expect(root.querySelector('[data-testid="review-request-changes"]')).not.toBeNull();
  });

  it('renders blocked/undelivered as distinct from completed or failed', async () => {
    const root = await render(
      {},
      null,
      undefined,
      {status: 'cancelled', completion_outcome_kind: 'blocked_undelivered'},
    );
    const text = (root.textContent ?? '').replace(/\s+/g, ' ').trim();

    expect(text).toContain('Blocked / undelivered');
    expect(text).not.toContain('Failed');
    expect(text).not.toContain('Completed');
  });

  it('says that a completed job never got its configured review', async () => {
    const skipped = await render({}, null, undefined, {status: 'completed', review_skipped: true});
    expect(skipped.querySelector('[data-testid="review-skipped"]')?.textContent?.trim()).toBe(
      'Review skipped',
    );
    expect(skipped.textContent).toContain('That review never ran.');

    TestBed.resetTestingModule();
    const reviewed = await render({}, null, undefined, {status: 'completed', review_skipped: false});
    expect(reviewed.querySelector('[data-testid="review-skipped"]')).toBeNull();
  });

  it('does not mislabel the connector default as the historical job delivery branch', async () => {
    const root = await render({ cloud_baseline: { status: 'captured' } });
    const text = (root.textContent ?? '').replace(/\s+/g, ' ').trim();

    expect(text).toContain('Source repository');
    expect(text).toContain('Job workspace');
    expect(text).not.toContain('Branch main');
    expect(text).not.toContain('Pull request #');
  });

  it('shows only the safe server-owned workspace tier projection', async () => {
    const root = await render(undefined, OPEN_STATUS, {
      requested_backend: 'vm',
      assigned_backend: 'vm',
      effective_backend: 'vm',
      state: 'ready',
      failure: null,
      stale_backend: 'sandbox',
    });
    const text = (root.textContent ?? '').replace(/\s+/g, ' ').trim();

    // The product name in the line; requested, assigned and in use on hover.
    expect(text).toContain('Workspace: VM');
    expect(text).not.toContain('requested');
    expect(root.querySelector('.workspace-contract')?.getAttribute('title')).toBe(
      'Requested: VM · assigned: VM · in use: VM\nWorkspace state: ready · detail: none',
    );
    expect(text).not.toContain('ssh_host');
    expect(text).not.toContain('private.svc');
  });

  it("offers the outbox re-sync on a cloud project's job too, with what the last copy did", async () => {
    const root = await render(
      {job_outbox: {state: 'delivered', files: 3, shared: false, unshared: 'rate_limited'}},
      null,
      undefined,
      {
        cloud_review_mode: 'diff',
        diff_status: 'accepted',
        exported_at: '2026-10-10T20:00:00Z',
        exported_folder_url: 'https://cloud.example/f/1',
      },
    );
    const section = root.querySelector('[data-testid="review-export"]')!.closest('section') as HTMLElement;
    const text = (section.textContent ?? '').replace(/\s+/g, ' ').trim();
    expect(text).toContain("3 files in the job's cloud folder.");
    expect(section.querySelector('[data-outbox-unshared]')?.textContent?.trim()).toBe(
      en.jobReview.outbox.unshared.rate_limited,
    );
    expect(text).toContain(en.jobReview.links.openCloudFolder);
    expect(text).toContain(en.jobReview.actions.resyncCloudFolder);
    expect(fixture.componentInstance.cloudAction()).toBe('open');
  });

  it('says in the reader\'s language what went wrong with the copy and the IDE', async () => {
    const root = await render();
    const message = () => {
      fixture.detectChanges();
      return root.querySelector('.message')?.textContent?.trim();
    };
    api['exportJobToSharedFolder'] = vi.fn().mockReturnValue(of(null));
    fixture.componentInstance.exportToCloud();
    expect(message()).toBe(en.jobReview.messages.exportFailed);
    fixture.componentInstance.openIde();
    expect(message()).toBe('No workspace to open');
    api['getIdeSession'].mockReturnValue(of({status: 'unavailable'}));
    fixture.componentInstance.openIde();
    expect(message()).toBe(en.jobReview.messages.ideUnavailable);
    api['getIdeSession'].mockReturnValue(of({status: 'available'}));
    api['startIdeSession'].mockReturnValue(of(null));
    fixture.componentInstance.openIde();
    expect(message()).toBe(en.jobReview.messages.ideFailed);
  });

  it('says why the copy into the outbox failed', async () => {
    const root = await render({job_outbox: {state: 'failed', reason: 'folder_failed', detail: 'boom'}}, null);
    const state = root.querySelector('[data-outbox-state]') as HTMLElement;
    expect(state.dataset['state']).toBe('failed');
    expect((state.textContent ?? '').replace(/\s+/g, ' ').trim()).toBe(
      "The copy into the job's cloud folder failed: the cloud folder could not be created.",
    );
    // The server's own words never reach the page.
    expect(root.textContent).not.toContain('boom');
  });

  it('says a reviewed project folder copy has no changes, and why', async () => {
    const root = await render(
      {cloud_checkout: {access: 'reviewed_write_back', capture: {state: 'no_changes'}}},
      null,
      undefined,
      {cloud_review_mode: 'diff', diff_status: null},
    );
    expect(root.querySelector('[data-no-project-folder-changes]')?.textContent?.trim()).toBe(
      en.jobReview.projectFolder.noChanges,
    );
  });

  it('shows no project folder note for a job without a reviewed copy', async () => {
    const root = await render(undefined, OPEN_STATUS, undefined, {cloud_review_mode: 'open_folder'});
    expect(root.querySelector('[data-no-project-folder-changes]')).toBeNull();
  });

  describe('the result', () => {
    const lines = (root: HTMLElement) =>
      Array.from(root.querySelectorAll('[data-testid="result-verdict"] .verdict-line')).map((line) =>
        (line.textContent ?? '').replace(/\s+/g, ' ').trim(),
      );

    const title = (root: HTMLElement) => root.querySelector('.verdict-title')?.textContent?.trim();

    it('opens on the verdict, never on the number the agent typed', async () => {
      handedIn = readyFixture as JobResult;
      frozen = {summary: 'x', confidence: 0.92};
      const root = await render();

      expect(root.querySelector('.verdict-title')?.textContent?.trim()).toBe(
        en.jobResult.verdict.waiting.ready,
      );
      expect(root.querySelector('[data-testid="result-verdict"]')?.getAttribute('data-state')).toBe('ready');
      expect(root.textContent).not.toMatch(/92|confidence/i);
    });

    it('names what is missing and what failed before anything good', async () => {
      handedIn = problemFixture as JobResult;
      const root = await render();
      expect(title(root)).toBe('handoff.md is missing, a check failed, and there is 1 more problem');
      // Each on a line of its own, and what SRW only noticed after them.
      const points = Array.from(root.querySelectorAll('[data-testid="result-verdict"] li')).map((line) => line.textContent?.trim());
      expect(points).toHaveLength(5);
      expect(points[0]).toContain('handoff.md');
      expect(points[1]).toMatch(/^Failed check: “.+”\.$/);
      expect(lines(root)).toHaveLength(6);
    });

    it('says of a finished job as well what is missing', async () => {
      handedIn = {...(problemFixture as JobResult), verdict: {state: 'problem', reasons: [{code: 'check_failed', count: 1}]}};
      expect(title(await render(undefined, OPEN_STATUS, undefined, {status: 'completed'}))).toBe('Done, but a check failed');
    });

    it('counts in the bar what is open, where the headline may be out of sight', async () => {
      const note = (root: HTMLElement) => root.querySelector('.dock-note')?.textContent?.trim();
      handedIn = problemFixture as JobResult;
      expect(note(await render())).toBe('3 problems are open. Approving completes the job as it is.');
      TestBed.resetTestingModule();
      handedIn = readyFixture as JobResult;
      expect(note(await render())).toBe(en.jobResult.decision.note);
    });

    it('starts the summary above the files, and shows all of it on demand', async () => {
      handedIn = {...(readyFixture as JobResult), summary: 'The page is **done**. It has three plans. Prices come from one file.\n\n- One\n- Two'};
      const root = await render();
      const summary = root.querySelector('[data-testid="result-summary"]')!;
      const desk = root.querySelector('app-job-result-desk')!;
      expect(summary.compareDocumentPosition(desk) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
      const shown = () => summary.querySelector('markdown')?.textContent?.replace(/\s+/g, ' ').trim();
      expect(shown()).toBe('The page is done. It has three plans.');
      expect(summary.querySelector('strong')?.textContent).toBe('done');

      fixture.componentInstance.summaryOpen.set(true);
      fixture.detectChanges();
      await vi.waitFor(() => expect(shown()).toBe('The page is done. It has three plans. Prices come from one file. One Two'));
      // The words are there once.
      expect(root.textContent?.split('The page is').length).toBe(2);
    });

    it('reads from the task over the result to what to do now', async () => {
      handedIn = readyFixture as JobResult;
      const root = await render(undefined, OPEN_STATUS, undefined, {
        title: 'Translate the guide',
        description: 'Into Dutch and Danish.',
      });
      expect(Array.from(root.querySelectorAll('h2')).map((h) => h.textContent?.trim())).toEqual([
        en.jobResult.part.task,
        en.jobResult.verdict.waiting.ready,
        en.jobResult.part.next,
      ]);
      expect(root.querySelector(`section[aria-label="${en.jobResult.part.result}"]`)).not.toBeNull();
      expect(fixture.componentInstance.task()).toBe('Into Dutch and Danish.');
      // The decision is the last thing on the page.
      const dock = root.querySelector('.scroll > :last-child')!;
      for (const action of ['review-approve', 'review-request-changes']) {
        expect(dock.querySelector(`[data-testid="${action}"]`)).not.toBeNull();
      }
    });

    it('keeps the rows closed: what stands against the result is in the verdict', async () => {
      handedIn = problemFixture as JobResult;
      const root = await render();
      const rows = Array.from(root.querySelectorAll<HTMLDetailsElement>('.folds details'));
      expect(rows.length).toBeGreaterThan(1);
      expect(rows.some((row) => row.open)).toBe(false);
      const said = root.querySelector('[data-testid="result-verdict"]')?.textContent ?? '';
      const blocking = handedIn.review!.open_findings.filter((finding) => finding.blocking);
      expect(blocking).toHaveLength(1);
      expect(said).toContain(blocking[0].text);
    });

    it('makes sending back the plain next step when something is missing', async () => {
      const label = (root: HTMLElement) =>
        root.querySelector('[data-testid="review-approve"] .labels > :not(.unused)')?.textContent?.trim();
      handedIn = problemFixture as JobResult;
      expect(label(await render())).toBe(en.jobResult.decision.approveAnyway);
      TestBed.resetTestingModule();
      handedIn = readyFixture as JobResult;
      expect(label(await render())).toBe(en.jobReview.actions.approve);
    });

    it('keeps a finished job readable, without the decision', async () => {
      handedIn = readyFixture as JobResult;
      const root = await render(undefined, OPEN_STATUS, undefined, {status: 'completed'});
      expect(root.querySelector('.verdict-title')?.textContent?.trim()).toBe(
        en.jobResult.verdict.done.ready,
      );
      expect(root.querySelector('app-job-result-desk')).not.toBeNull();
      expect(root.querySelector('.dock')).toBeNull();
      expect(api['getFrozenJobData']).not.toHaveBeenCalled();
    });

    it('tells a job that handed in nothing from one whose result failed to load', async () => {
      let root = await render(undefined, OPEN_STATUS, undefined, {status: 'processing'});
      expect(root.textContent).toContain(en.jobResult.none.title);

      TestBed.resetTestingModule();
      root = await render();
      api['getJobResult'].mockReturnValue(throwError(() => ({status: 503})));
      fixture.componentInstance.loadResult();
      fixture.detectChanges();
      expect(root.textContent).toContain(en.jobResult.failed.title);
      // The decision does not depend on the page's own read.
      expect(root.querySelector('[data-testid="review-approve"]')).not.toBeNull();
    });

    it.each(['phase_boundary', 'vm_upgrade_required'])(
      'a %s stop is not a result: no approve, no files',
      async (freezeType) => {
        handedIn = readyFixture as JobResult;
        frozen = {freeze_type: freezeType, command: 'sudo true'};
        const root = await render();
        expect(root.querySelector('[data-testid="review-approve"]')).toBeNull();
        expect(root.querySelector('app-job-result-desk')).toBeNull();
        expect(root.querySelector('[data-testid="result-verdict"]')).toBeNull();
      },
    );

    it('a pause in a later round shows what that phase says, not the round before', async () => {
      handedIn = readyFixture as JobResult;
      frozen = {freeze_type: 'phase_boundary', summary: 'Phase two is planned.'};
      const root = await render();
      expect(root.querySelector('[data-testid="result-summary"]')).not.toBeNull();
      expect(fixture.componentInstance.summary()).toBe('Phase two is planned.');
      expect(root.querySelector('[data-testid="result-checks"]')).toBeNull();
      expect(root.querySelector('[data-testid="result-review"]')).toBeNull();
    });

    it('opens as a whole: no approve before it is known what the job waits for', async () => {
      handedIn = readyFixture as JobResult;
      const root = await render();
      const page = fixture.componentInstance;
      const answer = new Subject<Record<string, unknown>>();
      api['getFrozenJobData'].mockReturnValue(answer);
      await openAnother();
      expect(page.opening()).toBe(true);
      expect(root.querySelector('.dock')).toBeNull();
      answer.next({freeze_type: 'phase_boundary'});
      fixture.detectChanges();
      expect(page.opening()).toBe(false);
      expect(root.querySelector('[data-testid="review-approve"]')).toBeNull();
      expect(root.querySelector('[data-testid="review-phase-boundary"]')).not.toBeNull();
    });

    it('says what happened after an approval, and keeps saying it over the reload', async () => {
      handedIn = readyFixture as JobResult;
      const root = await render();
      const decided = vi.fn();
      fixture.componentInstance.decided.subscribe(decided);
      api['getJob'].mockReturnValue(of(reviewJob({}, {status: 'completed'})));

      fixture.componentInstance.approveJob();
      fixture.detectChanges();

      // The page says it itself; a toast would cover the next job's buttons.
      expect(api['approveJob']).toHaveBeenCalledWith(JOB_ID, undefined, expect.objectContaining({announce: false}));
      expect(decided).toHaveBeenCalledWith(JOB_ID);
      expect(root.querySelector('.message')?.textContent).toContain(en.jobReview.messages.approved);
      expect(root.querySelector('.message')?.getAttribute('role')).toBe('status');
    });

    it('sends the feedback and keeps the text when sending fails', async () => {
      await render();
      const page = fixture.componentInstance;
      page.openFeedback();
      page.feedbackText = '  Use the new logo.  ';
      api['resumeJob'].mockReturnValue(of(null));
      page.continueWithFeedback();
      expect(page.feedbackOpen()).toBe(true);
      expect(page.feedbackText).toBe('  Use the new logo.  ');
      expect(page.resultIsError()).toBe(true);

      api['resumeJob'].mockReturnValue(of({status: 'processing'}));
      page.continueWithFeedback();
      expect(api['resumeJob']).toHaveBeenLastCalledWith(JOB_ID, 'Use the new logo.', undefined, expect.objectContaining({announce: false}));
      expect(page.sentFeedback()).toBe('Use the new logo.');
      expect(page.feedbackOpen()).toBe(false);
      expect(page.feedbackText).toBe('');
    });

    const OTHER_ID = '7b1f0c52-55e7-4f0e-9c57-0c3a4c1a2b3d';

    /** Another job is opened while a request for the first one is still out. */
    async function openAnother(): Promise<void> {
      const answer = api['getJob'].getMockImplementation() ?? (() => of(reviewJob({})));
      api['getJob'].mockImplementation((id: string) =>
        id === OTHER_ID ? of(reviewJob({}, {id: OTHER_ID})) : answer(id),
      );
      fixture.componentInstance.currentJobId.set(OTHER_ID);
      await fixture.whenStable();
      fixture.detectChanges();
    }

    it("a decision's late answer stays off the job opened meanwhile", async () => {
      handedIn = readyFixture as JobResult;
      const root = await render();
      const page = fixture.componentInstance;
      const decided = vi.fn();
      page.decided.subscribe(decided);
      const approval = new Subject<unknown>();
      api['approveJob'].mockReturnValue(approval);
      page.approveJob();
      await openAnother();
      expect(page.isApproving()).toBe(false);

      approval.next({status: 'completed'});
      fixture.detectChanges();
      expect(decided).toHaveBeenCalledWith(JOB_ID);
      expect(page.resultMessage()).toBeNull();
      expect(root.querySelector('[data-testid="review-approve"]')).not.toBeNull();
    });

    it('feedback sent for one job never clears what is being written for the next', async () => {
      await render();
      const page = fixture.componentInstance;
      const sent = new Subject<unknown>();
      api['resumeJob'].mockReturnValue(sent);
      page.openFeedback();
      page.feedbackText = 'For the first job';
      page.continueWithFeedback();
      await openAnother();
      page.openFeedback();
      page.feedbackText = 'For the second job';

      sent.next({status: 'processing'});
      expect(page.feedbackText).toBe('For the second job');
      expect(page.feedbackOpen()).toBe(true);
      expect(page.sentFeedback()).toBeNull();
    });

    it('fetches the files again for a new round, which has the same IDs', async () => {
      handedIn = readyFixture as JobResult;
      await render();
      const page = fixture.componentInstance;
      const contents = fixture.debugElement.injector.get(JobResultContentService);
      const reset = vi.spyOn(contents, 'reset');
      page.refresh();
      expect(reset).not.toHaveBeenCalled();
      api['getJobResult'].mockReturnValue(of({...handedIn, revision: 'b'.repeat(40)}));
      page.refresh();
      expect(reset).toHaveBeenCalledWith(JOB_ID);
    });

    it('shows what was asked for only until the agent hands in again', async () => {
      handedIn = readyFixture as JobResult;
      const root = await render();
      const page = fixture.componentInstance;
      page.feedbackText = 'Use the new logo.';
      api['getJob'].mockReturnValue(of(reviewJob({}, {status: 'processing'})));
      page.continueWithFeedback();
      fixture.detectChanges();
      expect(root.querySelector('.sent')?.textContent).toBe('Use the new logo.');

      api['getJob'].mockReturnValue(of(reviewJob({})));
      page.refresh();
      fixture.detectChanges();
      expect(root.querySelector('.sent')).toBeNull();
      expect(root.querySelector('.message')).toBeNull();
      expect(lines(root).length).toBeGreaterThan(0);
    });

    it('says when the latest state could not be read, and drops a result that is gone', async () => {
      handedIn = readyFixture as JobResult;
      const root = await render();
      const page = fixture.componentInstance;
      api['getJobResult'].mockReturnValue(throwError(() => ({status: 503})));
      page.refresh();
      fixture.detectChanges();
      expect(root.querySelector('.stale')?.textContent).toContain(en.jobResult.failed.stale);
      expect(root.querySelector('[data-testid="result-verdict"]')).not.toBeNull();

      api['getJobResult'].mockReturnValue(throwError(() => ({status: 404})));
      page.refresh();
      fixture.detectChanges();
      expect(root.querySelector('.stale')).toBeNull();
      expect(root.textContent).toContain(en.jobResult.none.titleEnded);
    });

    it('keeps the page when only the re-read of the job fails', async () => {
      handedIn = readyFixture as JobResult;
      const root = await render();
      api['getJob'].mockReturnValue(of(null));
      fixture.componentInstance.refresh();
      fixture.detectChanges();
      expect(root.querySelector('.title')).not.toBeNull();
      expect(root.querySelector('.stale')).not.toBeNull();
    });

    it('a slow earlier read never undoes a newer one', async () => {
      handedIn = readyFixture as JobResult;
      await render();
      const page = fixture.componentInstance;
      const slow = new Subject<Job>();
      api['getJob'].mockReturnValueOnce(slow).mockReturnValue(of(reviewJob({}, {status: 'completed'})));
      page.refresh();
      page.approveJob();
      expect(page.phase()).toBe('done');
      slow.next(reviewJob({}));
      expect(page.phase()).toBe('done');
    });

    it('leaves the focus with someone who types elsewhere', async () => {
      handedIn = readyFixture as JobResult;
      const root = await render();
      document.body.append(root);
      const search = document.body.appendChild(document.createElement('input'));
      const later = () => new Promise((resolve) => setTimeout(resolve));
      try {
        search.focus();
        fixture.componentInstance.approveJob();
        fixture.detectChanges();
        await later();
        expect(document.activeElement).toBe(search);

        search.blur();
        fixture.componentInstance.approveJob();
        fixture.detectChanges();
        await later();
        expect(document.activeElement?.classList.contains('message')).toBe(true);
      } finally {
        search.remove();
        root.remove();
      }
    });

    it.each([
      ['accepted', en.jobReview.messages.approved],
      ['rejected', en.toasts.jobs.diffRejected],
    ] as const)('a diff that was %s is a decision like any other', async (decision, message) => {
      await render();
      const page = fixture.componentInstance;
      const decided = vi.fn();
      page.decided.subscribe(decided);
      page.onDiffResolved(decision);
      expect(decided).toHaveBeenCalledWith(JOB_ID);
      expect(page.resultMessage()).toBe(message);
    });

    /** The variant of a button in the bar: `primary` is what the page recommends. */
    const variant = (root: HTMLElement, id: string) => {
      const button = root.querySelector(`[data-testid="${id}"]`);
      // Bound as a property, or written into the template.
      return (button as {variant?: string} | null)?.variant ?? button?.getAttribute('variant');
    };

    it('takes a double click on Approve for one click', async () => {
      handedIn = readyFixture as JobResult;
      await render();
      const page = fixture.componentInstance;
      const clock = vi.spyOn(performance, 'now');
      const clickAt = (ms: number) => {
        clock.mockReturnValue(ms);
        page.onApprove();
      };
      try {
        clickAt(10_000);
        clickAt(10_150);
        // A held Enter key clicks on and on; each click counts from the last.
        clickAt(10_600);
        clickAt(11_050);
        expect(page.confirmingApprove()).toBe(true);
        expect(api['approveJob']).not.toHaveBeenCalled();
        clickAt(12_000);
        expect(api['approveJob']).toHaveBeenCalledTimes(1);
      } finally {
        clock.mockRestore();
      }
    });

    it('recommends what the verdict says, and nothing when there is nothing to judge by', async () => {
      handedIn = readyFixture as JobResult;
      let root = await render();
      expect([variant(root, 'review-request-changes'), variant(root, 'review-approve')]).toEqual(['secondary', 'primary']);

      TestBed.resetTestingModule();
      handedIn = problemFixture as JobResult;
      root = await render();
      expect([variant(root, 'review-request-changes'), variant(root, 'review-approve')]).toEqual(['primary', 'secondary']);

      TestBed.resetTestingModule();
      handedIn = {...(readyFixture as JobResult), verdict: {state: 'look', reasons: [{code: 'nothing_to_check', count: 1}]}};
      root = await render();
      expect([variant(root, 'review-request-changes'), variant(root, 'review-approve')]).toEqual(['secondary', 'secondary']);
    });

    it('recommends another try when the result did not load, and says when that failed too', async () => {
      const root = await render();
      const page = fixture.componentInstance;
      api['getJobResult'].mockReturnValue(throwError(() => ({status: 503})));
      page.refresh();
      fixture.detectChanges();
      expect(variant(root, 'result-retry')).toBe('primary');
      expect(variant(root, 'review-approve')).toBe('secondary');
      expect(root.querySelector('[data-testid="review-approve"] .labels > :not(.unused)')?.textContent?.trim()).toBe(
        en.jobResult.decision.approveAnyway,
      );
      expect(root.textContent).not.toContain(en.jobResult.failed.again);

      const answer = new Subject<JobResult>();
      api['getJobResult'].mockReturnValue(answer);
      page.retry();
      fixture.detectChanges();
      // What failed stays on the page until there is an answer.
      expect(page.retrying()).toBe(true);
      expect(root.textContent).toContain(en.jobResult.failed.title);
      answer.error({status: 503});
      fixture.detectChanges();
      expect(page.retrying()).toBe(false);
      expect(root.textContent).toContain(en.jobResult.failed.again);
    });

    it('says beforehand that an open pull request stands in the way', async () => {
      handedIn = readyFixture as JobResult;
      mayCompleteUnmergedPr = false;
      let root = await render();
      const note = () => root.querySelector('[data-testid="review-merge-first"]');
      expect(note()?.textContent).toContain('Merge pull request #1 before you approve.');
      expect(variant(root, 'review-approve')).toBe('secondary');

      TestBed.resetTestingModule();
      root = await render(undefined, {...OPEN_STATUS, state: 'closed'});
      expect(note()?.textContent).toContain('closed without being merged');

      TestBed.resetTestingModule();
      root = await render(undefined, {...OPEN_STATUS, state: 'merged'});
      expect(note()).toBeNull();
      expect(variant(root, 'review-approve')).toBe('primary');

      TestBed.resetTestingModule();
      mayCompleteUnmergedPr = true;
      root = await render();
      expect(note()).toBeNull();
    });

    it('says in the bar why the server refused, or in a toast once another job is open', async () => {
      handedIn = readyFixture as JobResult;
      const root = await render();
      const page = fixture.componentInstance;
      const answer = new Subject<null>();
      let refuse = (_reason: string) => {};
      api['approveJob'].mockImplementation((_id: string, _notes: unknown, options: {refused: typeof refuse}) => {
        refuse = options.refused;
        return answer;
      });
      const reason = 'Pull request #1 is open, not merged.';
      page.approveJob();
      refuse(reason);
      answer.next(null);
      fixture.detectChanges();
      expect(root.querySelector('.message')?.textContent).toContain(`The job could not be approved. ${reason}`);
      expect(root.querySelector('.message')?.getAttribute('role')).toBe('alert');
      expect(toast.danger).not.toHaveBeenCalled();

      page.approveJob();
      await openAnother();
      refuse(reason);
      answer.next(null);
      expect(toast.danger).toHaveBeenCalledWith(reason);
      expect(page.resultMessage()).toBeNull();
    });

    it('shows how the job stands now when a Resume was refused', async () => {
      heldBy = 'operator';
      const root = await render({}, null, undefined, {status: 'paused'});
      const page = fixture.componentInstance;
      // The server gave the job its end back while it refused.
      api['getJob'].mockReturnValue(of(reviewJob({}, {status: 'cancelled'})));
      api['resumeJob'].mockImplementation((_id: string, _text: unknown, _agent: unknown, options: {refused: (why: string) => void}) => {
        options.refused('It is being cleaned up.');
        return of(null);
      });
      page.continueJob();
      fixture.detectChanges();
      expect(page.job()?.status).toBe('cancelled');
      expect(root.querySelector('.message')?.textContent).toContain('It is being cleaned up.');
    });

    it('shows a knowledge note and a pull request in words, with nothing to download', async () => {
      const elsewhere = {
        status: 'not_checked', media_type: null, byte_size: null, file_count: null, preview: null, required: true,
      } as const;
      handedIn = {
        ...(readyFixture as JobResult),
        evidence: [],
        deliverables: [
          {...elsewhere, id: 'dl_kb', path: 'kb:decision-log', name: 'decision-log', type: 'note', reason: 'knowledge_note'},
          {...elsewhere, id: 'dl_pr', path: 'pr:Acme/WidgetShop', name: 'Acme/WidgetShop', type: 'pull_request', reason: 'pull_request'},
        ],
      };
      const root = await render();
      const {items} = root.querySelector('app-job-result-desk') as unknown as {items: DeskItem[]};
      expect(items.map((item) => [item.name, item.preview, item.downloadable, en.jobResult.item[item.noteKey as 'pull_request'].text])).toEqual([
        ['decision-log', null, false, "Find it in the project's knowledge base."],
        ['Acme/WidgetShop', null, false, 'Open it under Next steps.'],
      ]);
    });

    it('keeps what was being written for a job until it is sent', async () => {
      handedIn = readyFixture as JobResult;
      await render();
      const page = fixture.componentInstance;
      page.openFeedback();
      page.feedbackText = 'Use the new';
      await openAnother();
      expect([page.feedbackText, page.feedbackOpen()]).toEqual(['', false]);
      page.currentJobId.set(JOB_ID);
      await fixture.whenStable();
      fixture.detectChanges();
      expect([page.feedbackText, page.feedbackOpen()]).toEqual(['Use the new', true]);

      // Sent, but answered only after another job was opened.
      const answer = new Subject<unknown>();
      api['resumeJob'].mockReturnValue(answer);
      page.continueWithFeedback();
      page.currentJobId.set(OTHER_ID);
      await fixture.whenStable();
      answer.next({status: 'processing'});
      page.currentJobId.set(JOB_ID);
      await fixture.whenStable();
      expect([page.feedbackText, page.feedbackOpen()]).toEqual(['', false]);
    });

    it('drops the draft of someone who cancelled', async () => {
      handedIn = readyFixture as JobResult;
      await render();
      const page = fixture.componentInstance;
      page.openFeedback();
      page.feedbackText = 'Never mind';
      page.closeFeedback();
      await openAnother();
      page.currentJobId.set(JOB_ID);
      await fixture.whenStable();
      expect([page.feedbackText, page.feedbackOpen()]).toEqual(['', false]);
    });

    it('tells someone who cannot see it that the next job, or a new result, is there', async () => {
      handedIn = readyFixture as JobResult;
      const root = await render();
      const page = fixture.componentInstance;
      const said = () => root.querySelector('[data-testid="review-announcement"]')?.textContent?.trim();
      // The first job is read with the page.
      expect(said()).toBe('');
      await openAnother();
      expect(said()).toContain(page.title());
      expect(said()).toContain(en.jobResult.verdict.waiting.ready);
    });

    it('reads a job once per selection', async () => {
      // `loadJob` reads the job it replaces; tracked, every load would start another.
      await render();
      expect(api['getJob']).toHaveBeenCalledTimes(1);
    });
  });

  it('asks for no verdict on a cancelled job, but lets it go on', async () => {
    const root = await render(undefined, OPEN_STATUS, {
      requested_backend: 'vm', assigned_backend: 'vm', effective_backend: null,
      state: 'waiting', failure: 'vm_runtime_not_ready',
    }, {status: 'cancelled'});

    expect(root.querySelector('[data-testid="review-approve"]')).toBeNull();
    expect(root.querySelector('[data-testid="review-restart"]')).not.toBeNull();
  });

  // The stop of a phase stays on a job that was cancelled there, and the server
  // then refuses a Resume without feedback.
  it.each([
    {status: 'cancelled', freeze_data: {freeze_type: 'phase_boundary'}},
    {status: 'failed', freeze_data: JSON.stringify({freeze_type: 'phase_boundary'})},
    {status: 'paused', freeze_data: {freeze_type: 'phase_boundary'}},
  ] as Partial<Job>[])('goes on only with feedback after a phase, when it is $status', async (stopped) => {
    heldBy = 'operator';
    const root = await render(undefined, OPEN_STATUS, undefined, stopped);
    const feedback = root.querySelector('[data-testid="review-request-changes"]');

    expect(root.querySelector('[data-testid="review-restart"]')).toBeNull();
    expect((feedback as unknown as {variant: string}).variant).toBe('primary');
    expect(root.querySelector('.dock-note')?.textContent).toBe(en.jobResult.decision.noteFeedback);

    fixture.componentInstance.feedbackText = 'Go on with the second phase.';
    fixture.componentInstance.continueWithFeedback();
    expect(api['resumeJob']).toHaveBeenCalledWith(
      JOB_ID, 'Go on with the second phase.', undefined, expect.anything(),
    );
  });

  it('still goes on without feedback after any other stop', async () => {
    const root = await render(undefined, OPEN_STATUS, undefined, {
      status: 'cancelled', freeze_data: {freeze_type: 'job_complete'},
    });
    expect((root.querySelector('[data-testid="review-restart"]') as unknown as {variant: string}).variant).toBe('primary');
    expect(root.querySelector('.dock-note')?.textContent).toBe(en.jobResult.decision.noteEnded);
  });

  it('says why a job waits for its VM, and keeps up with it', async () => {
    vi.useFakeTimers();
    try {
      const vm = {requested_backend: 'vm', assigned_backend: 'vm', effective_backend: null, state: 'waiting'} as Job['workspace_contract'];
      const root = await render({}, null, vm, {status: 'created'});
      const reason = () => root.querySelector('[data-testid="result-reason"]')?.textContent;
      expect(reason()).toBeUndefined();

      api['getJob'].mockReturnValue(of({
        ...reviewJob({}, {status: 'created', error_message: 'The VM controller cannot be reached.'}), workspace_contract: vm,
      }));
      vi.advanceTimersByTime(8_000);
      fixture.detectChanges();
      expect(reason()).toBe('The VM controller cannot be reached.');
    } finally {
      vi.useRealTimers();
    }
  });

  it('lets a held job go on, and leaves a queued one to the dispatcher', async () => {
    heldBy = 'operator';
    let root = await render(undefined, OPEN_STATUS, undefined, {status: 'paused'});
    expect(root.querySelector('[data-testid="review-restart"]')).not.toBeNull();
    expect(root.querySelector('.byline app-badge')!.textContent).not.toContain('jobResult.queued');

    TestBed.resetTestingModule();
    heldBy = null;
    root = await render(undefined, OPEN_STATUS, undefined, {status: 'paused'});
    expect(root.querySelector('[data-testid="review-restart"]')).toBeNull();
    expect(root.querySelector('.byline app-badge')!.textContent).toContain('Waiting for an agent');
  });

  it('lets a failed job start over with other settings, and recommends no guess', async () => {
    const root = await render(undefined, OPEN_STATUS, undefined, {
      status: 'failed', project_id: 'project-1', error_message: 'The model `night-owl-2` cannot be used.',
    });
    // A name between backticks is code, not punctuation.
    expect(root.querySelector('[data-testid="result-reason"] code')?.textContent).toBe('night-owl-2');
    expect(root.querySelector('[data-testid="result-reason"]')?.textContent).not.toContain('`');
    expect((root.querySelector('[data-testid="review-restart"]') as unknown as {variant: string}).variant).toBe('secondary');
    expect(root.querySelector('[data-testid="review-start-over"]')).not.toBeNull();
    fixture.componentInstance.startOver();
    expect(artifacts.reset).toHaveBeenCalled();
    expect(artifacts.description()).toBe('Design the Hotel Rheinland theme');
    expect(router.navigate).toHaveBeenCalledWith(['/jobs/new'], {queryParams: {project: 'project-1'}});
  });

  // A Resume clears the old error, so a text on a paused job is a current one.
  // Nobody holds these: the server goes on by itself and answers a Resume with 409,
  // or tries on every pass anyway.
  it.each([
    'The VM of this job stopped answering. SRW is replacing it; the files stay on its disk.',
    "This job can't start: SRW can't confirm whether the disk of its last VM was kept or deleted. An operator has to look at it.",
  ])('says why a paused job that nobody holds does not go on, and offers no Continue: %s', async (why) => {
    const root = await render({}, OPEN_STATUS, undefined, {status: 'paused', error_message: why});
    const badge = root.querySelector('.byline app-badge')!.textContent!;
    expect(badge).toContain(en.jobs.status.paused);
    expect(badge).not.toContain(en.jobResult.queued);
    expect(root.querySelector('[data-testid="result-reason"]')?.textContent).toBe(why);
    expect(root.querySelector('[data-testid="review-restart"]')).toBeNull();
    expect(root.querySelector('[data-testid="review-request-changes"]')).toBeNull();
  });

  it('offers Continue when the start of the VM has stopped and only a Resume tries again', async () => {
    const message = 'VM creation paused because its result could not be verified.';
    const stopped = (resumable: boolean) => ({
      status: 'paused', error_message: message, vm_creation: {state: 'attention', message, resumable} as Job['vm_creation'],
    }) as const;
    let root = await render({}, OPEN_STATUS, undefined, stopped(true));
    expect(root.querySelector('[data-testid="result-reason"]')?.textContent).toBe(message);
    expect(root.querySelector('[data-testid="review-restart"]')).not.toBeNull();

    TestBed.resetTestingModule();
    root = await render({}, OPEN_STATUS, undefined, stopped(false));
    expect(root.querySelector('[data-testid="review-restart"]')).toBeNull();
  });

  it.each([
    ['its workspace did not come back', {workspace_lifecycle: {state: 'wake_held', reason_code: 'restore_failed'}},
      en.jobs.lifecycle.reason.restoreFailed],
    ['its container did not start in time', {workspace_creation: {
      stage: 'readiness', state: 'attention', reason_code: 'ssh_deadline', readiness_deadline_at: null, exit_code: null, automatic_retries_left: 0,
    }}, en.workspaceCreation.sshDeadline],
    ['its project was archived', {freeze_data: JSON.stringify({freeze_type: 'project_archived'})}, en.jobs.detail.projectArchived],
  ] as [string, Partial<Job>, string][])('says why a paused job goes on only by Continue: %s', async (_what, state, why) => {
    // Nobody holds it, so the hold does not say that it waits for a person.
    const root = await render({}, OPEN_STATUS, undefined, {status: 'paused', ...state});
    expect(root.querySelector('.byline app-badge')!.textContent).toContain(en.jobs.status.paused);
    expect(root.querySelector('[data-testid="result-waits"]')?.textContent).toBe(why);
    expect(root.querySelector('[data-testid="review-restart"]')).not.toBeNull();
  });

  it('leads a job that asks for a VM to its request', async () => {
    const root = await render({}, OPEN_STATUS, undefined, {
      status: 'paused', freeze_data: JSON.stringify({freeze_type: 'vm_upgrade_required', command: 'sudo dnf install gcc'}),
      pending_approval_request_id: 'request-1',
    });
    expect(root.querySelector('.byline app-badge')!.textContent).toContain(en.jobs.status.waiting_approval);
    const request = root.querySelector('[data-testid="review-vm-upgrade"]')!;
    expect(request.textContent).toContain('sudo dnf install gcc');
    expect(root.querySelector('[data-testid="review-restart"]')).toBeNull();
    expect(root.querySelector('[data-testid="review-without-vm"]')).toBeNull();
    request.querySelector('[data-testid="review-open-request"]')!.dispatchEvent(new CustomEvent('clicked'));
    expect(router.navigate).toHaveBeenCalledWith(['/inbox'], {queryParams: {sudo: 'request-1'}});
  });

  it('takes a request for a root command for no question about a VM', async () => {
    heldBy = 'public_pause';
    const root = await render({}, OPEN_STATUS, undefined, {status: 'paused', error_message: null, pending_approval_request_id: 'request-1'});
    expect(root.querySelector('.byline app-badge')!.textContent).toContain(en.jobs.status.paused);
    expect(root.querySelector('[data-testid="review-vm-upgrade"]')).toBeNull();
    expect(root.querySelector('[data-testid="review-restart"]')).not.toBeNull();
  });

  it('notices that the parent of a subjob goes on, and asks for no progress of a job that runs', async () => {
    vi.useFakeTimers();
    try {
      const waits = {status: 'paused', error_message: null} as const;
      heldByJob = 'parent-1';
      const root = await render({}, null, undefined, waits);
      const said = () => root.querySelector('[data-testid="result-waits"]')?.textContent;
      const parent = () => {
        root.querySelector('[data-testid="review-open-parent"]')!.dispatchEvent(new CustomEvent('clicked'));
        return router.navigate.mock.lastCall![1].queryParams.job;
      };
      const next = (progress: unknown) => {
        api['getJobProgress'].mockReturnValue(of(progress));
        vi.advanceTimersByTime(8_000);
        fixture.detectChanges();
      };
      expect([said(), parent()]).toEqual([en.jobs.detail.parentStopped, 'parent-1']);
      next({held_by: null, held_by_job_id: 'grandparent-1'});
      expect([said(), parent()]).toEqual([en.jobs.detail.parentStopped, 'grandparent-1']);
      // An answer that does not come changes nothing on the page.
      next(null);
      expect(said()).toBe(en.jobs.detail.parentStopped);
      next({held_by: null, held_by_job_id: null});
      expect(said()).toBeUndefined();
      expect(root.querySelector('.byline app-badge')!.textContent).toContain(en.jobResult.queued);

      api['getJob'].mockReturnValue(of(reviewJob({}, {status: 'processing'})));
      next({held_by: null});
      const asked = api['getJobProgress'].mock.calls.length;
      vi.advanceTimersByTime(60_000);
      expect(api['getJobProgress']).toHaveBeenCalledTimes(asked);
    } finally {
      vi.useRealTimers();
    }
  });

  it('leads a subjob that waits for a stopped parent to that parent', async () => {
    heldByJob = 'parent-1';
    // Also while its VM waits for a place, which it can have only after that.
    const root = await render({}, OPEN_STATUS, undefined, {status: 'paused', error_message: null, parent_job_id: 'middle-1', vm_creation: {
      state: 'reconciling', message: 'Waiting for VM capacity.', resumable: false, wait: {kind: 'resource', since: null},
    } as Job['vm_creation']});
    expect(root.querySelector('.byline app-badge')!.textContent).toContain(en.jobs.status.paused);
    expect(root.querySelector('[data-testid="result-waits"]')?.textContent).toBe(en.jobs.detail.parentStopped);
    expect(root.querySelector('[data-testid="review-restart"]')).toBeNull();
    root.querySelector('[data-testid="review-open-parent"]')!.dispatchEvent(new CustomEvent('clicked'));
    expect(router.navigate).toHaveBeenCalledWith(['/jobs/review'], {queryParams: {job: 'parent-1'}});
  });

  it('says that an administrator has to release a report that is parked', async () => {
    heldBy = 'completion_report_parked';
    const root = await render({}, OPEN_STATUS, undefined, {status: 'paused', error_message: 'An older reason.'});
    expect(root.querySelector('.byline app-badge')!.textContent).toContain(en.jobs.status.paused);
    expect(root.querySelector('[data-testid="result-waits"]')?.textContent).toBe(en.jobs.detail.reportParked);
    expect(root.querySelector('[data-testid="review-restart"]')).toBeNull();
    expect(root.querySelector('[data-testid="review-open-parent"]')).toBeNull();
  });

  it('says that the last workspace of a job has not stopped yet', async () => {
    const root = await render({}, OPEN_STATUS, undefined, {
      status: 'paused', error_message: null, workspace_lifecycle: {state: 'suspended', reason_code: 'last_pod_stopping'},
    });
    expect(root.querySelector('.byline app-badge')!.textContent).toContain(en.jobs.lifecycle.state.waking);
    expect(root.querySelector('[data-testid="result-waits"]')?.textContent).toBe(en.jobs.lifecycle.reason.lastPodStopping);
    expect(root.querySelector('[data-testid="review-restart"]')).toBeNull();
  });

  it('offers no Continue while nobody knows what the last command did', async () => {
    heldBy = 'worker_execution_outcome_unknown';
    const why = 'Execution was interrupted and the command outcome is unknown. Resume is blocked.';
    const root = await render({}, OPEN_STATUS, undefined, {status: 'paused', error_message: why});
    expect(root.querySelector('.byline app-badge')!.textContent).toContain(en.jobs.status.paused);
    expect(root.querySelector('[data-testid="result-reason"]')?.textContent).toBe(why);
    expect(root.querySelector('[data-testid="review-restart"]')).toBeNull();
  });

  it('says that the VM of a resumed job starts, as the jobs list does', async () => {
    const message = 'Waiting for VM capacity.';
    const creation = {
      state: 'reconciling', message, resumable: false,
      wait: {kind: 'resource', since: null, size_nonfit: false, guest_vcpus: 4, guest_memory_bytes: 8 * 1024 ** 3},
    } as Job['vm_creation'];
    // The server fills an empty error with the message of the creation.
    const root = await render({}, OPEN_STATUS, undefined, {status: 'paused', error_message: message, vm_creation: creation});
    expect(root.querySelector('.byline app-badge')!.textContent).toContain(en.jobs.lifecycle.state.waking);
    expect((root.querySelector('app-vm-creation-wait') as unknown as {creation: unknown}).creation).toBe(creation);
    expect(root.textContent).not.toContain(message);
    expect(root.querySelector('[data-testid="review-restart"]')).toBeNull();
  });

  it('says why a held job is paused, and lets it go on', async () => {
    heldBy = 'operator';
    const root = await render(undefined, OPEN_STATUS, undefined, {status: 'paused', error_message: 'The model cannot be used.'});
    expect(root.querySelector('[data-testid="result-reason"]')?.textContent).toBe('The model cannot be used.');
    expect(root.querySelector('[data-testid="review-restart"]')).not.toBeNull();
  });

  it('says that a resumed job waits for the storage of its last run, not for an agent', async () => {
    vi.useFakeTimers();
    try {
      const resumed = {status: 'paused', error_message: null} as const;
      const root = await render({}, null, undefined, resumed);
      const badge = () => root.querySelector('.byline app-badge')!.textContent!.trim();
      expect(badge()).toBe(en.jobResult.queued);

      api['getJob'].mockReturnValue(of(reviewJob({}, {
        ...resumed, workspace_lifecycle: {state: 'waking', reason_code: 'last_volume_busy'},
      })));
      vi.advanceTimersByTime(8_000);
      fixture.detectChanges();
      expect(badge()).toBe(en.jobs.lifecycle.state.waking);
      expect(root.querySelector('[data-testid="result-waits"]')?.textContent).toBe(en.jobs.lifecycle.reason.lastVolumeBusy);
      expect(root.querySelector('[data-testid="review-restart"]')).toBeNull();
    } finally {
      vi.useRealTimers();
    }
  });

  it('offers no way on for a job that cannot be resumed', async () => {
    const root = await render(undefined, OPEN_STATUS, undefined, {
      status: 'failed', completion_outcome_kind: 'blocked_undelivered',
    });

    expect(root.querySelector('.dock')).toBeNull();
  });

  describe("the agent's own words", () => {
    let saved: {download: string; blob: Blob}[];

    beforeEach(() => {
      saved = [];
      let blob: Blob;
      vi.spyOn(URL, 'createObjectURL').mockImplementation((value) => {
        blob = value as Blob;
        return 'blob:file';
      });
      vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function (
        this: HTMLAnchorElement,
      ) {
        saved.push({download: this.download, blob});
      });
    });

    afterEach(() => vi.restoreAllMocks());

    const link = (root: HTMLElement) =>
      root.querySelector<HTMLButtonElement>('[data-testid="result-summary"] markdown button')!;

    it('shows the summary and the notes as Markdown, without active content', async () => {
      frozen = {
        summary: '| City | Rooms |\n| --- | --- |\n| Bonn | 42 |\n\n<img src=x onerror=alert(1)>',
        notes: 'Prices are **net**.',
      };
      const root = await render();
      const summary = root.querySelector('[data-testid="result-summary"] markdown');

      expect(summary?.querySelector('table td')?.textContent).toBe('Bonn');
      expect(summary?.textContent).not.toContain('|');
      expect(summary?.querySelector('[onerror]')).toBeNull();
      expect(root.querySelector('[data-testid="result-notes"] markdown strong')?.textContent).toBe('net');
    });

    it('saves a file the summary links to', async () => {
      frozen = {summary: 'See [the report](output/report.md).'};
      const root = await render();
      api['downloadJobFile'].mockReturnValue(of(new Blob(['# Zimmer für Köln'])));

      link(root).click();
      await fixture.whenStable();

      expect(saved.map((file) => file.download)).toEqual(['report.md']);
      expect(await bytesOf(saved[0].blob)).toEqual([...new TextEncoder().encode('# Zimmer für Köln')]);
    });

    it('saves a linked binary file with its own name and bytes', async () => {
      frozen = {summary: 'See [the offer](repo/output/offer.docx).'};
      const root = await render();
      const bytes = [0x50, 0x4b, 0x03, 0x04, 0xff, 0x00];
      api['downloadJobFile'].mockReturnValue(of(new Blob([new Uint8Array(bytes)])));

      link(root).click();
      await fixture.whenStable();

      expect(api['downloadJobFile']).toHaveBeenCalledWith(JOB_ID, 'output/offer.docx');
      expect(saved.map((file) => file.download)).toEqual(['offer.docx']);
      expect(await bytesOf(saved[0].blob)).toEqual(bytes);
      expect(toast.danger).not.toHaveBeenCalled();
    });

    it.each([
      ['a missing file', 404, "output/big.zip couldn't be downloaded."],
      ['a file the Git server sends without content', 413, "output/big.zip is too large to download here (the limit is 50 MB)."],
    ])('says that %s could not be downloaded', async (_what, status, words) => {
      frozen = {summary: 'See [all of it](output/big.zip).'};
      const root = await render();
      api['downloadJobFile'].mockReturnValue(throwError(() => new HttpErrorResponse({status})));

      link(root).click();
      await fixture.whenStable();

      expect(saved).toEqual([]);
      expect(toast.danger).toHaveBeenCalledWith(words);
    });
  });

  describe('a task the agent could not do', () => {
    const HEADLINE = 'The agent says it could not do the task';
    const said = (root: HTMLElement) =>
      [...root.querySelectorAll('[data-testid="task-not-done"]')].map((line) => line.textContent?.trim());

    it('is a problem and said first, whatever the server makes of the files', async () => {
      handedIn = readyFixture as JobResult;
      frozen = {summary: 'No shell tool.', confidence: 0, task_status: 'could_not_do'};
      const root = await render();
      const verdict = root.querySelector('[data-testid="result-verdict"]');

      expect(verdict?.getAttribute('data-state')).toBe('problem');
      expect(verdict?.querySelector('.verdict-title')?.textContent?.trim()).toBe(HEADLINE);
      expect(said(root)).toEqual([HEADLINE]);
      expect(fixture.componentInstance.advice()).toBe('changes');
    });

    it('is said once when the server counts it too, and still after the review', async () => {
      const known: JobResult = {
        ...(readyFixture as JobResult),
        verdict: {state: 'problem', reasons: [{code: 'could_not_do', count: 1}]},
      };
      handedIn = known;
      frozen = {summary: 'No shell tool.', task_status: 'could_not_do'};
      let root = await render();
      expect(said(root)).toEqual([HEADLINE]);
      expect(root.textContent).not.toContain('could_not_do');

      TestBed.resetTestingModule();
      root = await render(undefined, OPEN_STATUS, undefined, {status: 'completed'});
      expect(said(root)).toEqual([`Done, but ${en.jobResult.headline.could_not_do}`]);
      expect(root.textContent).not.toContain('could_not_do');
    });

    it('is said above the summary when there is no verdict to say it', async () => {
      frozen = {summary: 'No shell tool.', task_status: 'could_not_do'};
      const root = await render();
      expect(said(root)).toEqual([en.jobReview.taskNotDone]);
      expect(root.querySelector('[data-testid="result-summary"] [data-testid="task-not-done"]')).not.toBeNull();
    });

    it('is not said a second time by the reason of a failed job', async () => {
      handedIn = {
        ...(readyFixture as JobResult),
        summary: 'No shell tool.\n\nNothing was changed.',
        verdict: {state: 'problem', reasons: [{code: 'could_not_do', count: 1}]},
      };
      const reasonOf = async (error_message: string) => {
        TestBed.resetTestingModule();
        const root = await render(undefined, OPEN_STATUS, undefined, {status: 'failed', error_message});
        expect(said(root)).toEqual([en.jobReview.taskNotDone]);
        return root.querySelector('[data-testid="result-reason"]')?.textContent;
      };
      expect(await reasonOf(`The agent could not do the task: ${handedIn.summary}`)).toBeUndefined();
      // Anything else is news.
      expect(await reasonOf('The workspace ran out of memory.')).toBe('The workspace ran out of memory.');
    });

    it('is not said of an agent that is only unsure', async () => {
      handedIn = readyFixture as JobResult;
      frozen = {summary: 'Unsure about the result.', confidence: 0};
      const root = await render();
      expect(said(root)).toEqual([]);
      expect(root.querySelector('[data-testid="result-verdict"]')?.getAttribute('data-state')).toBe('ready');
    });
  });

  describe('a stop that goes on by an approval', () => {
    const press = (root: HTMLElement, id: string) =>
      root.querySelector(`[data-testid="${id}"]`)!.dispatchEvent(new CustomEvent('clicked'));

    it('approves a finished phase with one click, and resumes only with feedback', async () => {
      frozen = {summary: 'Plan', freeze_type: 'phase_boundary', phase_type: 'strategic', phase_number: 0};
      const root = await render();
      api['approveJob'].mockReturnValue(of({status: 'queued'}));
      expect(root.querySelector('[data-testid="review-approve-phase"]')?.textContent?.trim()).toBe(
        'Approve and continue',
      );
      fixture.componentInstance.continueWithFeedback();
      expect(api['resumeJob']).not.toHaveBeenCalled();

      press(root, 'review-approve-phase');
      expect(api['approveJob']).toHaveBeenCalledExactlyOnceWith(JOB_ID, undefined, expect.objectContaining({announce: false}));
      expect(api['resumeJob']).not.toHaveBeenCalled();
      // The job is not complete, so the page does not say so.
      expect(fixture.componentInstance.resultMessage()).toBe(en.jobReview.messages.continuing);
    });

    it('goes on without a VM by an approval: a Resume would need feedback', async () => {
      frozen = {freeze_type: 'vm_upgrade_required', command: 'sudo true'};
      const root = await render();
      press(root, 'review-without-vm');
      expect(api['approveJob']).toHaveBeenCalledOnce();
      expect(api['resumeJob']).not.toHaveBeenCalled();
      expect(fixture.componentInstance.resultMessage()).toBe(en.jobReview.messages.continuing);
    });
  });

  describe('files that are not saved', () => {
    const KEPT = {status: 'failed', workspace_lifecycle: {
      state: 'unsaved', reason_code: 'snapshot_failed',
      next_retry_at: '2026-12-25T10:00:00Z', kept_until: '2026-12-27T10:00:00Z',
    }} as Partial<Job>;
    const row = (root: HTMLElement, id: string) =>
      root.querySelector(`[data-testid="${id}"]`)?.textContent?.replace(/\s+/g, ' ').trim();

    /** The server's `409 workspace_files_not_saved`, until the files are given up. */
    function refuseUnsaved(): void {
      api['resumeJob'].mockImplementation((_id: string, _text: unknown, _agent: unknown, options: {unsaved: () => void; discard?: boolean}) => {
        if (options.discard) return of({status: 'queued'});
        options.unsaved();
        return of(null);
      });
    }

    it('are said beside the workspace, with the next try and the end', async () => {
      const root = await render({}, null, undefined, KEPT);
      const text = row(root, 'result-files-unsaved')!;
      expect(text).toContain(en.jobs.lifecycle.state.unsaved);
      expect(text).toContain(en.jobs.lifecycle.nextRetry);
      expect(text).toContain('is deleted then');
      expect(text).toContain('2026');
      expect(row(root, 'result-files-kept')).toBeUndefined();
    });

    it('have no date when the workspace is not deleted by itself', async () => {
      const root = await render({}, null, undefined, {
        ...KEPT, workspace_lifecycle: {state: 'unsaved', reason_code: 'snapshot_failed', kept_until: null},
      });
      const text = row(root, 'result-files-unsaved')!;
      expect(text).toContain(en.jobs.lifecycle.keptForGood);
      expect(text).not.toMatch(/\d/);
    });

    it('are not said to be kept while their volume is being deleted', async () => {
      const root = await render({}, null, undefined, {
        ...KEPT, workspace_lifecycle: {state: 'unsaved', reason_code: 'volume_being_deleted', kept_until: null},
      });
      const text = row(root, 'result-files-unsaved')!;
      expect(text).toContain(en.jobs.lifecycle.reason.volumeBeingDeleted);
      expect(text).not.toContain(en.jobs.lifecycle.keptForGood);
    });

    it('show until when saved files are kept, in a finished job', async () => {
      const root = await render({}, null, undefined, {
        status: 'completed', snapshot_kept_until: '2027-01-08T10:00:00Z',
      });
      expect(row(root, 'result-files-kept')).toContain(`${en.jobs.detail.filesKeptUntil}: `);
      // A year from now is not this week.
      expect(row(root, 'result-files-kept')).toContain('2027');
      expect(row(root, 'result-files-unsaved')).toBeUndefined();
    });

    it('are given up only by someone who was asked', async () => {
      await render({}, null, undefined, KEPT);
      const page = fixture.componentInstance;
      refuseUnsaved();

      page.continueJob();
      expect(page.unsavedResume()).not.toBeNull();
      expect(page.isResuming()).toBe(false);
      expect(page.resultMessage()).toBeNull();
      expect(api['resumeJob'].mock.calls[0][3].discard).toBeUndefined();

      page.keepUnsavedFiles();
      expect(page.unsavedResume()).toBeNull();
      expect(api['resumeJob']).toHaveBeenCalledTimes(1);

      page.continueJob();
      page.resumeWithoutUnsavedFiles();
      page.resumeWithoutUnsavedFiles();
      expect(api['resumeJob']).toHaveBeenCalledTimes(3);
      expect(api['resumeJob'].mock.calls[2][3].discard).toBe(true);
      expect(page.resultMessage()).toBe(en.jobReview.messages.continuing);
    });

    it('are asked about with the feedback kept, which is then sent', async () => {
      await render({}, null, undefined, KEPT);
      const page = fixture.componentInstance;
      refuseUnsaved();
      page.openFeedback();
      page.feedbackText = 'Use the new logo.';

      page.continueWithFeedback();
      expect(page.feedbackOpen()).toBe(true);
      expect(page.feedbackText).toBe('Use the new logo.');

      page.resumeWithoutUnsavedFiles();
      expect(api['resumeJob']).toHaveBeenLastCalledWith(
        JOB_ID, 'Use the new logo.', undefined, expect.objectContaining({discard: true}),
      );
      expect(page.sentFeedback()).toBe('Use the new logo.');
    });

    it('read the job again when giving them up was refused', async () => {
      await render({}, null, undefined, KEPT);
      const page = fixture.componentInstance;
      refuseUnsaved();
      page.continueJob();
      api['resumeJob'].mockImplementation((_id: string, _text: unknown, _agent: unknown, options: {refused: (why: string) => void}) => {
        options.refused('It is being cleaned up.');
        return of(null);
      });
      const reads = api['getJob'].mock.calls.length;
      page.resumeWithoutUnsavedFiles();
      expect(page.resultMessage()).toContain('It is being cleaned up.');
      expect(api['getJob'].mock.calls.length).toBe(reads + 1);
    });

    it('leave the question open while the job is read again', async () => {
      await render({}, null, undefined, KEPT);
      const page = fixture.componentInstance;
      refuseUnsaved();
      const reads = api['getJob'].mock.calls.length;
      page.continueJob();
      expect(api['getJob'].mock.calls.length).toBe(reads + 1);
      expect(page.unsavedResume()).not.toBeNull();
    });

    it('never ask about a job that is no longer on the page', async () => {
      await render({}, null, undefined, KEPT);
      const page = fixture.componentInstance;
      const answer = new Subject<null>();
      let unsaved = () => {};
      api['resumeJob'].mockImplementation((_id: string, _text: unknown, _agent: unknown, options: {unsaved: () => void}) => {
        unsaved = options.unsaved;
        return answer;
      });
      page.continueJob();
      page.currentJobId.set('7b1f0c52-55e7-4f0e-9c57-0c3a4c1a2b3d');
      await fixture.whenStable();
      unsaved();
      answer.next(null);
      expect(page.unsavedResume()).toBeNull();
      expect(toast.danger).toHaveBeenCalledWith(en.jobs.unsavedResume.title);
    });
  });

  describe('Open IDE takes the path of the tier the contract assigns', () => {
    const CONTAINER = {requested_backend: 'sandbox', assigned_backend: 'sandbox', effective_backend: null,
      state: 'waiting', failure: 'sandbox_runtime_not_ready'} as Job['workspace_contract'];
    const VM = {requested_backend: 'vm', assigned_backend: 'vm', effective_backend: null,
      state: 'waiting', failure: 'vm_runtime_not_ready'} as Job['workspace_contract'];

    function tab() {
      return {
        opener: null, document: {title: '', body: {textContent: ''}},
        location: {href: ''}, close: vi.fn(), closed: false,
      };
    }

    it('a container job whose workspace is asleep takes the container path, not the VM start', async () => {
      await render(undefined, OPEN_STATUS, CONTAINER, {workspace_lifecycle: {state: 'suspended'}});
      const opened = vi.spyOn(window, 'open').mockReturnValue(tab() as unknown as Window);
      try {
        fixture.componentInstance.openIde();
        expect(api['getIdeSession']).toHaveBeenCalledWith(JOB_ID);
        expect(api['startIdeSession']).not.toHaveBeenCalled();
        expect(opened).not.toHaveBeenCalled();
        expect(fixture.componentInstance.resultMessage()).toBe('No workspace to open');
      } finally {
        opened.mockRestore();
      }
    });

    it.each(['waking', 'releasing', 'wake_held'] as const)(
      'a container job in state %s takes the container path too',
      async state => {
        await render(undefined, OPEN_STATUS, CONTAINER, {workspace_lifecycle: {state}});
        const opened = vi.spyOn(window, 'open').mockReturnValue(tab() as unknown as Window);
        try {
          fixture.componentInstance.openIde();
          expect(api['getIdeSession']).toHaveBeenCalledWith(JOB_ID);
          expect(opened).not.toHaveBeenCalled();
        } finally {
          opened.mockRestore();
        }
      },
    );

    it('a VM job with a lifecycle state still takes the VM path', async () => {
      await render(undefined, OPEN_STATUS, VM, {workspace_lifecycle: {state: 'suspended'}});
      const vmTab = tab();
      const opened = vi.spyOn(window, 'open').mockReturnValue(vmTab as unknown as Window);
      try {
        expect(fixture.componentInstance.hasSnapshot()).toBe(true);
        fixture.componentInstance.openIde();
        expect(opened).toHaveBeenCalledWith('', '_blank');
        expect(api['startIdeSession']).toHaveBeenCalledWith(JOB_ID);
        expect(api['getIdeSession']).not.toHaveBeenCalled();
        expect(vmTab.location.href).toContain('/api/ide/vm/proxy/_vm/lease-1/');
      } finally {
        opened.mockRestore();
      }
    });

    it('a container job without a lifecycle state behaves as before', async () => {
      await render(undefined, OPEN_STATUS, CONTAINER, {workspace_lifecycle: null});
      const opened = vi.spyOn(window, 'open').mockReturnValue(tab() as unknown as Window);
      try {
        fixture.componentInstance.openIde();
        expect(api['getIdeSession']).toHaveBeenCalledWith(JOB_ID);
        expect(api['startIdeSession']).not.toHaveBeenCalled();
        expect(opened).not.toHaveBeenCalled();
      } finally {
        opened.mockRestore();
      }
    });

    it('shows the Git note when the IDE opened from Git', async () => {
      await render(undefined, OPEN_STATUS, CONTAINER, {workspace_lifecycle: null});
      api['getIdeSession'].mockReturnValue(of({status: 'active', git_fallback: true, code_server_url: 'u'}));
      const opened = vi.spyOn(window, 'open').mockReturnValue(tab() as unknown as Window);
      try {
        fixture.componentInstance.openIde();
        expect(opened).toHaveBeenCalledWith('u', '_blank');
        expect(fixture.componentInstance.resultMessage()).toBe(en.jobs.ide.fromGit);
        expect(fixture.componentInstance.resultMessage())
          .toBe('Opened from the Git repository. Files that were never pushed are missing.');
        expect(fixture.componentInstance.resultIsError()).toBe(false);
      } finally {
        opened.mockRestore();
      }
    });

    it.each([
      [false, 'This is a copy of the job\'s files: changes', 'active', []],
      [true, `${en.jobs.ide.fromGit} Changes`, 'idle', [{status: 'restoring'}]],
    ] as const)('says that the IDE is a copy and when it goes (from Git: %s)', async (git_fallback, begins, status, before) => {
      await render(undefined, OPEN_STATUS, CONTAINER, {workspace_lifecycle: null});
      for (const answer of before) api['getIdeSession'].mockReturnValueOnce(of(answer));
      api['getIdeSession'].mockReturnValue(of({
        status, code_server_url: 'u', restore_type: 'k8s_container',
        expires_at: '2026-12-25T18:04:59+00:00', ...(git_fallback ? {git_fallback} : {}),
      }));
      const opened = vi.spyOn(window, 'open').mockReturnValue(tab() as unknown as Window);
      vi.useFakeTimers();
      try {
        fixture.componentInstance.openIde();
        vi.advanceTimersByTime(3000);
        expect(opened).toHaveBeenCalledExactlyOnceWith('u', '_blank');
        const note = fixture.componentInstance.resultMessage()!;
        expect(note.startsWith(begins)).toBe(true);
        expect(note).toMatch(/hanges here are not saved, and (the|this) copy is deleted by Dec 25, 2026, .+ at the latest\./);
        expect(note).toContain('commit it, run “git pull --rebase --autostash” and then “git push”; or download it.');
        // Only a copy of the files has a folder "repos".
        expect(note.includes('Files in the folder “repos” can only be downloaded.')).toBe(!git_fallback);
        expect(fixture.componentInstance.resultIsError()).toBe(false);
      } finally {
        vi.useRealTimers();
        opened.mockRestore();
      }
    });

    it('has no note for the IDE of the job\'s own workspace', async () => {
      await render(undefined, OPEN_STATUS, CONTAINER, {workspace_lifecycle: null});
      api['getIdeSession'].mockReturnValue(of({status: 'active', source: 'live_workspace', code_server_url: 'u'}));
      const opened = vi.spyOn(window, 'open').mockReturnValue(tab() as unknown as Window);
      try {
        fixture.componentInstance.openIde();
        expect(opened).toHaveBeenCalledWith('u', '_blank');
        expect(fixture.componentInstance.resultMessage()).toBeNull();
        expect(fixture.componentInstance.resultIsError()).toBe(false);
      } finally {
        opened.mockRestore();
      }
    });

    it('shows the Git note when an IDE that was restoring opens from Git', async () => {
      await render(undefined, OPEN_STATUS, CONTAINER, {workspace_lifecycle: null});
      api['getIdeSession']
        .mockReturnValueOnce(of({status: 'restoring', git_fallback: true}))
        .mockReturnValue(of({status: 'idle', git_fallback: true, code_server_url: 'u'}));
      const opened = vi.spyOn(window, 'open').mockReturnValue(tab() as unknown as Window);
      vi.useFakeTimers();
      try {
        fixture.componentInstance.openIde();
        expect(fixture.componentInstance.resultMessage()).toBeNull();
        vi.advanceTimersByTime(3000);
        expect(opened).toHaveBeenCalledWith('u', '_blank');
        expect(fixture.componentInstance.resultMessage()).toBe(en.jobs.ide.fromGit);
        expect(fixture.componentInstance.resultIsError()).toBe(false);
      } finally {
        vi.useRealTimers();
        opened.mockRestore();
      }
    });

    it.each(['vm', 'pod', 'gitea'])(
      'keeps waiting while a new IDE Pod is not there yet (%s), then opens it',
      async snapshot_type => {
        await render(undefined, OPEN_STATUS, CONTAINER, {workspace_lifecycle: null});
        // After an expired IDE session the server answers `available`, with
        // the source it restores from, until the new Pod exists.
        const starting = of({status: 'available', snapshot_type});
        api['getIdeSession']
          .mockReturnValueOnce(starting).mockReturnValueOnce(starting)
          .mockReturnValueOnce(starting).mockReturnValueOnce(starting)
          .mockReturnValue(of({status: 'active', code_server_url: 'u'}));
        api['startIdeSession'].mockReturnValue(of({status: 'restoring'}));
        const opened = vi.spyOn(window, 'open').mockReturnValue(null);
        vi.useFakeTimers();
        try {
          const page = fixture.componentInstance;
          page.openIde();
          vi.advanceTimersByTime(9000);
          expect(page.ideLoading()).toBe(true);
          vi.advanceTimersByTime(3000);
          expect(opened).toHaveBeenCalledExactlyOnceWith('u', '_blank');
          expect(api['startIdeSession']).toHaveBeenCalledExactlyOnceWith(JOB_ID);
          expect(page.resultMessage()).toBeNull();
        } finally {
          vi.useRealTimers();
          opened.mockRestore();
        }
      },
    );

    it('starts the IDE once more when the workspace fell asleep meanwhile, then gives up', async () => {
      await render(undefined, OPEN_STATUS, CONTAINER, {workspace_lifecycle: null});
      api['getIdeSession']
        .mockReturnValueOnce(of({status: 'restoring'}))
        .mockReturnValue(of({status: 'available', snapshot_type: 'workspace'}));
      api['startIdeSession'].mockReturnValue(of({status: 'restoring'}));
      vi.useFakeTimers();
      try {
        const page = fixture.componentInstance;
        page.openIde();
        vi.advanceTimersByTime(3000);
        expect(api['startIdeSession']).toHaveBeenCalledExactlyOnceWith(JOB_ID);
        expect(page.ideLoading()).toBe(true);
        expect(page.resultMessage()).toBeNull();

        vi.advanceTimersByTime(3000);
        expect(api['startIdeSession']).toHaveBeenCalledTimes(1);
        expect(page.ideLoading()).toBe(false);
        expect(page.resultMessage()).toBe(en.jobs.lifecycle.wakeTimedOut);
        expect(page.resultIsError()).toBe(true);
        vi.advanceTimersByTime(60_000);
        expect(api['getIdeSession']).toHaveBeenCalledTimes(3);
      } finally {
        vi.useRealTimers();
      }
    });

    it('shows the IDE action for an asleep container job exactly when it would without the state', async () => {
      // No repository and no available snapshot: before this stage a container
      // job had no lifecycle state, so nothing offered the IDE here.
      await render(undefined, OPEN_STATUS, CONTAINER,
        {repo_name: null, workspace_lifecycle: {state: 'suspended'}});
      expect(fixture.componentInstance.hasSnapshot()).toBe(false);
      TestBed.resetTestingModule();
      await render({snapshot: {status: 'available'}}, OPEN_STATUS, CONTAINER,
        {repo_name: null, workspace_lifecycle: {state: 'suspended'}});
      expect(fixture.componentInstance.hasSnapshot()).toBe(true);
      TestBed.resetTestingModule();
      await render(undefined, OPEN_STATUS, VM,
        {repo_name: null, workspace_lifecycle: {state: 'suspended'}});
      expect(fixture.componentInstance.hasSnapshot()).toBe(true);
    });
  });
});
