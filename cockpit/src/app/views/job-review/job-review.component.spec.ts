import { CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources } from '@angular/core';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { Router } from '@angular/router';
import { TranslocoPipe, TranslocoTestingModule } from '@jsverse/transloco';
import { MARKED_EXTENSIONS, MarkdownComponent, SANITIZE, provideMarkdown } from 'ngx-markdown';
import { of } from 'rxjs';
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';

import en from '../../../assets/i18n/en.json';
import { markdownLinkExtension } from '../../core/markdown/link-extension';
import { sanitizeMarkdownHtml } from '../../core/markdown/markdown-sanitizer';
import { WorkspaceFileLinkDirective } from '../../core/markdown/workspace-file-link.directive';
import { Datasource, Job, PullRequestStatus } from '../../core/models/api.model';
import { ApiService } from '../../core/services/api.service';
import { DataService } from '../../core/services/data.service';
import { UserService } from '../../core/services/user.service';
import { AppToastService } from '../../ui/toast';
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
  let toast: {danger: ReturnType<typeof vi.fn>};
  let frozen: Record<string, unknown> = {summary: 'Theme delivered'};
  // Who looks at the review and what their projects are; a test that cares
  // sets these before it renders.
  let viewer: {id: string; is_admin?: boolean} | null = {id: 'user-1'};
  let memberships: {id: string; user_role?: 'viewer' | 'editor' | 'owner'}[] = [];

  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  afterEach(() => {
    TestBed.resetTestingModule();
    viewer = {id: 'user-1'};
    memberships = [];
    frozen = {summary: 'Theme delivered'};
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
      getJobPullRequestStatus: vi.fn().mockReturnValue(of(liveStatus)),
      createJobReviewSession: vi.fn().mockReturnValue(of({
        job_id: JOB_ID,
        thread_id: 'thread-review',
        status: 'created',
      })),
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
        { provide: AppToastService, useValue: toast },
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
        imports: [TranslocoPipe, MarkdownComponent, WorkspaceFileLinkDirective],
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

  it('links the real delivery and labels the scratch repository as a job workspace', async () => {
    const root = await render();
    const text = (root.textContent ?? '').replace(/\s+/g, ' ').trim();

    expect(text).toContain('Delivery');
    expect(text).toContain('Source repository');
    expect(text).toContain('Branch design/hotel-rheinland-theme');
    expect(text).toContain('Pull request #1 · Open');
    expect(text).toContain('Review in session');
    expect(text).toContain('fresh sandbox');
    expect(text).toContain('read-only session');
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

  describe('the result', () => {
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

    const files = (root: HTMLElement) =>
      Array.from(root.querySelectorAll<HTMLButtonElement>('.deliverables-list button'));

    it('shows the summary and the notes as Markdown, without active content', async () => {
      frozen = {
        summary: '| City | Rooms |\n| --- | --- |\n| Bonn | 42 |\n\n<img src=x onerror=alert(1)>',
        notes: 'Prices are **net**.',
      };
      const root = await render();

      expect(root.querySelector('.summary-text table td')?.textContent).toBe('Bonn');
      expect(root.querySelector('.summary-text')?.textContent).not.toContain('|');
      expect(root.querySelector('.summary-text [onerror]')).toBeNull();
      expect(root.querySelector('.notes-text strong')?.textContent).toBe('net');
    });

    it('saves a binary deliverable with its own name and bytes', async () => {
      frozen = {summary: 'Done', deliverables: ['repo/output/offer.docx']};
      const root = await render();
      const bytes = [0x50, 0x4b, 0x03, 0x04, 0xff, 0x00];
      api['getRepoFile'].mockReturnValue(of({
        path: 'output/offer.docx',
        content: btoa(String.fromCharCode(...bytes)),
        encoding: 'base64',
        size: bytes.length,
      }));

      expect(files(root)[0].textContent?.trim()).toBe('repo/output/offer.docx');
      files(root)[0].click();
      await fixture.whenStable();

      expect(api['getRepoFile']).toHaveBeenCalledWith(JOB_ID, 'output/offer.docx');
      expect(saved.map((file) => file.download)).toEqual(['offer.docx']);
      expect(await bytesOf(saved[0].blob)).toEqual(bytes);
      expect(toast.danger).not.toHaveBeenCalled();
    });

    it('says that the agent could not do the task, and only then', async () => {
      frozen = {summary: 'No shell tool.', confidence: 0, task_status: 'could_not_do'};
      let host = await render();
      expect(host.querySelector('.task-not-done')?.textContent?.trim()).toBe(
        'The agent says it could not do the task.',
      );

      TestBed.resetTestingModule();
      frozen = {summary: 'Unsure about the result.', confidence: 0};
      host = await render();
      expect(host.querySelector('.task-not-done')).toBeNull();
    });

    it('saves a file the summary links to', async () => {
      frozen = {summary: 'See [the report](output/report.md).'};
      const root = await render();
      api['getRepoFile'].mockReturnValue(
        of({path: 'output/report.md', content: '# Zimmer für Köln', encoding: 'utf-8', size: 17}),
      );

      root.querySelector<HTMLButtonElement>('.summary-text button')!.click();
      await fixture.whenStable();

      expect(saved.map((file) => file.download)).toEqual(['report.md']);
      expect(await bytesOf(saved[0].blob)).toEqual([...new TextEncoder().encode('# Zimmer für Köln')]);
    });

    it.each([
      ['a missing file', null],
      ['a file the Git server sends without content', {path: 'output/big.zip', content: '', encoding: 'utf-8', size: 0}],
    ])('says that %s could not be downloaded', async (_what, answer) => {
      frozen = {summary: 'Done', deliverables: ['output/big.zip']};
      const root = await render();
      api['getRepoFile'].mockReturnValue(of(answer));

      files(root)[0].click();
      await fixture.whenStable();

      expect(saved).toEqual([]);
      expect(toast.danger).toHaveBeenCalledWith("output/big.zip couldn't be downloaded.");
    });

    it('lists a knowledge note or a pull request as text', async () => {
      frozen = {summary: 'Done', deliverables: ['kb:decision-log', 'pr:Acme/WidgetShop']};
      const root = await render();

      expect(files(root)).toEqual([]);
      expect(root.querySelector('.deliverables-list')?.textContent).toContain('kb:decision-log');
    });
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

    expect(text).toContain('Pull request #1 · Status unavailable');
    expect(fixture.componentInstance.pullRequest()?.url).toBe(PR_URL);
  });

  it('approves a finished phase, and resumes only with feedback', async () => {
    frozen = {summary: 'Plan', freeze_type: 'phase_boundary', phase_type: 'strategic', phase_number: 0};
    const root = await render();
    api['approveJob'] = vi.fn().mockReturnValue(of({status: 'queued'}));
    api['resumeJob'] = vi.fn().mockReturnValue(of({status: 'queued'}));
    const button = (label: string) =>
      [...root.querySelectorAll('app-button')].find((b) => b.textContent?.trim() === label);

    const withFeedback = button('Continue with Feedback') as unknown as {disabled: boolean};
    expect(withFeedback.disabled).toBe(true);
    fixture.componentInstance.continueWithFeedback();
    expect(api['resumeJob']).not.toHaveBeenCalled();
    expect(button('Continue')).toBeUndefined();

    button('Approve and continue')!.dispatchEvent(new CustomEvent('clicked'));
    expect(api['approveJob']).toHaveBeenCalledWith(JOB_ID);
    expect(api['resumeJob']).not.toHaveBeenCalled();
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
    expect(text).not.toContain('or continue with feedback');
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
    expect((root.textContent ?? '').replace(/\s+/g, ' ')).toContain('or continue with feedback');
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
    const section = root.querySelector('.cloud-folder') as HTMLElement;
    const text = (section.textContent ?? '').replace(/\s+/g, ' ').trim();
    expect(text).toContain("3 file(s) in the job's cloud folder.");
    expect(section.querySelector('[data-outbox-unshared]')?.textContent?.trim()).toBe(
      en.jobReview.outbox.unshared.rate_limited,
    );
    expect(text).toContain(en.jobReview.links.openCloudFolder);
    expect(text).toContain(en.jobReview.actions.resyncCloudFolder);
    expect(fixture.componentInstance.cloudAction()).toBe('open');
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

  it('keeps a cancelled VM on the non-review screen without a workspace tooltip', async () => {
    const root = await render(undefined, OPEN_STATUS, {
      requested_backend: 'vm', assigned_backend: 'vm', effective_backend: null,
      state: 'waiting', failure: 'vm_runtime_not_ready',
    }, {status: 'cancelled'});

    expect(root.querySelector('.not-review-state')).not.toBeNull();
    expect(root.querySelector('.review-content')).toBeNull();
    expect(root.querySelector('.workspace-contract')).toBeNull();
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
          .toBe('Opened from the Git repository. Files that were never committed are missing.');
        expect(fixture.componentInstance.resultIsError()).toBe(false);
      } finally {
        opened.mockRestore();
      }
    });

    it('shows no Git note for an IDE opened from a snapshot', async () => {
      await render(undefined, OPEN_STATUS, CONTAINER, {workspace_lifecycle: null});
      api['getIdeSession'].mockReturnValue(of({status: 'active', code_server_url: 'u'}));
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
