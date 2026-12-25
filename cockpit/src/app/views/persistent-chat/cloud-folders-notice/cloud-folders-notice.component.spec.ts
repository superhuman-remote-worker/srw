import { Component, Input, ɵresolveComponentResources } from '@angular/core';
import { NgTemplateOutlet } from '@angular/common';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { TranslocoPipe, TranslocoTestingModule } from '@jsverse/transloco';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';

import de from '../../../../assets/i18n/de-DE.json';
import en from '../../../../assets/i18n/en.json';
import {
  CLOUD_FOLDER_KINDS,
  CLOUD_FOLDER_REASONS,
  cloudFolderProblemsFromEvent,
  cloudFolderStateFromEvent,
  cloudFolderStateFromStatus,
} from '../../../core/util/cloud-mount-status';
import { CloudFoldersNoticeComponent } from './cloud-folders-notice.component';

@Component({ selector: 'app-icon', standalone: true, template: '<ng-content />' })
class IconStub {
  @Input() size = '';
}

describe('cloud folder state', () => {
  it('reads unavailable folders and what was left out from the thread', () => {
    const state = cloudFolderStateFromStatus({
      mounts: {
        project: { state: 'unavailable', reason: 'credential_rejected' },
        home: { state: 'mounted', reason: null },
        odd: { state: 'unavailable', reason: '401 Unauthorized' },
      },
      excluded: [{ source_ref: 'r', mount_kind: 'project', reason: 'set_fallback' }],
      notice: 'agent_outdated',
    });
    expect(state.problems).toEqual([
      { name: 'project', path: 'cloud/project', kind: '', reason: 'credential_rejected' },
      // Anything outside the closed set reads as a mount failure, never raw.
      { name: 'odd', path: 'cloud/odd', kind: '', reason: 'mount_failed' },
      // A folder left out is named by what it was.
      { name: '', path: '', kind: 'project', reason: 'set_fallback' },
    ]);
    expect(state.agentOutdated).toBe(true);
    expect(state.protected).toBe(false);
  });

  it('names a session\'s only folder cloud', () => {
    const state = cloudFolderStateFromStatus({
      mounts: { home: { state: 'unavailable', reason: 'timeout' } },
    });
    expect(state.problems[0].path).toBe('cloud');
  });

  it('knows a protected session that runs without its cloud', () => {
    const state = cloudFolderStateFromStatus({
      mounts: {
        lower: { mount_kind: 'protected_lower', state: 'unavailable', reason: 'credential_rejected' },
      },
    });
    expect(state.protected).toBe(true);
  });

  it('is empty for a session without the record', () => {
    const empty = { problems: [], folders: [], protected: false, agentOutdated: false };
    expect(cloudFolderStateFromStatus(undefined)).toEqual(empty);
    expect(cloudFolderStateFromStatus('nonsense')).toEqual(empty);
  });

  it('reads the agent live event', () => {
    expect(
      cloudFolderProblemsFromEvent({
        mounts: [
          { name: 'project', state: 'mounted' },
          { name: 'reference', state: 'unavailable', reason: 'timeout' },
        ],
        excluded: [{ mount_kind: 'session_folder', reason: 'unbuildable' }],
      }),
    ).toEqual([
      { name: 'reference', path: 'cloud/reference', kind: '', reason: 'timeout' },
      { name: '', path: '', kind: 'session_folder', reason: 'unbuildable' },
    ]);
    // An agent that reports is up to date.
    expect(cloudFolderStateFromEvent({ mounts: [] }).agentOutdated).toBe(false);
  });

  it('has words for every reason and kind in both languages', () => {
    for (const lang of [en, de]) {
      const folders = (lang as any).chat.cloudFolders;
      for (const reason of CLOUD_FOLDER_REASONS) expect(folders.reason[reason]).toBeTruthy();
      for (const kind of CLOUD_FOLDER_KINDS) expect(folders.notAttachedKind[kind]).toBeTruthy();
      for (const kind of CLOUD_FOLDER_KINDS) expect(folders.kind[kind]).toBeTruthy();
      expect(folders.state.mounted).toBeTruthy();
      expect(folders.state.pending).toBeTruthy();
      expect(folders.review).toBeTruthy();
      expect(folders.protectedTitle).toBeTruthy();
      expect(folders.protectedMeta).toBeTruthy();
    }
  });

  it("lists every attached connector's folder with its level and state", () => {
    const state = cloudFolderStateFromStatus({
      mounts: {
        acme: { mount_kind: 'project', access: 'read_only', state: 'mounted', reason: null },
        outbox: { mount_kind: 'cloud_outbox', access: 'read_write', state: 'pending', reason: null },
      },
      excluded: [
        { source_ref: 'ds-root', mount_kind: 'user_root', reason: 'cloud_not_connected' },
        { source_ref: 'ds-b', mount_kind: 'project', reason: 'grant_unavailable', detail: 'not_ready' },
      ],
    });
    expect(state.folders).toEqual([
      { name: 'acme', path: 'cloud/acme', kind: 'project', level: 'read_only', state: 'mounted', reason: '', connectorId: '', title: '' },
      { name: 'outbox', path: 'cloud/outbox', kind: 'cloud_outbox', level: 'read_write', state: 'pending', reason: '', connectorId: '', title: '' },
      // Left out: nothing takes its place, and it says why.
      { name: '', path: '', kind: 'user_root', level: '', state: 'excluded', reason: 'cloud_not_connected', connectorId: 'ds-root', title: '' },
      { name: '', path: '', kind: 'project', level: '', state: 'excluded', reason: 'grant_unavailable', connectorId: 'ds-b', title: '' },
    ]);
    expect(state.problems.map((p) => p.reason)).toEqual(['cloud_not_connected', 'grant_unavailable']);
  });

  it('keeps a protected session with folders left out beside it protected, not broken', () => {
    const state = cloudFolderStateFromStatus({
      mounts: { cloud: { mount_kind: 'protected_lower', access: 'read_only', state: 'mounted' } },
      excluded: [{ source_ref: 'ds-2', mount_kind: 'project', reason: 'beside_protected' }],
    });
    // Its folder is up: the others staying out is no protected outage.
    expect(state.protected).toBe(false);
    expect(state.folders[0].level).toBe('protected');
    expect(state.folders[1].reason).toBe('beside_protected');
  });

  it("names a sync deployment's folders it does not deliver, by their connector", () => {
    // CLOUD_WORKSPACE_DRIVER=sync: a record of no Pod, nothing mounted.
    const state = cloudFolderStateFromStatus({
      fingerprint: null,
      mounts: {},
      excluded: [
        { source_ref: 'ds-a', mount_kind: 'project', reason: 'delivery_unsupported', title: 'Acme cloud folder' },
      ],
    });
    expect(state.folders).toEqual([
      { name: '', path: '', kind: 'project', level: '', state: 'excluded', reason: 'delivery_unsupported', connectorId: 'ds-a', title: 'Acme cloud folder' },
    ]);
    expect(state.protected).toBe(false);
  });

  it("keeps what each folder is from the thread's record when the agent reports", () => {
    const before = cloudFolderStateFromStatus({
      mounts: {
        acme: { mount_kind: 'project', access: 'read_write', state: 'pending' },
        outbox: { mount_kind: 'cloud_outbox', access: 'read_write', state: 'pending' },
      },
    });
    const after = cloudFolderStateFromEvent(
      {
        mounts: [
          { name: 'acme', state: 'mounted' },
          { name: 'outbox', state: 'unavailable', reason: 'timeout' },
        ],
        excluded: [{ source_ref: 'ds-3', mount_kind: 'project', reason: 'beside_protected', title: 'Other folder', name: '' }],
      },
      before,
    );
    expect(after.folders.map((f) => [f.name, f.kind, f.level, f.state, f.reason, f.title])).toEqual([
      ['acme', 'project', 'read_write', 'mounted', '', ''],
      ['outbox', 'cloud_outbox', 'read_write', 'unavailable', 'timeout', ''],
      ['', 'project', '', 'excluded', 'beside_protected', 'Other folder'],
    ]);
  });

  it("prefers what the agent's event says each folder is over the record", () => {
    // The record knows only an older name; the event names kind and level.
    const before = cloudFolderStateFromStatus({
      mounts: { acme: { mount_kind: 'project', access: 'read_write', state: 'pending' } },
    });
    const after = cloudFolderStateFromEvent(
      {
        mounts: [
          { name: 'acme', state: 'mounted', mount_kind: 'project', level: 'read_only', connector_id: 'ds-1' },
          { name: 'my_cloud', state: 'pending', mount_kind: 'user_root', level: 'read_write', connector_id: 'ds-2' },
          { name: 'cloud', state: 'mounted', mount_kind: 'protected_lower', level: 'protected' },
          { name: 'odd', state: 'mounted', mount_kind: 'nonsense', level: 'everything' },
        ],
        excluded: [
          { source_ref: 'ds-3', mount_kind: 'project', reason: 'grant_unavailable', level: 'read_write' },
        ],
      },
      before,
    );
    expect(after.folders.map((f) => [f.name, f.kind, f.level, f.connectorId])).toEqual([
      ['acme', 'project', 'read_only', 'ds-1'],
      ['my_cloud', 'user_root', 'read_write', 'ds-2'],
      ['cloud', 'protected_lower', 'protected', ''],
      // Anything outside the closed sets is not shown as a kind or level.
      ['odd', '', '', ''],
      ['', 'project', 'read_write', 'ds-3'],
    ]);
  });

  it('shows the level a folder left out would have bound at', () => {
    const state = cloudFolderStateFromStatus({
      excluded: [
        { source_ref: 'ds-b', mount_kind: 'project', reason: 'reader_unavailable', level: 'read_only' },
        { source_ref: 'ds-c', mount_kind: 'project', reason: 'not_eligible' },
      ],
    });
    expect(state.folders.map((f) => f.level)).toEqual(['read_only', '']);
  });
});

describe('CloudFoldersNoticeComponent', () => {
  let fixture: ComponentFixture<CloudFoldersNoticeComponent>;

  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => {
    TestBed.resetTestingModule();
    window.localStorage.clear();
  });

  async function render(inputs: Record<string, unknown>): Promise<HTMLElement> {
    TestBed.configureTestingModule({
      imports: [
        CloudFoldersNoticeComponent,
        TranslocoTestingModule.forRoot({
          langs: { en },
          translocoConfig: { availableLangs: ['en'], defaultLang: 'en' },
        }),
      ],
    });
    TestBed.overrideComponent(CloudFoldersNoticeComponent, {
      set: { styleUrl: undefined, styles: [''], imports: [NgTemplateOutlet, TranslocoPipe, IconStub] },
    });
    await TestBed.compileComponents();
    fixture = TestBed.createComponent(CloudFoldersNoticeComponent);
    const inst = fixture.componentInstance as unknown as Record<string, unknown>;
    for (const [k, v] of Object.entries(inputs)) inst[k] = () => v;
    fixture.detectChanges();
    await fixture.whenStable();
    fixture.detectChanges();
    return fixture.nativeElement as HTMLElement;
  }

  const text = (root: HTMLElement) => (root.textContent ?? '').replace(/\s+/g, ' ').trim();

  it('names each unavailable folder and why', async () => {
    const root = await render({
      problems: [
        { name: 'project', path: 'cloud/project', kind: '', reason: 'credential_rejected' },
        { name: '', path: '', kind: 'session_folder', reason: 'unbuildable' },
        { name: '', path: '', kind: '', reason: 'set_fallback' },
      ],
      agentOutdated: false,
    });
    expect(root.querySelector('[role="status"]')?.getAttribute('aria-label')).toBe('Cloud folders');
    expect(text(root)).toContain('Some cloud folders of this session are not available');
    const item = root.querySelector('li')!;
    expect(item.querySelector('.cfn__name')?.textContent).toBe('cloud/project');
    expect(text(item)).toContain('the cloud refused its credential');
    expect(text(root)).toContain('The session folder was not attached');
    expect(text(root)).toContain('A cloud folder was not attached');
  });

  it('says a protected session runs without its cloud, and why', async () => {
    const root = await render({
      problems: [{ name: 'lower', path: 'cloud', kind: '', reason: 'credential_rejected' }],
      protectedCloud: true,
      agentOutdated: false,
    });
    const title = root.querySelector('[data-testid="cloud-folders-protected"]');
    expect(text(title as HTMLElement)).toContain('Protected cloud unavailable');
    expect(text(title as HTMLElement)).toContain('the cloud refused its credential');
    expect(text(root)).toContain('nothing it writes reaches the cloud');
    expect(root.querySelector('li')).toBeNull();
  });

  it('names the files that were not uploaded when the session ended', async () => {
    const root = await render({
      problems: [],
      lostUploads: [
        { folder: 'docs', count: 3, files: ['a.txt', 'sub/b.txt'] },
        { folder: 'home', count: null, files: [] },
      ],
    });
    const text = root.textContent ?? '';
    expect(text).toContain(en.chat.cloudFolders.uploadsLost);
    expect(text).toContain('docs/a.txt');
    expect(text).toContain('docs/sub/b.txt');
    expect(text).toContain('docs: 1 more file(s)');
    expect(text).toContain('an unknown number of files in home');
    expect(root.querySelector('.cfn')?.classList.contains('cfn--ok')).toBe(false);
  });

  it('says that files are uploaded after the next message, folded too', async () => {
    const later = { folder: 'docs', count: 1, files: ['a.txt'], waits: true as const };
    const gone = { folder: 'photos', count: 1, files: ['b.jpg'] };
    for (const folded of [false, true]) {
      const root = await render({ problems: [], lostUploads: [later], folded });
      expect(text(root.querySelector<HTMLElement>('[data-testid="cloud-uploads-later"]')!)).toBe(
        'Not uploaded yet: docs/a.txt. They are uploaded after the next message to the session once the cloud answers again.',
      );
      expect(root.querySelector('[data-testid="cloud-uploads-lost"]')).toBeNull();
      expect(root.querySelector('.cfn')?.classList.contains('cfn--ok')).toBe(false);
      TestBed.resetTestingModule();
    }
    const both = await render({ problems: [], lostUploads: [later, gone] });
    expect([...both.querySelectorAll<HTMLElement>('li')].map(text)).toEqual(['photos/b.jpg']);
  });

  it('says where the home folder still has files of a detached folder', async () => {
    const root = await render({
      problems: [],
      lostUploads: [
        { folder: 'docs', count: 1, files: ['a.txt'], keptIn: '~/unsent-cloud-files/docs-1' },
        { folder: 'photos', count: 1, files: ['b.jpg'] },
      ],
    });
    const kept = [...root.querySelectorAll<HTMLElement>('[data-testid="cloud-uploads-kept"]')].map(text);
    expect(kept).toEqual([
      "Files from docs that were not uploaded are in ~/unsent-cloud-files/docs-1 in the session's home folder. Resume the session to get them.",
    ]);
  });

  it('says in a running session where the files of a detached folder are, folded too', async () => {
    const putAside = [
      { folder: 'docs', count: 3, files: ['a.txt', 'sub/b.txt'], keptIn: '~/unsent-cloud-files/docs-1' },
      { folder: 'home', count: null, files: [], keptIn: '~/unsent-cloud-files/home-1' },
    ];
    for (const folded of [false, true]) {
      const root = await render({ problems: [], putAside, folded });
      const said = [...root.querySelectorAll<HTMLElement>('[data-testid="cloud-files-put-aside"]')].map(text);
      expect(said).toEqual([
        "Files from docs that were not uploaded are in ~/unsent-cloud-files/docs-1 in the session's home folder.",
        "Files from home that were not uploaded are in ~/unsent-cloud-files/home-1 in the session's home folder.",
      ]);
      const names = [...root.querySelectorAll<HTMLElement>('li')].map(text);
      expect(names).toEqual(['docs/a.txt', 'docs/sub/b.txt', 'docs: 1 more file(s)', 'an unknown number of files in home']);
      // The session has not ended, and it is no state that is all right.
      expect(root.querySelector('[data-testid="cloud-uploads-lost"]')).toBeNull();
      expect(root.querySelector('.cfn')?.classList.contains('cfn--ok')).toBe(false);
      TestBed.resetTestingModule();
    }
  });

  it('uses the words of an End for it, without the way back to a session that runs', () => {
    for (const { sessions } of [en, de]) {
      const { keptIn, putAside } = sessions.uploads;
      expect(keptIn.startsWith(`${putAside} `)).toBe(true);
      expect(putAside.match(/\./g)).toHaveLength(1);
    }
  });

  it('says when the agent is too old to manage the folders', async () => {
    const root = await render({ problems: [], agentOutdated: true });
    expect(text(root)).toContain('older than its workspace');
  });

  it('shows nothing for a session without cloud folders', async () => {
    const root = await render({ problems: [], agentOutdated: false });
    expect(root.querySelector('[data-testid="cloud-folders-notice"]')).toBeNull();
  });

  it('names the Virtual tier and the way to a Container for a folder it left out', async () => {
    const state = cloudFolderStateFromStatus({
      mounts: {},
      excluded: [
        {
          source_ref: 'ds-folder',
          mount_kind: 'project',
          reason: 'mount_unsupported',
          detail: 'virtual_workspace',
          title: 'Acme cloud folder',
        },
        {source_ref: 'ds-other', mount_kind: 'project', reason: 'mount_unsupported', title: 'Other'},
      ],
    });
    const root = await render({problems: state.problems, folders: state.folders, agentOutdated: false});
    const rows = [...root.querySelectorAll<HTMLElement>('[data-cloud-folder]')];
    expect(text(rows[0])).toBe(
      "Acme cloud folder · a Virtual workspace can't serve it at the level requested; a Container gets it: upgrade this session, or start a new one with a Container",
    );
    expect(text(rows[1])).toBe("Other · this workspace can't mount cloud folders; they aren't delivered here");
  });

  it("shows each folder's binding state, and a failed one names why", async () => {
    const state = cloudFolderStateFromStatus({
      mounts: {
        acme: { mount_kind: 'project', access: 'read_only', state: 'mounted' },
        outbox: { mount_kind: 'cloud_outbox', access: 'read_write', state: 'pending' },
      },
      excluded: [{ source_ref: 'ds-root', mount_kind: 'user_root', reason: 'cloud_not_connected' }],
    });
    const root = await render({ problems: state.problems, folders: state.folders, agentOutdated: false });
    const rows = [...root.querySelectorAll<HTMLElement>('[data-cloud-folder]')];
    expect(rows.map((r) => r.dataset['state'])).toEqual(['mounted', 'pending', 'excluded']);
    expect(text(rows[0])).toBe('cloud/acme · Project folder Read-only · mounted');
    expect(text(rows[1])).toBe('cloud/outbox · Session outbox Read-write · confirmed when the agent starts');
    expect(text(rows[2])).toBe(
      'My cloud was not attached · no cloud account yet: connect your cloud under Customize → Connectors Connect your cloud',
    );
    expect(rows[2].classList).toContain('cfn__folder--down');
    expect(text(root)).toContain('Some cloud folders of this session are not available');
  });

  it('reads as information when every folder is bound', async () => {
    const state = cloudFolderStateFromStatus({
      mounts: { acme: { mount_kind: 'project', access: 'read_write', state: 'mounted' } },
    });
    const root = await render({ problems: state.problems, folders: state.folders, agentOutdated: false });
    expect(root.querySelector('.cfn')?.classList).toContain('cfn--ok');
    expect(text(root.querySelector('.cfn__title') as HTMLElement)).toBe('Cloud folders');
  });

  it('links a root its user has not connected, or must reconnect, to Connect your cloud', async () => {
    const state = cloudFolderStateFromStatus({
      mounts: { acme: { mount_kind: 'project', access: 'read_write', state: 'mounted' } },
      excluded: [
        { source_ref: 'root-1', mount_kind: 'user_root', reason: 'cloud_not_connected' },
        { source_ref: 'root-2', mount_kind: 'user_root', reason: 'cloud_grant_revoked' },
      ],
    });
    const root = await render({ problems: state.problems, folders: state.folders, agentOutdated: false });
    const rows = [...root.querySelectorAll<HTMLElement>('[data-cloud-folder]')];
    expect(rows[0].querySelector('[data-connect-cloud]')).toBeNull();
    const connect = rows[1].querySelector('[data-connect-cloud]')!;
    expect(connect.getAttribute('routerLink')).toBe('/datasources');
    expect(connect.textContent?.trim()).toBe(en.cloudRoot.connectLink);
    expect(rows[2].querySelector('[data-connect-cloud]')?.textContent?.trim()).toBe(en.cloudRoot.reconnectLink);
  });

  it("links a protected session's folder to its review", async () => {
    const state = cloudFolderStateFromStatus({
      mounts: { cloud: { mount_kind: 'protected_lower', access: 'read_only', state: 'mounted' } },
      excluded: [{ source_ref: 'ds-2', mount_kind: 'project', reason: 'beside_protected' }],
    });
    const root = await render({ problems: state.problems, folders: state.folders, protectedCloud: state.protected, agentOutdated: false });
    let reviewed = 0;
    fixture.componentInstance.showReview.subscribe(() => reviewed++);
    const rows = [...root.querySelectorAll<HTMLElement>('[data-cloud-folder]')];
    expect(text(rows[0])).toContain('Protected project folder');
    expect(rows[0].querySelector('[data-level]')?.textContent?.trim()).toBe('Protected');
    (rows[0].querySelector('[data-review]') as HTMLButtonElement).click();
    expect(reviewed).toBe(1);
    expect(text(rows[1])).toContain('not mounted beside a protected folder');
    expect(rows[1].querySelector('[data-review]')).toBeNull();
  });

  it('folds to its title line, keeps its tone, and stays folded on this device', async () => {
    const state = cloudFolderStateFromStatus({
      mounts: { acme: { mount_kind: 'project', access: 'read_write', state: 'mounted' } },
      excluded: [{ source_ref: 'ds-root', mount_kind: 'user_root', reason: 'cloud_not_connected' }],
    });
    const inputs = { problems: state.problems, folders: state.folders, agentOutdated: true };
    let root = await render(inputs);
    const toggle = root.querySelector<HTMLButtonElement>('[data-cloud-folders-toggle]')!;
    expect(toggle.getAttribute('aria-expanded')).toBe('true');
    expect(root.querySelectorAll('[data-cloud-folder]').length).toBe(2);

    toggle.click();
    fixture.detectChanges();
    expect(toggle.getAttribute('aria-expanded')).toBe('false');
    expect(root.querySelector('[data-cloud-folder]')).toBeNull();
    expect(text(root)).not.toContain('older than its workspace');
    // Folded, a folder that is not available still shows.
    expect(text(root.querySelector('.cfn__title') as HTMLElement)).toBe(
      'Some cloud folders of this session are not available',
    );
    expect(root.querySelector('.cfn')?.classList).not.toContain('cfn--ok');

    // The next session on this device opens folded.
    TestBed.resetTestingModule();
    root = await render(inputs);
    expect(root.querySelector('[data-cloud-folders-toggle]')?.getAttribute('aria-expanded')).toBe('false');
    expect(root.querySelector('[data-cloud-folder]')).toBeNull();

    root.querySelector<HTMLButtonElement>('[data-cloud-folders-toggle]')!.click();
    fixture.detectChanges();
    expect(root.querySelectorAll('[data-cloud-folder]').length).toBe(2);
    expect(text(root)).toContain('older than its workspace');
  });

  it('folds a protected session to its title, which still says why', async () => {
    window.localStorage.setItem('cockpit:chat:cloudFoldersFolded', 'true');
    const root = await render({
      problems: [{ name: 'lower', path: 'cloud', kind: '', reason: 'credential_rejected' }],
      protectedCloud: true,
      agentOutdated: false,
    });
    const title = root.querySelector('[data-testid="cloud-folders-protected"]') as HTMLElement;
    expect(text(title)).toContain('Protected cloud unavailable');
    expect(text(title)).toContain('the cloud refused its credential');
    expect(text(root)).not.toContain('nothing it writes reaches the cloud');
  });
});
