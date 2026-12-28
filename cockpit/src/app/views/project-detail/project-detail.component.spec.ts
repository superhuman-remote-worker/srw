import {Injector, NO_ERRORS_SCHEMA, runInInjectionContext, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {HttpErrorResponse} from '@angular/common/http';
import {ActivatedRoute, convertToParamMap, Router} from '@angular/router';
import {TranslocoPipe, TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {BehaviorSubject, of, Subject, throwError} from 'rxjs';
import {afterEach, describe, expect, it, vi} from 'vitest';

import {
  Datasource,
  Job,
  KnowledgeNoteDetail,
  KnowledgeRelationship,
  NetworkDefaults,
  ProjectDatasource,
  ProjectMemberRole,
  ProjectRepository,
  ProjectWorkspaceDefaults,
} from '../../core/models/api.model';
import {ApiService} from '../../core/services/api.service';
import {CapabilitiesService} from '../../core/services/capabilities.service';
import {ProjectNamePipe} from '../../core/pipes/project-name.pipe';
import {PersonalMemoryService} from '../../core/services/personal-memory.service';
import {ErrorMessageService} from '../../core/services/error-message.service';
import {UserService} from '../../core/services/user.service';
import {ViewportService} from '../../core/services/viewport.service';
import {ProjectDetailPageComponent} from './project-detail.component';
import {ConnectorDriversService} from '../../core/services/connector-drivers.service';
import {
  ConnectorDriver,
  ConnectorDriverMatrix,
  driverForType,
} from '../../core/models/connector-driver.model';
// The API's own capability matrix for the built-in drivers.
import driversFixture from '../../core/models/fixtures/connector-drivers.json';
// The real catalogue, so these specs also prove the keys they name exist.
import en from '../../../assets/i18n/en.json';
import de from '../../../assets/i18n/de-DE.json';

const BUILTIN_DRIVERS = (driversFixture as unknown as ConnectorDriverMatrix).drivers;

function datasource(id: string, overrides: Partial<Datasource> = {}): Datasource {
  return {
    id,
    name: id,
    description: null,
    type: 'postgresql',
    connection_url: 'postgresql://db/app',
    cli_hint: null,
    default_branch: null,
    job_id: null,
    created_by: 'user-1',
    is_global: false,
    scope_mode: 'all',
    created_at: '',
    updated_at: '',
    ...overrides,
  };
}

function linkedDatasource(id: string): ProjectDatasource {
  return {
    ...datasource(id),
    linked_at: '',
    project_read_only: null,
    project_description: null,
  };
}

/** The GET's shape for a bare installation, no Project row, VMs on: what a
 *  freshly-created project's "Workspace defaults" section renders. */
const WORKSPACE_DEFAULTS: ProjectWorkspaceDefaults = {
  stored: {jobs: null, sessions: null, container: null, vm: null},
  managed_by_manifest: false,
  can_edit: true,
  account_templates: false,
  effective: {
    jobs: {mode: 'container', source: 'installation'},
    sessions: {mode: 'virtual', source: 'installation'},
    container: {template_name: 'container-full', source: 'builtin'},
    vm: {template_name: 'vm-full', source: 'builtin'},
  },
  installation: {jobs: 'container', sessions: 'virtual', container: 'container-full', vm: 'vm-full'},
  template_problems: {},
  installation_problems: [],
  vm_available: true,
};

/** `createComponent(false)` (a bare boolean) keeps its old meaning:
 *  `datasourceScopeAutoAttachAvailable`. An options object adds `userRole`,
 *  which switches the stubbed project from the suite's default (archived —
 *  see the "archived read-only settings" describe below) to an active one.
 *  `GET /api/projects/{id}` never returns `user_role` (only the list
 *  endpoints do), so the mock no longer carries it; the workspace-defaults
 *  tests drive edit/template access through the `getProjectWorkspaceDefaults`
 *  mock's `can_edit`/`account_templates` instead — see WORKSPACE_DEFAULTS. */
function createComponent(
  options:
    | boolean
    | {policyAvailable?: boolean; userRole?: ProjectMemberRole; drivers?: ConnectorDriver[] | null} = true,
) {
  const opts = typeof options === 'boolean' ? {policyAvailable: options} : options;
  // null: the capability matrix has not loaded, so the pre-matrix rules hold.
  const drivers = 'drivers' in opts ? (opts.drivers ?? null) : null;
  const connectorDrivers = {
    drivers: signal(drivers),
    load: vi.fn(),
    forType: (type: string) => driverForType(drivers, type),
  };
  const policyAvailable = opts.policyAvailable ?? true;
  const api = {
    getProjectDatasources: vi.fn().mockReturnValue(of([])),
    getLinkableProjectDatasources: vi.fn().mockReturnValue(
      of({items: [], next_cursor: null}),
    ),
    getEligibleDatasources: vi.fn().mockReturnValue(of([])),
    getDatasources: vi.fn().mockReturnValue(of([])),
    linkProjectDatasource: vi.fn().mockReturnValue(of({status: 'linked'})),
    getProjectRepositories: vi.fn().mockReturnValue(of([])),
    ensureProjectRepoAccess: vi.fn().mockReturnValue(of(null)),
    attachProjectKnowledgeRepository: vi.fn().mockReturnValue(of({status: 'attached'})),
    getKnowledgeSummary: vi.fn().mockReturnValue(of(null)),
    getKnowledgeNote: vi.fn().mockReturnValue(of(null)),
    getProject: vi.fn().mockReturnValue(
      of(
        opts.userRole
          ? {id: 'project-a', status: 'active', is_default: false}
          : {id: 'project-a', status: 'archived'},
      ),
    ),
    setProjectStatus: vi.fn().mockReturnValue(of({archived: true})),
    updateProject: vi.fn().mockReturnValue(of({status: 'updated'})),
    updateProjectFields: vi.fn().mockReturnValue(of({status: 'updated'})),
    getProjectJobs: vi.fn().mockReturnValue(of([])),
    getProjectMembers: vi.fn().mockReturnValue(of([])),
    getProjectExperts: vi.fn().mockReturnValue(of([])),
    getProjectWorkspaceDefaults: vi.fn().mockReturnValue(of(WORKSPACE_DEFAULTS)),
    putProjectWorkspaceDefaults: vi.fn().mockReturnValue(of(WORKSPACE_DEFAULTS)),
    listWorkspaceTemplates: vi.fn().mockReturnValue(of({resources: []})),
  };
  const currentUser = signal({id: 'user-1', is_admin: false});
  const personalMemory = {setProjectSwitch: vi.fn().mockResolvedValue({enabled: false})};
  const injector = Injector.create({
    providers: [
      {provide: ApiService, useValue: api},
      {provide: ActivatedRoute, useValue: {paramMap: of({get: () => 'project-a'})}},
      {provide: Router, useValue: {navigate: vi.fn()}},
      {provide: UserService, useValue: {currentUser}},
      {
        provide: CapabilitiesService,
        useValue: {
          datasourceScopeAutoAttachAvailable: () => policyAvailable,
          datasourceScopeAutoAttachAvailability$: of(policyAvailable),
          personalMemoryAvailable: () => true,
          canRunUnattendedOperations: () => true,
        },
      },
      {provide: PersonalMemoryService, useValue: personalMemory},
      {
        provide: TranslocoService,
        useValue: {translate: (key: string) => key, getActiveLang: () => 'en'},
      },
      // The real service, so the lifecycle specs below prove the whole chain:
      // a 409 body reaching the sentence the user reads.
      {provide: ErrorMessageService, useClass: ErrorMessageService, deps: []},
      {provide: ViewportService, useValue: {isMobile: signal(false)}},
      {provide: ConnectorDriversService, useValue: connectorDrivers},
    ],
  });
  const component = runInInjectionContext(
    injector,
    () => new ProjectDetailPageComponent(),
  );
  (component as unknown as {projectId: string}).projectId = 'project-a';
  return {api, component, currentUser, connectorDrivers};
}

describe('Project officer navigation', () => {
  it('only offers the named Officers tab even when the owner can run unattended work', () => {
    const {component} = createComponent();
    const tabs = component.tabList().map(tab => tab.id);
    expect(tabs).toContain('officers');
    expect(tabs).toContain('loop');
    expect(tabs).not.toContain('centurion');
  });
});

describe('Project memories navigation', () => {
  const ID = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa';

  function route({component, api}: ReturnType<typeof createComponent>, start: Record<string, string>) {
    Object.assign(api, {getUsers: () => of([]), getExpertDetail: () => of(null)});
    const query = new BehaviorSubject(convertToParamMap(start));
    const navigate = vi.fn().mockResolvedValue(true);
    Object.assign(component, {
      route: {
        paramMap: of(convertToParamMap({})), queryParamMap: query,
        get snapshot() { return {queryParamMap: query.value}; },
      },
      router: {navigate},
    });
    return {query, navigate};
  }

  it('opens the tab and the memory a link names, and follows the address back to the list', () => {
    const made = createComponent();
    const {component} = made;
    const {query} = route(made, {tab: 'memories', memory: ID});
    component.ngOnInit();
    expect(component.activeTab()).toBe('memories');
    expect(component.openMemory()).toBe(ID);
    query.next(convertToParamMap({tab: 'memories'}));
    expect(component.openMemory()).toBeNull();
    query.next(convertToParamMap({tab: 'officers', memory: ID}));
    expect([component.activeTab(), component.openMemory()]).toEqual(['officers', null]);
    // Neither an unknown tab nor something that is no ID reaches the page.
    query.next(convertToParamMap({tab: 'nonsense'}));
    expect(component.activeTab()).toBe('officers');
    query.next(convertToParamMap({tab: 'memories', memory: '../officers'}));
    expect(component.openMemory()).toBeNull();
    component.ngOnDestroy();
  });

  it('drops the address of a linked tab when another is picked by hand', () => {
    const made = createComponent();
    const {component} = made;
    const {query, navigate} = route(made, {tab: 'memories', memory: ID});
    component.selectTab('jobs');
    expect(component.activeTab()).toBe('jobs');
    expect(navigate).toHaveBeenCalledWith([], expect.objectContaining({queryParams: {}, replaceUrl: true}));
    navigate.mockClear();
    query.next(convertToParamMap({}));
    component.selectTab('knowledge');
    expect(navigate).not.toHaveBeenCalled();
  });
});

describe('ProjectDetailPageComponent connector candidates', () => {
  afterEach(() => vi.useRealTimers());

  it('loads v1 candidates from the target-aware linkable catalog', () => {
    const {api, component} = createComponent();
    const candidate = datasource('owned');
    api.getLinkableProjectDatasources.mockReturnValue(
      of({items: [candidate], next_cursor: 'next-page'}),
    );

    component.loadProjectDatasources();

    expect(api.getLinkableProjectDatasources).toHaveBeenCalledWith('project-a', {
      q: undefined,
      cursor: undefined,
      limit: 50,
    });
    expect(api.getEligibleDatasources).not.toHaveBeenCalled();
    expect(api.getDatasources).not.toHaveBeenCalled();
    expect(component.availableDatasources()).toEqual([candidate]);
    expect(component.datasourceCandidatesNextCursor()).toBe('next-page');
  });

  it('retains the legacy visible-connector list while v1 is unavailable', () => {
    const {api, component} = createComponent(false);
    const candidate = datasource('legacy');
    api.getDatasources.mockReturnValue(of([candidate]));

    component.loadProjectDatasources();

    expect(api.getDatasources).toHaveBeenCalledOnce();
    expect(api.getLinkableProjectDatasources).not.toHaveBeenCalled();
    expect(component.availableDatasources()).toEqual([candidate]);
  });

  it('never presents restricted, native, or already-linked rows as candidates', () => {
    const {api, component} = createComponent();
    api.getProjectDatasources.mockReturnValue(of([linkedDatasource('already-linked')]));
    api.getLinkableProjectDatasources.mockReturnValue(of({
      items: [
        datasource('owned-restricted', {
          scope_mode: 'projects',
          project_ids: ['project-b'],
        }),
        datasource('shared-public', {
          created_by: 'user-2',
          is_global: true,
          scope_mode: 'all',
        }),
        datasource('other-private', {created_by: 'user-2'}),
        datasource('other-project-scoped', {
          created_by: 'user-2',
          is_global: true,
          scope_mode: 'projects',
        }),
        datasource('native', {type: 'kb', config: {native_project_id: 'project-b'}}),
        datasource('native-folder', {
          type: 'cloud_folder',
          managed_key: 'project-cloud:22222222-2222-2222-2222-222222222222',
        }),
        datasource('my-outbox', {
          type: 'cloud_outbox',
          managed_key: 'cloud-outbox:33333333-3333-3333-3333-333333333333',
        }),
        datasource('already-linked'),
      ],
      next_cursor: null,
    }));

    component.loadProjectDatasources();

    expect(component.availableDatasources().map(ds => ds.id)).toEqual([
      'owned-restricted',
      'shared-public',
    ]);
  });

  it('debounces search into the server contract and clears a hidden selection', () => {
    vi.useFakeTimers();
    const {api, component} = createComponent();
    const database = datasource('database', {name: 'Application Database'});
    const repository = datasource('repository', {
      name: 'Source Repository',
      type: 'repository',
      connection_url: 'https://example.test/repo.git',
    });
    api.getLinkableProjectDatasources
      .mockReturnValueOnce(of({items: [database, repository], next_cursor: null}))
      .mockReturnValueOnce(of({items: [repository], next_cursor: null}));
    component.loadDatasourceCandidates();
    component.dsLinkId.set('database');

    component.onDatasourceCandidateSearch('source');
    vi.advanceTimersByTime(250);

    expect(api.getLinkableProjectDatasources).toHaveBeenLastCalledWith('project-a', {
      q: 'source',
      cursor: undefined,
      limit: 50,
    });
    expect(component.availableDatasources().map(ds => ds.id)).toEqual(['repository']);
    expect(component.dsLinkId()).toBe('');
  });

  it('paginates and de-duplicates server-authorized candidates', () => {
    const {api, component} = createComponent();
    const first = datasource('first');
    const second = datasource('second');
    api.getLinkableProjectDatasources
      .mockReturnValueOnce(of({items: [first], next_cursor: 'cursor-1'}))
      .mockReturnValueOnce(of({items: [first, second], next_cursor: null}));

    component.loadDatasourceCandidates();
    component.loadMoreDatasourceCandidates();

    expect(api.getLinkableProjectDatasources).toHaveBeenLastCalledWith('project-a', {
      q: undefined,
      cursor: 'cursor-1',
      limit: 50,
    });
    expect(component.allDatasources().map(ds => ds.id)).toEqual(['first', 'second']);
    expect(component.datasourceCandidatesNextCursor()).toBeNull();
  });

  it('ignores stale v1 responses after a newer request starts', () => {
    const {api, component} = createComponent();
    const stale = new Subject<{items: Datasource[]; next_cursor: string | null}>();
    const fresh = new Subject<{items: Datasource[]; next_cursor: string | null}>();
    api.getLinkableProjectDatasources
      .mockReturnValueOnce(stale)
      .mockReturnValueOnce(fresh);

    component.loadDatasourceCandidates();
    component.loadDatasourceCandidates();
    stale.next({items: [datasource('stale')], next_cursor: null});
    fresh.next({items: [datasource('fresh')], next_cursor: null});

    expect(component.allDatasources().map(ds => ds.id)).toEqual(['fresh']);
  });

  it('fails closed and removes stale candidates when v1 loading fails', () => {
    const {api, component} = createComponent();
    component.allDatasources.set([datasource('stale')]);
    component.dsLinkId.set('stale');
    api.getLinkableProjectDatasources.mockReturnValue(
      throwError(() => new Error('unavailable')),
    );

    component.loadDatasourceCandidates();

    expect(component.datasourceCandidatesError()).toBe(true);
    expect(component.allDatasources()).toEqual([]);
    expect(component.dsLinkId()).toBe('');
  });

  it('links only a currently authorized candidate and keeps KB links read-only', () => {
    const {api, component} = createComponent();
    const kb = datasource('kb', {
      type: 'kb',
      connection_url: 'https://example.test/knowledge.git',
    });
    component.allDatasources.set([kb]);
    component.dsLinkId.set(kb.id);

    component.linkDatasource();

    expect(api.linkProjectDatasource).toHaveBeenCalledWith(
      'project-a',
      kb.id,
      {read_only: true},
    );
  });
});

describe('ProjectDetailPageComponent job outcomes', () => {
  it('presents blocked delivery distinctly from its rolling-safe storage status', () => {
    const {component} = createComponent();
    const job = {
      status: 'cancelled',
      completion_outcome_kind: 'blocked_undelivered',
    } as Job;

    expect(component.effectiveJobStatus(job)).toBe('blocked_undelivered');
  });
});


describe('ProjectDetailPageComponent knowledge note controls', () => {
  it('ignores a late note after opening another note or returning to the list', () => {
    const {api, component} = createComponent();
    const first = new Subject<KnowledgeNoteDetail>();
    const last = new Subject<KnowledgeNoteDetail>();
    api.getKnowledgeNote.mockReturnValueOnce(first)
      .mockReturnValueOnce(of({note_id: 'bowl', content: 'Soup'}))
      .mockReturnValueOnce(last);

    component.openNote('garden');
    component.openNote('bowl');
    first.next({note_id: 'garden'} as KnowledgeNoteDetail);
    expect(api.getKnowledgeNote).toHaveBeenLastCalledWith('project-a', 'bowl');
    expect(component.kbSelectedNote()?.content).toBe('Soup');

    component.openNote('salad');
    component.closeNote();
    last.next({note_id: 'salad'} as KnowledgeNoteDetail);
    expect(component.kbSelectedNote()).toBeNull();
  });

  // Mirrors the server gates (routers/knowledge.py, D9): a viewer reads, an
  // editor changes or deletes, the owner alone touches the charter.
  function asMember(role: 'viewer' | 'editor' | 'owner' | null) {
    const created = createComponent();
    created.component.members.set(
      role ? [{project_id: 'project-a', user_id: 'user-1', role, joined_at: ''}] : [],
    );
    return created;
  }

  it('hides note status and delete from a viewer', () => {
    const {component} = asMember('viewer');

    expect(component.canEditKnowledgeNote({note_type: 'issue'})).toBe(false);
  });

  it('shows them to an editor, except on the charter', () => {
    const {component} = asMember('editor');

    expect(component.canEditKnowledgeNote({note_type: 'issue'})).toBe(true);
    expect(component.canEditKnowledgeNote({note_type: 'charter'})).toBe(false);
  });

  it('lets the owner change the charter', () => {
    const {component} = asMember('owner');

    expect(component.canEditKnowledgeNote({note_type: 'charter'})).toBe(true);
  });

  it('lets an admin through without a membership', () => {
    const {component, currentUser} = asMember(null);
    currentUser.set({id: 'user-1', is_admin: true});

    expect(component.canEditKnowledgeNote({note_type: 'charter'})).toBe(true);
  });
});

describe('ProjectDetailPageComponent knowledge note links', () => {
  function rel(overrides: Partial<KnowledgeRelationship> = {}): KnowledgeRelationship {
    return {type: 'references', target: 'n2', ...overrides};
  }

  function noteWith(
    relationships: KnowledgeRelationship[],
    total?: number,
  ): KnowledgeNoteDetail {
    return {
      note_id: 'n1',
      relationships,
      ...(total === undefined ? {} : {relationships_total: total}),
    } as KnowledgeNoteDetail;
  }

  it('labels a link by its direction with a key the template translates', () => {
    const {component} = createComponent();
    // The template pipes the key, so a language switch never shows a key
    // asked for before its file has loaded.
    const translate = vi.spyOn(
      (component as unknown as {transloco: TranslocoService}).transloco,
      'translate',
    );

    expect(component.relationshipLabel(rel({direction: 'outgoing'}))).toBe(
      'projectDetail.knowledge.linkOutgoing',
    );
    expect(component.relationshipLabel(rel({direction: 'incoming'}))).toBe(
      'projectDetail.knowledge.linkIncoming',
    );
    expect(component.relationshipLabel(rel({direction: 'both'}))).toBe(
      'projectDetail.knowledge.linkBoth',
    );
    expect(translate).not.toHaveBeenCalled();
  });

  it('falls back to the link type without a direction', () => {
    const {component} = createComponent();

    // No key: the template prints the link type itself.
    expect(component.relationshipLabel({type: 'SUPPORTS', target: 'n2'})).toBeNull();
  });

  it('counts the links that are not listed', () => {
    const {component} = createComponent();
    const listed = Array.from({length: 100}, (_, i) => rel({target: `t${i}`}));

    expect(component.relationshipsNotShown(noteWith(listed, 725))).toBe(625);
  });

  it('counts nothing as hidden without a total', () => {
    const {component} = createComponent();
    const listed = [rel({target: 'a'}), rel({target: 'b'}), rel({target: 'c'})];

    expect(component.relationshipsNotShown(noteWith(listed))).toBe(0);
  });

  it('has the four texts in both languages', () => {
    type Texts = {projectDetail: {knowledge: Record<string, string>}};
    const enText = (en as Texts).projectDetail.knowledge;
    const deText = (de as Texts).projectDetail.knowledge;

    expect(enText['linkOutgoing']).toBe('links to');
    expect(enText['linkIncoming']).toBe('linked from');
    expect(enText['linkBoth']).toBe('both ways');
    expect(enText['relationshipsMore']).toBe('and {{count}} more');
    expect(deText['linkOutgoing']).toBe('verweist auf');
    expect(deText['linkIncoming']).toBe('verlinkt von');
    expect(deText['linkBoth']).toBe('gegenseitig');
    expect(deText['relationshipsMore']).toBe('und {{count}} weitere');
  });
});

function kbConnector(id: string, overrides: Partial<Datasource> = {}): Datasource {
  return datasource(id, {
    type: 'kb',
    connection_url: 'https://github.com/acme/vault.git',
    default_branch: 'main',
    config: {root_path: 'knowledge'},
    ...overrides,
  });
}

describe('ProjectDetailPageComponent external knowledge base', () => {
  it('looks for attachable connectors only while the project has no vault', () => {
    const {api, component} = createComponent();
    api.getProjectRepositories.mockReturnValue(
      of([{id: 'r1', role: 'knowledge', name: 'vault'}]),
    );

    component.loadRepos();

    expect(component.hasKnowledgeRepo()).toBe(true);
    // Replacing a vault is not supported, so there is nothing to offer.
    expect(api.getDatasources).not.toHaveBeenCalled();
  });

  it('offers the knowledge connectors that no project has taken yet', () => {
    const {api, component} = createComponent();
    api.getProjectRepositories.mockReturnValue(of([{id: 'r1', role: 'source', name: 'code'}]));
    api.getDatasources.mockReturnValue(
      of([
        kbConnector('free'),
        kbConnector('taken', {
          config: {root_path: 'knowledge', native_project_id: 'project-b'},
        }),
      ]),
    );

    component.loadRepos();

    expect(api.getDatasources).toHaveBeenCalledWith(undefined, 'kb');
    expect(component.hasKnowledgeRepo()).toBe(false);
    expect(component.kbConnectors().map((c) => c.id)).toEqual(['free']);
  });

  it('attaches the chosen connector and reloads the repositories', () => {
    const {api, component} = createComponent();
    api.getProjectRepositories.mockReturnValue(of([]));
    component.kbAttachSelection.set('free');

    component.attachKnowledgeConnector();

    expect(api.attachProjectKnowledgeRepository).toHaveBeenCalledWith('project-a', {
      datasource_id: 'free',
    });
    // The repo list is the source of truth for "this project has a vault".
    expect(api.getProjectRepositories).toHaveBeenCalled();
    expect(component.kbAttachSelection()).toBe('');
    expect(component.isAttachingKb()).toBe(false);
  });

  it('does nothing without a selected connector', () => {
    const {api, component} = createComponent();
    component.kbAttachSelection.set('');

    component.attachKnowledgeConnector();

    expect(api.attachProjectKnowledgeRepository).not.toHaveBeenCalled();
  });

  it("shows the server's reason when the attach is refused", () => {
    const {api, component} = createComponent();
    api.attachProjectKnowledgeRepository.mockReturnValue(
      throwError(() => ({error: {detail: 'Set its note root to knowledge first'}})),
    );
    component.kbAttachSelection.set('free');

    component.attachKnowledgeConnector();

    expect(component.kbAttachError()).toBe('Set its note root to knowledge first');
    expect(component.isAttachingKb()).toBe(false);
  });
});

describe('ProjectDetailPageComponent repository access', () => {
  it('re-grants the managed repositories to the viewer when the project opens', () => {
    // A vault shared with its creator only once 404s for them in Gitea; the
    // server re-grants on this call, as it does for a job's workspace.
    const {api, component} = createComponent();

    component.loadAll();

    expect(api.ensureProjectRepoAccess).toHaveBeenCalledTimes(1);
    expect(api.ensureProjectRepoAccess).toHaveBeenCalledWith('project-a');
  });
});

describe('ProjectDetailPageComponent new chat', () => {
  it('opens a new chat in this project', () => {
    const {component} = createComponent();
    component.startChatInProject();
    const router = (component as unknown as {router: {navigate: ReturnType<typeof vi.fn>}}).router;
    expect(router.navigate).toHaveBeenCalledExactlyOnceWith(['/'], {queryParams: {project: 'project-a'}});
  });
});

describe('ProjectDetailPageComponent archive lifecycle', () => {
  it('writes nothing until the confirmation is accepted', () => {
    // The raw confirm() this replaced was a browser dialog the app could
    // neither theme nor translate; what has to survive the swap is that the
    // write still waits for an answer.
    const {api, component} = createComponent();

    component.confirmArchive();

    expect(component.pendingLifecycle()).toBe('archived');
    expect(api.setProjectStatus).not.toHaveBeenCalled();
  });

  it('archives with a status-only body and says what it quiesced', () => {
    const {api, component} = createComponent();
    api.setProjectStatus.mockReturnValue(
      of({archived: true, loop_paused: true, officer_held: true, jobs_parked: 3}),
    );

    component.confirmArchive();
    component.applyLifecycle();

    expect(api.setProjectStatus).toHaveBeenCalledWith('project-a', 'archived');
    // Never refused because children are in flight — they are stopped, and the
    // user is told which ones.
    expect(component.archiveReport()).toContain(
      'projectDetail.settings.archivedReportLoop',
    );
    expect(component.archiveReport()).toContain(
      'projectDetail.settings.archivedReportJobs',
    );
    expect(component.pendingLifecycle()).toBeNull();
    expect(component.lifecycleError()).toBeNull();
  });

  it('reloads workspace defaults after the project refetch succeeds', () => {
    // can_edit follows an archive or unarchive without a page reload.
    const {api, component} = createComponent();
    api.setProjectStatus.mockReturnValue(of({archived: true}));
    api.getProjectWorkspaceDefaults.mockClear();

    component.confirmArchive();
    component.applyLifecycle();

    expect(api.getProjectWorkspaceDefaults).toHaveBeenCalledWith('project-a');
  });

  it('unarchives through the same path', () => {
    const {api, component} = createComponent();
    api.setProjectStatus.mockReturnValue(of({archived: false}));

    component.confirmUnarchive();
    component.applyLifecycle();

    expect(api.setProjectStatus).toHaveBeenCalledWith('project-a', 'active');
    // Unarchiving reports nothing: it deliberately resumes none of what
    // archiving paused.
    expect(component.archiveReport()).toBeNull();
  });

  it("surfaces the server's refusal instead of failing silently", () => {
    // This subscribe had no error callback at all, and the PATCH went through
    // `updateProject`, whose catchError erased the body first. A 409 landed
    // as a click that appeared to do nothing.
    const {api, component} = createComponent();
    const detail = 'This project is archived. Unarchive it before creating new work.';
    api.setProjectStatus.mockReturnValue(
      throwError(() => new HttpErrorResponse({status: 409, error: {detail}})),
    );

    component.confirmArchive();
    component.applyLifecycle();

    expect(component.lifecycleError()).toBe(detail);
    expect(component.lifecycleBusy()).toBe(false);
    expect(component.pendingLifecycle()).toBeNull();
  });
});

describe('ProjectDetailPageComponent archived read-only settings', () => {
  const ARCHIVED = {
    id: 'project-a',
    name: 'Better Resavio',
    description: 'A description',
    goal: 'A goal',
    status: 'archived' as const,
    is_default: false,
    default_config_name: 'developer',
    network_tier: 'internet-only' as const,
  };

  function archived() {
    const made = createComponent();
    made.component.project.set(ARCHIVED as never);
    return made;
  }

  it('reads the archived lock off the project, not off a separate flag', () => {
    const {component} = archived();
    expect(component.isArchived()).toBe(true);

    component.project.set({...ARCHIVED, status: 'active'} as never);
    expect(component.isArchived()).toBe(false);
  });

  it('keeps the settings values loaded and readable while archived', () => {
    // Archived is read-only, not hidden. The panel still has to show what the
    // project is configured to do, so the load path seeds every field
    // regardless of status; only the writes are refused.
    const {api, component} = archived();
    api.getProject.mockReturnValue(of(ARCHIVED));

    component.loadAll();

    expect(component.settingsName()).toBe('Better Resavio');
    expect(component.settingsConfigName()).toBe('developer');
    expect(component.settingsNetworkTier()).toBe('internet-only');
    expect(component.isArchived()).toBe(true);
  });

  it('attempts no field write at all while the project is archived', () => {
    // Prevention over reporting: the server would refuse each of these whole
    // with a 409, so none of them is sent.
    const {api, component} = archived();
    component.settingsName.set('Renamed');
    component.settingsConfigName.set('scholar');

    component.saveSettings();
    component.onRenameProject('Renamed');
    component.toggleProjectMemory(true);
    component.toggleProjectKnowledgeFeed(true);
    component.onNetworkTierChange('home-allowed');

    expect(api.updateProjectFields).not.toHaveBeenCalled();
    expect(api.updateProject).not.toHaveBeenCalled();
    // The name the header shows is still the stored one — no optimistic edit
    // was applied and then rolled back.
    expect(component.project()?.name).toBe('Better Resavio');
    expect(component.settingsNetworkTier()).toBeNull();
  });

  it('offers no way into overview edit mode while archived', () => {
    const {api, component} = archived();

    component.startEditOverview();

    expect(component.isEditingOverview()).toBe(false);
    component.saveOverview();
    expect(api.updateProjectFields).not.toHaveBeenCalled();
  });

  it('writes through the propagating call once the project is active again', () => {
    const {api, component} = archived();
    component.project.set({...ARCHIVED, status: 'active'} as never);
    component.settingsName.set('Renamed');
    component.settingsConfigName.set('developer');

    component.saveSettings();

    expect(api.updateProjectFields).toHaveBeenCalledWith('project-a', {name: 'Renamed'});
    // Never the swallowing one: its `null` on error is what hid the 409.
    expect(api.updateProject).not.toHaveBeenCalled();
  });

  it("shows the server's refusal when a save races an archive in another tab", () => {
    // Prevention cannot cover this: the form was opened on an active project.
    const {api, component} = archived();
    component.project.set({...ARCHIVED, status: 'active'} as never);
    const detail =
      'This project is archived and is read-only apart from its status. ' +
      'Unarchive it before editing anything else.';
    api.updateProjectFields.mockReturnValue(
      throwError(() => new HttpErrorResponse({status: 409, error: {detail}})),
    );
    component.settingsName.set('Renamed');

    component.saveSettings();

    expect(component.editError()).toBe(detail);
    expect(component.isSavingSettings()).toBe(false);
  });

  it('says why an inline rename snapped back instead of silently reverting', () => {
    // The old path was `updateProject` under a `next` that saw `null`: the
    // title reverted and nothing explained it.
    const {api, component} = archived();
    component.project.set({...ARCHIVED, status: 'active'} as never);
    const detail =
      'This project is archived and is read-only apart from its status. ' +
      'Unarchive it before editing anything else.';
    api.updateProjectFields.mockReturnValue(
      throwError(() => new HttpErrorResponse({status: 409, error: {detail}})),
    );

    component.onRenameProject('Renamed');

    expect(component.project()?.name).toBe('Better Resavio');
    expect(component.renameError()).toBe(detail);
  });

  it('rolls back a refused toggle so the control never lies about the server', () => {
    const {api, component} = archived();
    api.getProject.mockReturnValue(of({...ARCHIVED, status: 'active'}));
    component.loadAll();
    api.updateProjectFields.mockReturnValue(
      throwError(() => new HttpErrorResponse({status: 409, error: {detail: 'refused'}})),
    );

    component.onNetworkTierChange('home-allowed');

    expect(component.settingsNetworkTier()).toBe('internet-only');
    expect(component.editError()).toBe('refused');
  });
});

describe('ProjectDetailPageComponent project-memory toggle', () => {
  it('writes back the override it read with only memory.project_scoped changed', () => {
    // GET /api/projects/{id} serves default_config_override redacted (no
    // api_key, rclone_spec or workspace.remote) and the PATCH restores those
    // values only into sections the write leaves unchanged. So the toggle must
    // send every section it read, as read: dropping or reshaping one deletes
    // the stored secrets under it.
    const {api, component} = createComponent();
    const override = {
      memory: {project_scoped: true, recall_limit: 5},
      llm: {model: 'openrouter/some-model', base_url: 'https://openrouter.ai/api/v1'},
      workspace: {backend: 'sandbox', mounts: [{name: 'drive', path: '/mnt/d'}]},
    };
    component.project.set({
      id: 'project-a',
      name: 'P',
      status: 'active',
      default_config_override: override,
    } as never);

    component.toggleProjectMemory(false);

    expect(api.updateProjectFields).toHaveBeenCalledWith('project-a', {
      default_config_override: {
        ...override,
        memory: {project_scoped: false, recall_limit: 5},
      },
    });
  });
});

describe('ProjectDetailPageComponent knowledge-feed toggle', () => {
  // knowledge_injection.enabled in the project's default config: whether this
  // project's jobs get knowledge-base notes before each model call. The worker
  // base ships it off (owner decision 2026-12-07); the project layer reaches
  // jobs only, so sessions keep their own default.
  function withDefaults(config: Record<string, unknown> | null) {
    const made = createComponent();
    (
      made.component as unknown as {
        frameworkDefaults: {set: (v: Record<string, unknown> | null) => void};
      }
    ).frameworkDefaults.set(config);
    return made;
  }

  function withOverride(override: Record<string, unknown> | null) {
    const made = withDefaults({knowledge_injection: {enabled: false}});
    made.component.project.set({
      id: 'project-a',
      name: 'P',
      status: 'active',
      default_config_override: override,
    } as never);
    return made;
  }

  it('shows what the project stores when it stores a value', () => {
    expect(withOverride({knowledge_injection: {enabled: true}}).component.projectKnowledgeFeed()).toBe(true);
    expect(withOverride({knowledge_injection: {enabled: false}}).component.projectKnowledgeFeed()).toBe(false);
  });

  it("falls back to the worker base's value when the project stores none", () => {
    const {component} = withDefaults({knowledge_injection: {enabled: true}});
    component.project.set({id: 'project-a', name: 'P', status: 'active', default_config_override: null} as never);

    expect(component.projectKnowledgeFeed()).toBe(true);
  });

  it('shows off while neither the project nor the worker base is known, as jobs run', () => {
    const {component} = withDefaults(null);
    component.project.set({id: 'project-a', name: 'P', status: 'active'} as never);

    expect(component.projectKnowledgeFeed()).toBe(false);
  });

  it('writes back the override it read with only knowledge_injection.enabled changed', () => {
    // Same rule as the memory toggle: the GET serves the override redacted and
    // the PATCH restores secrets only into sections it leaves unchanged, so
    // every other section goes back exactly as read.
    const override = {
      memory: {project_scoped: true, recall_limit: 5},
      llm: {model: 'openrouter/some-model', base_url: 'https://openrouter.ai/api/v1'},
      knowledge_injection: {enabled: false, note: 'kept'},
    };
    const {api, component} = withOverride(override);

    component.toggleProjectKnowledgeFeed(true);

    expect(api.updateProjectFields).toHaveBeenCalledExactlyOnceWith('project-a', {
      default_config_override: {
        ...override,
        knowledge_injection: {enabled: true, note: 'kept'},
      },
    });
  });

  it('adds the section when the project has no override yet', () => {
    const {api, component} = withOverride(null);

    component.toggleProjectKnowledgeFeed(true);

    expect(api.updateProjectFields).toHaveBeenCalledExactlyOnceWith('project-a', {
      default_config_override: {knowledge_injection: {enabled: true}},
    });
  });
});

describe('ProjectDetailPageComponent workspace defaults', () => {
  it('loads the defaults with the project', () => {
    const {api, component} = createComponent();
    component.loadAll();
    expect(api.getProjectWorkspaceDefaults).toHaveBeenCalledWith('project-a');
    expect(component.workspaceDefaults()?.installation.jobs).toBe('container');
    expect(component.wdJobs()).toBeNull();
  });

  it('lets an owner save template references', () => {
    const {api, component} = createComponent({userRole: 'owner'});
    component.loadAll();
    component.wdJobs.set('container');
    component.wdContainer.set('Catalog/shared/container-minimal');
    component.saveWorkspaceDefaults();
    expect(api.putProjectWorkspaceDefaults).toHaveBeenCalledWith('project-a', {
      jobs: 'container',
      sessions: null,
      container: {name: 'container-minimal', scope: {kind: 'Catalog', name: 'shared'}},
      vm: null,
    });
  });

  it('can_edit: false makes the section read-only, even for an admin', () => {
    const {api, component, currentUser} = createComponent({userRole: 'owner'});
    currentUser.set({id: 'user-1', is_admin: true});
    api.getProjectWorkspaceDefaults.mockReturnValue(of({...WORKSPACE_DEFAULTS, can_edit: false}));
    component.loadAll();
    expect(component.canEditWorkspaceDefaults()).toBe(false);
  });

  it('can_edit: true makes it editable for a non-admin', () => {
    const {component} = createComponent({userRole: 'owner'});
    component.loadAll();
    expect(component.canEditWorkspaceDefaults()).toBe(true);
  });

  it('can_edit: true on an archived Project stays read-only', () => {
    const {api, component} = createComponent();
    api.getProjectWorkspaceDefaults.mockReturnValue(of({...WORKSPACE_DEFAULTS, can_edit: true}));
    component.loadAll();
    expect(component.canEditWorkspaceDefaults()).toBe(false);
  });

  it('lists no templates when the defaults GET fails', () => {
    const {api, component} = createComponent({userRole: 'owner'});
    api.getProjectWorkspaceDefaults.mockReturnValue(
      throwError(() => new HttpErrorResponse({status: 500})),
    );
    component.loadAll();
    expect(component.workspaceDefaults()).toBeNull();
    expect(api.listWorkspaceTemplates).not.toHaveBeenCalled();
  });

  it('hides VM choices when VMs are unavailable', () => {
    const {api, component} = createComponent({userRole: 'owner'});
    api.getProjectWorkspaceDefaults.mockReturnValue(of({...WORKSPACE_DEFAULTS, vm_available: false}));
    component.loadAll();
    expect(component.workspaceModes()).toEqual(['none', 'virtual', 'container']);
  });

  it('saves no VM values while VMs are unavailable', () => {
    // A row saved while VMs were on still carries them; the fields are
    // hidden now, and the server refuses VM values (422).
    const {api, component} = createComponent({userRole: 'owner'});
    api.getProjectWorkspaceDefaults.mockReturnValue(
      of({
        ...WORKSPACE_DEFAULTS,
        stored: {
          jobs: 'vm',
          sessions: 'vm',
          container: null,
          vm: {ref: {name: 'vm-full', scope: {kind: 'Catalog', name: 'shared'}}},
        },
        vm_available: false,
      }),
    );
    component.loadAll();
    component.wdContainer.set('Catalog/shared/container-minimal');
    component.saveWorkspaceDefaults();
    expect(api.putProjectWorkspaceDefaults).toHaveBeenCalledWith('project-a', {
      jobs: null,
      sessions: null,
      container: {name: 'container-minimal', scope: {kind: 'Catalog', name: 'shared'}},
      vm: null,
    });
  });

  function personalProject(accountTemplates: boolean) {
    const created = createComponent({userRole: 'owner'});
    created.api.getProject.mockReturnValue(
      of({id: 'project-a', status: 'active', is_default: true}),
    );
    created.api.getProjectWorkspaceDefaults.mockReturnValue(
      of({...WORKSPACE_DEFAULTS, account_templates: accountTemplates}),
    );
    created.component.loadAll();
    return created.api.listWorkspaceTemplates.mock.calls.map(([kind, name]) => `${kind}/${name}`);
  }

  it('account_templates: true lists Account/me', () => {
    expect(personalProject(true)).toEqual(['Catalog/shared', 'Project/project-a', 'Account/me']);
  });

  it("account_templates: false does not list Account/me, even when the Project is_default", () => {
    expect(personalProject(false)).toEqual(['Catalog/shared', 'Project/project-a']);
  });
});

describe('ProjectDetailPageComponent network', () => {
  /** A non-admin owner's view: the installation's default is Internet only,
   *  so Home LAN allowed is wider than they may store. */
  const NETWORK: NetworkDefaults = {
    stored: null,
    effective: {tier: 'internet-only', source: 'installation'},
    installation: 'internet-only',
    choices: [
      {tier: 'no-internet', allowed: true},
      {tier: 'internet-only', allowed: true},
      {tier: 'home-allowed', allowed: false},
    ],
    project_choices: [
      {tier: 'no-internet', allowed: true},
      {tier: 'internet-only', allowed: true},
      {tier: 'home-allowed', allowed: false},
    ],
  };
  const me = (role: ProjectMemberRole) => [{project_id: 'project-a', user_id: 'user-1', role, joined_at: ''}];

  function owner(network: NetworkDefaults | null = NETWORK, stored: string | null = null) {
    const made = createComponent({userRole: 'owner'});
    made.api.getProject.mockReturnValue(
      of({id: 'project-a', status: 'active', is_default: false, network_tier: stored}),
    );
    made.api.getProjectMembers.mockReturnValue(of(me('owner')));
    made.api.getProjectWorkspaceDefaults.mockReturnValue(
      of(network ? {...WORKSPACE_DEFAULTS, network: {...network, stored: stored as never}} : WORKSPACE_DEFAULTS),
    );
    made.component.loadAll();
    return made;
  }

  it('shows the card to an owner and an admin, not to an editor', () => {
    expect(owner().component.canSetNetwork()).toBe(true);

    const editor = createComponent({userRole: 'editor'});
    editor.component.members.set(me('editor'));
    expect(editor.component.canSetNetwork()).toBe(false);

    editor.currentUser.set({id: 'user-1', is_admin: true});
    expect(editor.component.canSetNetwork()).toBe(true);
  });

  it('shows no card when the server sends no network block (an older server)', () => {
    const {component} = owner(null);
    expect(component.projectNetwork()).toBeNull();
  });

  it('starts with the installation default, then the networks, a wider one disabled', () => {
    const {component} = owner();
    expect(component.settingsNetworkTier()).toBeNull();
    expect(component.networkTierLabel(component.projectNetwork()!.installation)).toBe('network.tier.internet-only');
    expect(component.networkChoices()).toEqual([
      {value: 'no-internet', label: 'network.tier.no-internet', disabled: false},
      {value: 'internet-only', label: 'network.tier.internet-only', disabled: false},
      {value: 'home-allowed', label: 'network.tier.home-allowed (network.adminOnly)', disabled: true},
    ]);
  });

  it('saves a network through the PATCH, then refreshes the default it shows', () => {
    const {api, component} = owner();
    api.getProjectWorkspaceDefaults.mockReturnValue(
      of({...WORKSPACE_DEFAULTS, network: {...NETWORK, stored: 'no-internet', effective: {tier: 'no-internet', source: 'project'}}}),
    );

    component.onNetworkTierChange('no-internet');

    expect(api.updateProjectFields).toHaveBeenCalledExactlyOnceWith('project-a', {network_tier: 'no-internet'});
    expect(api.putProjectWorkspaceDefaults).not.toHaveBeenCalled();
    expect(component.settingsNetworkTier()).toBe('no-internet');
    expect(component.projectNetwork()?.effective).toEqual({tier: 'no-internet', source: 'project'});
  });

  it('the installation default option clears it with an explicit null', () => {
    const {api, component} = owner(NETWORK, 'no-internet');
    expect(component.settingsNetworkTier()).toBe('no-internet');

    component.onNetworkTierChange('');

    expect(api.updateProjectFields).toHaveBeenCalledExactlyOnceWith('project-a', {network_tier: null});
    expect(component.settingsNetworkTier()).toBeNull();
  });

  it("shows the server's 422 and goes back to the stored network", () => {
    const {api, component} = owner(NETWORK, 'no-internet');
    const detail =
      'This project may default to no-internet or internet-only: the installation\'s default is ' +
      'internet-only, and only an administrator can choose a wider network.';
    api.updateProjectFields.mockReturnValue(
      throwError(() => new HttpErrorResponse({status: 422, error: {detail}})),
    );

    component.onNetworkTierChange('home-allowed');

    expect(component.editError()).toBe(detail);
    expect(component.settingsNetworkTier()).toBe('no-internet');
  });

  it('keeps unsaved workspace defaults edits when the network refresh lands', () => {
    const {component} = owner();
    component.wdJobs.set('virtual');

    component.onNetworkTierChange('no-internet');

    expect(component.wdJobs()).toBe('virtual');
  });

  it('sends nothing for a name it does not know, or for the stored value', () => {
    const {api, component} = owner(NETWORK, 'internet-only');
    component.onNetworkTierChange('intranet');
    component.onNetworkTierChange('internet-only');
    expect(api.updateProjectFields).not.toHaveBeenCalled();
  });
});

describe('ProjectDetailPageComponent personal project lock', () => {
  // Mirrors the API (personal_memory §4.8): a personal project's vault holds
  // its owner's personal memory, and its owner stays its only owner.
  const repo = (role: ProjectRepository['role'], is_managed: boolean) =>
    ({id: 'r', project_id: 'project-a', name: 'r', role, is_managed}) as ProjectRepository;
  const owner = {project_id: 'project-a', user_id: 'user-1', role: 'owner', joined_at: ''} as const;

  it("offers no Remove on a personal project's managed vault", () => {
    const {component} = createComponent();

    expect(component.canRemoveRepo({is_default: true}, repo('knowledge', true))).toBe(false);
    expect(component.canRemoveRepo({is_default: false}, repo('knowledge', true))).toBe(true);
    expect(component.canRemoveRepo({is_default: true}, repo('source', true))).toBe(true);
    expect(component.canRemoveRepo({is_default: false}, repo('jobs', true))).toBe(false);
  });

  it('locks the owner row of a personal project only', () => {
    const {component} = createComponent();

    expect(component.isPersonalOwner({is_default: true}, owner)).toBe(true);
    expect(component.isPersonalOwner({is_default: true}, {...owner, role: 'viewer'})).toBe(false);
    expect(component.isPersonalOwner({is_default: false}, owner)).toBe(false);
  });
});

describe('ProjectDetailPageComponent personal memory switch', () => {
  it('lets the project owner and an admin set it, nobody else', () => {
    const owner = createComponent({userRole: 'owner'});
    owner.component.members.set([{project_id: 'project-a', user_id: 'user-1', role: 'owner', joined_at: ''}]);
    expect(owner.component.canSetPersonalMemory()).toBe(true);

    const editor = createComponent({userRole: 'editor'});
    editor.component.members.set([{project_id: 'project-a', user_id: 'user-1', role: 'editor', joined_at: ''}]);
    expect(editor.component.canSetPersonalMemory()).toBe(false);

    const admin = createComponent({userRole: 'viewer'});
    admin.currentUser.set({id: 'user-1', is_admin: true});
    expect(admin.component.canSetPersonalMemory()).toBe(true);
  });
});

describe('ProjectDetailPageComponent link access from the capability matrix', () => {
  it('offers the read-only switch only where the driver has both levels', () => {
    const {component} = createComponent({drivers: BUILTIN_DRIVERS});
    expect(component.linkAccess({type: 'postgresql'})).toBe('choice');
    expect(component.linkAccess({type: 'kb'})).toBe('read_only');
    // An MCP server binds every tool it lists: there is no read-only level.
    expect(component.linkAccess({type: 'mcp'})).toBe('read_write');
  });

  it('names what enforces the level a link binds, which is where it is true', () => {
    const {component} = createComponent({drivers: BUILTIN_DRIVERS});
    const level = (type: Datasource['type'], readOnly: boolean | null, config?: object) =>
      component.linkAccessLevel({type, project_read_only: readOnly, config});
    // A read-only link floors the connector: Postgres's READ ONLY transaction.
    expect(level('postgresql', true)?.enforced_by).toContain('READ ONLY transaction');
    expect(level('postgresql', null)?.id).toBe('ReadWrite');
    expect(level('postgresql', false)?.id).toBe('ReadWrite');
    expect(level('mcp', null)?.enforced_by).toContain('MCP server');
    expect(level('kb', null)?.enforced_by).toContain('never the URL');
    // The read-only of a declared-only driver is advisory, and says so.
    expect(level('generic', true)?.advisory).toBe(true);
    // A tiered driver keeps its stored tier, else the driver's default.
    expect(level('email', true)?.id).toBe('read');
    expect(level('email', null, {access: 'send'})?.id).toBe('send');
    expect(level('email', null)?.id).toBe('draft');
  });

  it('says a GitHub App connector\'s read-only is enforced, at its own rule too', () => {
    const {component} = createComponent({drivers: BUILTIN_DRIVERS});
    const app = {forge: 'github', github_app: {app_id: '1', installation_id: '2'}};
    const level = (over: object) =>
      component.linkAccessLevel({type: 'repository', config: app, ...over});
    // A read-only link: enforced (the token's contents: read), not advisory.
    expect(level({project_read_only: true})).toMatchObject({id: 'ReadOnly', advisory: false});
    // The connector's own read-only, or public with the flag never set.
    expect(level({read_only: true})?.id).toBe('ReadOnly');
    expect(level({is_global: true, read_only: null})?.id).toBe('ReadOnly');
    // Published read-write by its owner, on a read-write link.
    expect(level({is_global: true, read_only: false})?.id).toBe('ReadWrite');
    expect(component.githubAppReadOnly({type: 'repository', config: app, read_only: true})).toBe(true);
    // A token repository keeps the declared-only line.
    expect(
      component.linkAccessLevel({type: 'repository', config: {forge: 'github'}, project_read_only: true})
        ?.advisory,
    ).toBe(true);
    expect(component.githubAppReadOnly({type: 'repository', config: {forge: 'github'}, read_only: true})).toBe(false);
  });

  it('binds a strict driver read-only only at a level that writes nothing', () => {
    const postgres = BUILTIN_DRIVERS.find((driver) => driver.name === 'srw.postgresql/v1')!;
    const level = (id: string, rank: number, writes: 'none' | 'reviewed' | 'direct') => ({
      id,
      rank,
      tools: [],
      enforced_by: `${id} line`,
      advisory: false,
      writes,
    });
    const strict = (levels: ReturnType<typeof level>[]): ConnectorDriver => ({
      ...postgres,
      name: 'acme.folder/v1',
      legacy_type: 'folder',
      default_access: null,
      access_levels: levels,
    });
    const folder = 'folder' as Datasource['type'];
    const full = strict([
      level('read_only', 10, 'none'),
      level('protected', 20, 'reviewed'),
      level('read_write', 30, 'direct'),
    ]);
    let created = createComponent({drivers: [...BUILTIN_DRIVERS, full]});
    expect(created.component.linkAccess({type: folder})).toBe('choice');
    expect(created.component.linkAccessLevel({type: folder, project_read_only: true})?.id).toBe('read_only');
    expect(created.component.linkAccessLevel({type: folder, read_only: true})?.id).toBe('read_only');
    expect(created.component.linkAccessLevel({type: folder, project_read_only: false})?.id).toBe('read_write');
    // Without a level that writes nothing, a read-only link binds nothing:
    // no "read-only" that is really reviewed writes.
    const noReader = strict([level('protected', 20, 'reviewed'), level('read_write', 30, 'direct')]);
    created = createComponent({drivers: [...BUILTIN_DRIVERS, noReader]});
    expect(created.component.linkAccess({type: folder})).toBe('read_write');
    expect(created.component.linkAccessLevel({type: folder, project_read_only: true})).toBeNull();
    expect(created.component.linkAccessLevel({type: folder})?.id).toBe('read_write');
  });

  it("binds the stricter of the link and the creator's read-only tag", () => {
    const {component} = createComponent({drivers: BUILTIN_DRIVERS});
    const row = (over: object) => ({type: 'postgresql' as const, config: {}, ...over});
    // A read-write link cannot lift the creator's tag (decision 31) ...
    expect(component.linkAccessLevel(row({read_only: true, project_read_only: false}))?.id)
      .toBe('ReadOnly');
    // ... nor a public connector's with no mode set (decision 32).
    expect(component.linkAccessLevel(row({is_global: true, read_only: null}))?.id).toBe('ReadOnly');
    // Published read-write, the link decides.
    expect(component.linkAccessLevel(row({is_global: true, read_only: false}))?.id).toBe('ReadWrite');
    expect(
      component.linkAccessLevel(row({is_global: true, read_only: false, project_read_only: true}))?.id,
    ).toBe('ReadOnly');
    expect(component.linkAccessLevel(row({read_only: false}))?.id).toBe('ReadWrite');
  });

  it("shows a creator's read-only tag instead of the switch, and says why", () => {
    const {component} = createComponent({drivers: BUILTIN_DRIVERS});
    const tagged = {type: 'postgresql' as const, read_only: true};
    expect(component.creatorReadOnly(tagged)).toBe(true);
    expect(component.linkAccessShown(tagged)).toBe('read_only');
    expect(component.creatorReadOnly({type: 'postgresql', is_global: true, read_only: null})).toBe(true);
    expect(component.creatorReadOnly({type: 'postgresql', read_only: false})).toBe(false);
    expect(component.linkAccessShown({type: 'postgresql'})).toBe('choice');
    // A driver that is read-only anyway needs no note.
    expect(component.creatorReadOnly({type: 'kb', read_only: true})).toBe(false);
    const enText = (en as {projectDetail: {datasources: Record<string, string>}})
      .projectDetail.datasources['accessCreatorReadOnly'];
    const deText = (de as {projectDetail: {datasources: Record<string, string>}})
      .projectDetail.datasources['accessCreatorReadOnly'];
    expect(enText).toMatch(/everyone who uses it/);
    expect(deText).toMatch(/alle, die ihn nutzen/);
  });

  it("ignores a link change the creator's tag would override", () => {
    const {api, component} = createComponent({drivers: BUILTIN_DRIVERS});
    const updateProjectDatasource = vi.fn().mockReturnValue(of({status: 'updated'}));
    (api as unknown as {updateProjectDatasource: unknown}).updateProjectDatasource =
      updateProjectDatasource;
    component.projectDatasources.set([
      {
        ...datasource('pg-1'),
        read_only: true,
        linked_at: '',
        project_read_only: null,
        project_description: null,
      },
    ]);
    component.updateDatasourceReadOnly('pg-1', 'false');
    expect(updateProjectDatasource).not.toHaveBeenCalled();
  });

  it('keeps the KB rule until the matrix loads', () => {
    const {component} = createComponent({drivers: null});
    expect(component.linkAccess({type: 'kb'})).toBe('read_only');
    expect(component.linkAccess({type: 'mcp'})).toBe('choice');
    expect(component.linkAccessLevel({type: 'kb'})).toBeNull();
  });

  it('ignores a read-only change for a link with one level', () => {
    const {api, component} = createComponent({drivers: BUILTIN_DRIVERS});
    const updateProjectDatasource = vi.fn().mockReturnValue(of({status: 'updated'}));
    (api as unknown as {updateProjectDatasource: unknown}).updateProjectDatasource =
      updateProjectDatasource;
    component.projectDatasources.set([
      {...datasource('mcp-1', {type: 'mcp'}), linked_at: '', project_read_only: null, project_description: null},
      {...datasource('pg-1'), linked_at: '', project_read_only: null, project_description: null},
    ]);
    component.updateDatasourceReadOnly('mcp-1', 'true');
    expect(updateProjectDatasource).not.toHaveBeenCalled();
    component.updateDatasourceReadOnly('pg-1', 'true');
    expect(updateProjectDatasource).toHaveBeenCalledWith('project-a', 'pg-1', {read_only: true});
  });

  it('loads the matrix with the linked connectors', () => {
    const {component, connectorDrivers} = createComponent({drivers: BUILTIN_DRIVERS});
    component.loadProjectDatasources();
    expect(connectorDrivers.load).toHaveBeenCalled();
  });
});

describe('ProjectDetailPageComponent cloud storage settings', () => {
  it('has no project read-only switch: the folder has its connector level', () => {
    // The server dropped projects.cloud_storage_read_only (main cloud slice 8).
    const {component} = createComponent();
    expect('toggleCloudReadOnly' in component).toBe(false);
    expect('settingsCloudReadOnly' in component).toBe(false);
    // The hint names the group of the Connectors tab that holds the level.
    expect(en.projectDetail.settings.cloudAccessHint).toContain(
      en.projectDetail.datasources.groups.included.title,
    );
    expect(de.projectDetail.settings.cloudAccessHint).toContain(
      de.projectDetail.datasources.groups.included.title,
    );
    expect('readOnlyAgent' in en.projectDetail.settings).toBe(false);
  });

  it('says why a project has no folder, from the stored error kind', () => {
    const {component} = createComponent();
    const failed = en.projectDetail.settings.cloudFolderFailed as Record<string, string>;
    const failedDe = de.projectDetail.settings.cloudFolderFailed as Record<string, string>;
    const text = (kind: string) =>
      failed[component.cloudFolderFailureKey(kind).split('.').pop() as string];

    expect(text('already_exists')).toContain('Rename the project');
    expect(text('permission_denied')).toContain('refused');
    expect(text('unavailable')).toContain('could not be reached');
    // The main cloud is configured but its installation is not proven.
    expect(text('main_cloud_unavailable')).toContain('not connected to the cloud');
    // Any kind the page has no text of its own for gets the general one.
    expect(component.cloudFolderFailureKey('invalid_request')).toBe(
      'projectDetail.settings.cloudFolderFailed.other',
    );
    expect(Object.keys(failedDe).sort()).toEqual(Object.keys(failed).sort());
  });
});

describe('ProjectDetailPageComponent cloud link', () => {
  // The real template with inert child elements: what the page says the link is.
  // `owner` is the project's owner; the viewer is user-1.
  const cloudLinks = (isDefault: boolean, {owner = 'user-1', isAdmin = false} = {}) => {
    const project = {
      id: 'project-a',
      name: 'Agentur',
      status: 'active',
      is_default: isDefault,
      cloud_storage_url: 'https://cloud.example/files',
    };
    TestBed.configureTestingModule({
      imports: [
        TranslocoTestingModule.forRoot({
          langs: {en},
          translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
          preloadLangs: true,
        }),
      ],
      providers: [
        {
          provide: ApiService,
          useValue: {
            ...createComponent({userRole: 'owner'}).api,
            getUsers: () => of([]),
            getExpertDetail: () => of(null),
          },
        },
        {provide: ActivatedRoute, useValue: {paramMap: of({get: () => null}), queryParamMap: of({get: () => null})}},
        {provide: Router, useValue: {navigate: vi.fn()}},
        {provide: UserService, useValue: {currentUser: signal({id: 'user-1', is_admin: isAdmin})}},
        {
          provide: CapabilitiesService,
          useValue: {
            datasourceScopeAutoAttachAvailable: () => true,
            datasourceScopeAutoAttachAvailability$: of(true),
            personalMemoryAvailable: () => true,
            canRunUnattendedOperations: () => true,
          },
        },
        {provide: PersonalMemoryService, useValue: {}},
        {provide: ViewportService, useValue: {isMobile: signal(false)}},
        {provide: ConnectorDriversService, useValue: {drivers: signal(null), load: vi.fn(), forType: () => null}},
      ],
    }).overrideComponent(ProjectDetailPageComponent, {
      set: {imports: [TranslocoPipe, ProjectNamePipe], schemas: [NO_ERRORS_SCHEMA]},
    });
    const fixture = TestBed.createComponent(ProjectDetailPageComponent);
    fixture.componentInstance.project.set(project as never);
    fixture.componentInstance.members.set([{project_id: 'project-a', user_id: owner, role: 'owner', joined_at: ''}]);
    const links = (tab: 'overview' | 'settings') => {
      fixture.componentInstance.activeTab.set(tab);
      fixture.detectChanges();
      const link = (fixture.nativeElement as HTMLElement).querySelector(`a[href="${project.cloud_storage_url}"]`);
      const text = (element: Element | null | undefined) => element?.textContent?.replace(/\s+/g, ' ').trim();
      return {link: text(link), section: text(link?.closest('.settings-group'))};
    };
    return {overview: links('overview'), settings: links('settings')};
  };

  afterEach(() => TestBed.resetTestingModule());

  it("calls a personal project's link the user's own cloud, never a folder under the project's name", () => {
    const {overview, settings} = cloudLinks(true);
    expect(overview.link).toBe('Open My cloud (only you)');
    expect(settings.link).toBe('My cloud (only you) open_in_new');
    expect(settings.section).toContain('not a folder of this project');
    expect(settings.section).not.toContain('Agentur');
    expect(settings.section).not.toContain('Agents get this folder');
    // The connector is called the same.
    expect(settings.link).toContain(en.datasources.platform.kind.userCloudRoot);
  });

  it("does not call another user's cloud the administrator's own", () => {
    const {overview, settings} = cloudLinks(true, {owner: 'user-2', isAdmin: true});
    expect(overview.link).toBe('Open Project Folder');
    expect(settings.link).toBe('Agentur open_in_new');
    expect(settings.section).not.toContain('only you');
  });

  it("keeps a team project's link a folder under the project's name", () => {
    const {overview, settings} = cloudLinks(false);
    expect(overview.link).toBe('Open Project Folder');
    expect(settings.link).toBe('Agentur open_in_new');
    expect(settings.section).toContain('Agents get this folder');
  });
});

describe("ProjectDetailPageComponent the project's own connectors", () => {
  const PROJECT = '11111111-1111-1111-1111-111111111111';

  function linked(id: string, overrides: Partial<Datasource> = {}): ProjectDatasource {
    return {
      ...datasource(id, overrides),
      linked_at: '',
      project_read_only: null,
      project_description: null,
    };
  }

  const FOLDER = linked('folder', {
    type: 'cloud_folder',
    connection_url: null,
    config: {},
    managed_key: `project-cloud:${PROJECT}`,
  });

  it('keeps the link: no Unlink, the project manages it', () => {
    const {component} = createComponent({drivers: BUILTIN_DRIVERS});
    expect(component.managedLabelKey(FOLDER)).toBe('datasources.platform.managedByProject');
    // Written before the key: the older marker on the knowledge base.
    expect(
      component.managedLabelKey(linked('kb', {type: 'kb', config: {native_project_id: PROJECT}})),
    ).toBe('datasources.platform.managedByProject');
    expect(component.managedLabelKey(linked('pg'))).toBeNull();
  });

  it('shows the level the folder binds at instead of the read-only switch', () => {
    const {component} = createComponent({drivers: BUILTIN_DRIVERS});
    // A cloud folder's driver offers read-only and read-write ...
    expect(component.linkAccessShown(FOLDER)).toBe('choice');
    // ... but the project's own link is not this table's to set.
    expect(component.linkAccessManaged(FOLDER)).toBe(true);
    expect(component.linkAccessLevel(FOLDER)?.id).toBe('read_write');
    expect(component.accessLevelKey('read_write')).toBe('datasources.accessLevel.read_write');
    expect(en.datasources.accessLevel.read_write).toBe('Read-write');
    // A user's own link keeps its switch, and the KB its fixed level.
    expect(component.linkAccessManaged(linked('pg'))).toBe(false);
    expect(
      component.linkAccessManaged(linked('kb', {type: 'kb', managed_key: `project-kb:${PROJECT}`})),
    ).toBe(false);
  });

  it('shows no switch before the matrix loads either', () => {
    const {component} = createComponent({drivers: null});
    expect(component.linkAccessManaged(FOLDER)).toBe(true);
    expect(component.linkAccessLevel(FOLDER)).toBeNull();
  });

  it('lists the cloud folder links on their own, with a default level each', () => {
    const {component} = createComponent({drivers: BUILTIN_DRIVERS});
    const copy = linked('copy', {
      type: 'cloud_folder_checkout',
      connection_url: null,
      config: {},
      managed_key: `project-cloud-checkout:${PROJECT}`,
    });
    component.projectDatasources.set([FOLDER, copy, linked('pg')]);
    expect(component.cloudFolderLinks().map((ds) => ds.id)).toEqual(['folder', 'copy']);
    expect(component.otherLinks().map((ds) => ds.id)).toEqual(['pg']);
    // Without a level of its own, the driver's default, else its highest.
    expect(component.linkDefaultLevel(FOLDER)).toBe('read_write');
    expect(component.linkLevel({...FOLDER, project_access: 'protected'})).toBe('protected');
    expect(component.linkLevelEnforcedBy({...FOLDER, project_access: 'read_only'})).toContain('reader account');
    expect(component.linkKindLabelKey(FOLDER)).toBe('datasources.platform.kind.projectCloud');
    expect(component.linkKindLabelKey(copy)).toBe('datasources.platform.kind.projectCloudCheckout');
  });

  it('offers the levels the eligible list says this cloud offers', () => {
    const {api, component} = createComponent({drivers: BUILTIN_DRIVERS});
    api.getProjectDatasources.mockReturnValue(of([FOLDER, linked('pg')]));
    api.getEligibleDatasources.mockReturnValue(of([
      {
        ...FOLDER,
        default_selected: true,
        access: {
          levels: [
            {id: 'read_only', rank: 10, writes: 'none', offered: false, reason: 'level_not_offered', detail: 'no reader here'},
            {id: 'protected', rank: 20, writes: 'reviewed', offered: false, reason: 'level_not_offered'},
            {id: 'read_write', rank: 30, writes: 'direct', offered: true},
          ],
          default: 'read_write',
          default_origin: 'driver_default',
        },
      },
    ]));
    component.loadProjectDatasources();
    // One read for the project, no execution kind and any tier.
    expect(api.getEligibleDatasources).toHaveBeenCalledWith(['project-a']);
    expect(component.linkLevels(FOLDER).map((level) => [level.id, level.offered])).toEqual([
      ['read_only', false],
      ['protected', false],
      ['read_write', true],
    ]);
    expect(component.linkDefaultLevel(FOLDER)).toBe('read_write');
  });

  it('reads no levels for a project without cloud folders', () => {
    const {api, component} = createComponent({drivers: BUILTIN_DRIVERS});
    api.getProjectDatasources.mockReturnValue(of([linked('pg')]));
    component.loadProjectDatasources();
    expect(api.getEligibleDatasources).not.toHaveBeenCalled();
  });

  it('saves a default level, and clears it back to the driver default', () => {
    const {api, component} = createComponent({drivers: BUILTIN_DRIVERS});
    const setAccess = vi.fn().mockReturnValue(of({status: 'updated'}));
    (api as unknown as {setProjectDatasourceAccess: unknown}).setProjectDatasourceAccess = setAccess;
    component.projectDatasources.set([FOLDER]);
    component.updateLinkAccess('folder', 'protected');
    expect(setAccess).toHaveBeenCalledWith('project-a', 'folder', 'protected');
    expect(api.getProjectDatasources).toHaveBeenCalled();
    component.projectDatasources.set([{...FOLDER, project_access: 'protected'}]);
    component.updateLinkAccess('folder', '');
    expect(setAccess).toHaveBeenLastCalledWith('project-a', 'folder', null);
    // Nothing to save, and never for a link with the read-only switch.
    setAccess.mockClear();
    component.projectDatasources.set([FOLDER, linked('pg')]);
    component.updateLinkAccess('folder', '');
    component.updateLinkAccess('pg', 'read_only');
    expect(setAccess).not.toHaveBeenCalled();
  });

  it("says why a level was refused, and shows the stored one again", () => {
    const {api, component} = createComponent({drivers: BUILTIN_DRIVERS});
    (api as unknown as {setProjectDatasourceAccess: unknown}).setProjectDatasourceAccess = vi
      .fn()
      .mockReturnValue(throwError(() => new HttpErrorResponse({
        status: 422,
        error: {detail: {code: 'link_access_not_offered', message: "Cloud folder does not offer the access level 'protected'"}},
      })));
    component.projectDatasources.set([FOLDER]);
    const revision = component.linkAccessRevision();
    component.updateLinkAccess('folder', 'protected');
    expect(component.cloudFolderError()).toBeTruthy();
    expect(component.linkAccessRevision()).toBe(revision + 1);
    expect(component.savingLinkAccess()).toBeNull();
    expect(en.projectDetail.datasources.cloudFolders.saveFailed).toBeTruthy();
    expect(de.projectDetail.datasources.cloudFolders.saveFailed).toBeTruthy();
  });

  it('never sends a link access change for it', () => {
    const {api, component} = createComponent({drivers: BUILTIN_DRIVERS});
    const updateProjectDatasource = vi.fn().mockReturnValue(of({status: 'updated'}));
    (api as unknown as {updateProjectDatasource: unknown}).updateProjectDatasource =
      updateProjectDatasource;
    component.projectDatasources.set([FOLDER]);
    component.updateDatasourceReadOnly('folder', 'true');
    expect(updateProjectDatasource).not.toHaveBeenCalled();
  });
});

describe('ProjectDetailPageComponent connectors tab', () => {
  const PROJECT = '22222222-2222-2222-2222-222222222222';

  function linked(id: string, overrides: Partial<ProjectDatasource> = {}): ProjectDatasource {
    return {...linkedDatasource(id), ...overrides};
  }

  const KB = linked('kb', {type: 'kb', managed_key: `project-kb:${PROJECT}`});
  const FOLDER = linked('folder', {
    type: 'cloud_folder',
    connection_url: null,
    config: {},
    managed_key: `project-cloud:${PROJECT}`,
  });
  const COPY = linked('copy', {
    type: 'cloud_folder_checkout',
    connection_url: null,
    config: {},
    managed_key: `project-cloud-checkout:${PROJECT}`,
  });
  const MEMORY = linked('memory', {
    type: 'project_memory',
    connection_url: null,
    config: {},
    managed_key: `project-memory:${PROJECT}`,
  });

  function withUpdate() {
    const made = createComponent({drivers: BUILTIN_DRIVERS});
    const updateProjectDatasource = vi.fn().mockReturnValue(of({status: 'updated'}));
    (made.api as unknown as {updateProjectDatasource: unknown}).updateProjectDatasource =
      updateProjectDatasource;
    return {...made, updateProjectDatasource};
  }

  it("lists what SRW keeps for the project first, in a fixed order, then what was linked", () => {
    const {component} = createComponent({drivers: BUILTIN_DRIVERS});
    // As the server sends them: by link time, the knowledge base first.
    component.projectDatasources.set([MEMORY, KB, linked('pg'), COPY, FOLDER, linked('mail', {type: 'email'})]);

    const groups = component.connectorGroups();
    expect(groups.map((group) => group.id)).toEqual(['included', 'linked']);
    expect(groups[0].rows.map((ds) => ds.id)).toEqual(['folder', 'copy', 'kb', 'memory']);
    expect(groups[1].rows.map((ds) => ds.id)).toEqual(['pg', 'mail']);
  });

  it('always shows the linked group, since it carries the Link action', () => {
    const {component} = createComponent({drivers: BUILTIN_DRIVERS});
    expect(component.connectorGroups()).toEqual([{id: 'linked', rows: []}]);

    component.projectDatasources.set([FOLDER]);
    expect(component.connectorGroups().map((group) => [group.id, group.rows.length])).toEqual([
      ['included', 1],
      ['linked', 0],
    ]);
  });

  it('names a connector SRW keeps for what it is to the project', () => {
    const {component} = createComponent({drivers: BUILTIN_DRIVERS});
    expect(component.linkTitleKey(FOLDER)).toBe('datasources.platform.kind.projectCloud');
    expect(component.linkTitleKey(KB)).toBe('datasources.platform.kind.projectKb');
    expect(component.linkTitleKey(MEMORY)).toBe('datasources.platform.kind.projectMemory');
    // A member's own connector shows its name.
    expect(component.linkTitleKey(linked('pg'))).toBeNull();
  });

  it("shows the connection state on the reader's own My cloud only", () => {
    const {component} = createComponent({drivers: BUILTIN_DRIVERS});
    const root = (user: string) =>
      linked('root', {type: 'cloud_folder', config: {}, managed_key: `user-cloud-root:${user}`});
    expect(component.ownCloudRoot(root('user-1'))).toBe(true);
    // Another member's: its state is not the reader's to see or to change.
    expect(component.ownCloudRoot(root('user-2'))).toBe(false);
    expect(component.ownCloudRoot(FOLDER)).toBe(false);
    expect(component.ownCloudRoot(linked('box', {type: 'cloud_outbox', managed_key: 'cloud-outbox:user-1'}))).toBe(false);
    expect(component.ownCloudRoot(linked('pg'))).toBe(false);
  });

  it('gives every type an icon, and an unknown one the generic icon', () => {
    const {component} = createComponent();
    expect(component.typeIcon('postgresql')).toBe('database');
    expect(component.typeIcon('cloud_folder')).toBe('folder');
    expect(component.typeIcon('a_driver_from_next_year')).toBe('storage');
  });

  it("lets a link's note be written everywhere but on a cloud folder", () => {
    const {component} = createComponent({drivers: BUILTIN_DRIVERS});
    expect(component.linkNoteEditable(linked('pg'))).toBe(true);
    expect(component.linkNoteEditable(KB)).toBe(true);
    expect(component.linkNoteEditable(FOLDER)).toBe(false);
    expect(component.linkNoteEditable(COPY)).toBe(false);
    // Nor on the memories, which no agent gets as a connector.
    expect(component.linkNoteEditable(MEMORY)).toBe(false);
  });

  it('shows the access of the memories in words, not as the driver spells it', () => {
    const {component} = createComponent({drivers: BUILTIN_DRIVERS});
    expect(component.linkAccessManaged(MEMORY)).toBe(true);
    expect(component.accessLevelKey(component.linkAccessLevel(MEMORY)!.id)).toBe('projectDetail.datasources.accessReadWrite');
  });

  it("does not copy the connector's description onto the link when the note is left as shown", () => {
    const {component, updateProjectDatasource} = withUpdate();
    component.projectDatasources.set([linked('pg', {description: 'Bookings and guests'})]);

    component.editingLinkNote.set('pg');
    component.saveLinkNote('pg', 'Bookings and guests ');

    expect(updateProjectDatasource).not.toHaveBeenCalled();
    expect(component.editingLinkNote()).toBeNull();
  });

  it('saves a changed note, and clears it when the text is removed', () => {
    const {api, component, updateProjectDatasource} = withUpdate();
    const row = linked('pg', {description: 'Bookings and guests', project_description: 'Read only here'});
    // The list reloads after each save.
    api.getProjectDatasources.mockReturnValue(of([row]));
    component.projectDatasources.set([row]);

    component.editingLinkNote.set('pg');
    component.saveLinkNote('pg', 'Ask before any write');
    expect(updateProjectDatasource).toHaveBeenLastCalledWith('project-a', 'pg', {
      description: 'Ask before any write',
    });

    component.editingLinkNote.set('pg');
    component.saveLinkNote('pg', '   ');
    expect(updateProjectDatasource).toHaveBeenLastCalledWith('project-a', 'pg', {description: null});
  });

  it("shows a kept knowledge base's own wording as text, and only the project's note as the note", () => {
    const {component} = createComponent({drivers: BUILTIN_DRIVERS});
    // SRW's description reaches no agent (the server sends only the note).
    expect(component.keptLink(KB)).toBe(true);
    expect(component.linkNote({...KB, description: "This project's knowledge base"})).toBe('');
    expect(
      component.linkNote({...KB, description: 'Decisions only', project_description: 'Decisions only'}),
    ).toBe('Decisions only');
    // A connector its members linked: the note, else its own description.
    expect(component.linkNote(linked('pg', {description: 'Bookings'}))).toBe('Bookings');
  });

  it("saves the first note on a kept knowledge base, though SRW's wording is shown", () => {
    const {component, updateProjectDatasource} = withUpdate();
    const kb = {...KB, description: "This project's knowledge base"};
    component.projectDatasources.set([kb]);
    // Left empty: nothing.
    component.editingLinkNote.set('kb');
    component.saveLinkNote('kb', '');
    expect(updateProjectDatasource).not.toHaveBeenCalled();
    // Written: saved.
    component.editingLinkNote.set('kb');
    component.saveLinkNote('kb', 'Decisions only');
    expect(updateProjectDatasource).toHaveBeenLastCalledWith('project-a', 'kb', {
      description: 'Decisions only',
    });
  });

  it('asks before unlinking, and unlinks only once the user confirms', () => {
    const {api, component} = createComponent({drivers: BUILTIN_DRIVERS});
    const unlink = vi.fn().mockReturnValue(of({status: 'unlinked'}));
    (api as unknown as {unlinkProjectDatasource: unknown}).unlinkProjectDatasource = unlink;
    const pg = linked('pg');

    component.askUnlink(pg);
    expect(component.pendingUnlink()).toBe(pg);
    expect(unlink).not.toHaveBeenCalled();

    component.confirmUnlink();
    expect(unlink).toHaveBeenCalledWith('project-a', 'pg');
    expect(component.pendingUnlink()).toBeNull();
  });

  it('never offers to unlink what SRW keeps, and a dismissed dialog unlinks nothing', () => {
    const {api, component} = createComponent({drivers: BUILTIN_DRIVERS});
    const unlink = vi.fn().mockReturnValue(of({status: 'unlinked'}));
    (api as unknown as {unlinkProjectDatasource: unknown}).unlinkProjectDatasource = unlink;

    component.askUnlink(FOLDER);
    expect(component.pendingUnlink()).toBeNull();
    component.askUnlink(linked('pg'));
    component.pendingUnlink.set(null);
    component.confirmUnlink();
    expect(unlink).not.toHaveBeenCalled();
    for (const bundle of [en, de]) {
      expect(bundle.projectDetail.datasources.unlinkDialog.title).toBeTruthy();
      expect(bundle.projectDetail.datasources.unlinkDialog.message).toBeTruthy();
    }
  });

  it('saves nothing once Escape has closed the editor', () => {
    const {component, updateProjectDatasource} = withUpdate();
    component.projectDatasources.set([linked('pg')]);

    component.editingLinkNote.set('pg');
    component.editingLinkNote.set(null);
    // The blur that follows the field being removed.
    component.saveLinkNote('pg', 'typed, then abandoned');

    expect(updateProjectDatasource).not.toHaveBeenCalled();
  });

  it('links the connector picked from the list', () => {
    const {api, component} = createComponent();
    const pg = datasource('pg');
    component.allDatasources.set([pg, datasource('other')]);

    component.linkCandidate('pg');

    expect(api.linkProjectDatasource).toHaveBeenCalledWith('project-a', 'pg', {});
    expect(component.dsLinkId()).toBe('');
  });

  it('opens and closes the list of connectors to link', () => {
    const {component} = createComponent();
    expect(component.linkPickerOpen()).toBe(false);
    component.toggleLinkPicker();
    expect(component.linkPickerOpen()).toBe(true);
    component.toggleLinkPicker();
    expect(component.linkPickerOpen()).toBe(false);
  });

  it('sends whoever needs a new connector to the catalog, with this project as its scope', () => {
    const {component} = createComponent();
    const router = (component as unknown as {router: {navigate: ReturnType<typeof vi.fn>}}).router;

    component.openNewConnector();

    expect(router.navigate).toHaveBeenCalledWith(['/datasources'], {
      queryParams: {project: 'project-a'},
    });
  });

  it('has both group headings, and the label the app guide names, in English and German', () => {
    for (const bundle of [en, de]) {
      const strings = bundle.projectDetail.datasources;
      expect(strings.groups.included.title).toBeTruthy();
      expect(strings.groups.included.hint).toBeTruthy();
      expect(strings.groups.linked.title).toBeTruthy();
      expect(strings.groups.linked.hint).toBeTruthy();
      expect(strings.picker.open).toBeTruthy();
      expect(strings.emptyHint).toBeTruthy();
    }
    // config/skills/app-guide names these two; tests/test_app_guide_content.py
    // holds the guide to them.
    expect(en.projectDetail.datasources.cloudFolders.colAccess).toBe('Default access');
    // One name for what SRW keeps, here and on Customize → Connectors.
    expect(en.projectDetail.datasources.groups.included.title).toBe('Kept by SRW');
    expect(en.projectDetail.datasources.groups.included.title).toBe(en.datasources.kept.title);
    expect(de.projectDetail.datasources.groups.included.title).toBe(de.datasources.kept.title);
    expect(en.datasources.platform.managedByProject).toContain('Kept by SRW');
    expect(en.projectDetail.datasources.accessEnforcedBy).toBe('How SRW limits it:');
  });
});

it('filters project jobs at the server so wake checks cannot fill the first page', () => {
  const {component, api} = createComponent();
  component.loadJobs();
  expect(api.getProjectJobs).toHaveBeenLastCalledWith('project-a', undefined, 100, ['user', 'session']);
  component.toggleJobOrigin('wake_check');
  expect(api.getProjectJobs).toHaveBeenLastCalledWith('project-a', undefined, 100, ['user', 'session', 'wake_check']);
});
