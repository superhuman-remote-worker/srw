import {Injector, NO_ERRORS_SCHEMA, runInInjectionContext, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {of, Subject, throwError} from 'rxjs';
import {afterEach, describe, expect, it, vi} from 'vitest';

import {Datasource, DatasourceIndexStatus} from '../../core/models/api.model';
import {ApiService} from '../../core/services/api.service';
import {CapabilitiesService} from '../../core/services/capabilities.service';
import {UserService} from '../../core/services/user.service';
import {AdminUsersService} from '../../core/services/admin-users.service';
import {McpServerQuestionsSetting} from '../../core/models/api.model';
import {ViewportService} from '../../core/services/viewport.service';
import {ActivatedRoute} from '@angular/router';
import {DatasourceListComponent} from './datasource-list.component';
import {ConnectorDriversService} from '../../core/services/connector-drivers.service';
import {
  ConnectorDriver,
  ConnectorDriverMatrix,
  driverForType,
} from '../../core/models/connector-driver.model';
// The API's own capability matrix for the built-in drivers.
import driversFixture from '../../core/models/fixtures/connector-drivers.json';
// The rows the managed MCP servers add where the chart installs them.
import managedFixture from '../../core/models/fixtures/connector-drivers-managed.json';

// The real catalogue, so these specs also prove the keys they name exist.
import en from '../../../assets/i18n/en.json';
import de from '../../../assets/i18n/de-DE.json';

function emailDatasource(overrides: Partial<Datasource> = {}): Datasource {
  return {
    id: 'email-1',
    name: 'Personal Mailbox',
    description: 'AI folder triage',
    type: 'email',
    connection_url: null,
    cli_hint: null,
    default_branch: null,
    config: {
      access: 'read_write',
      folders: ['AI', 'AI/Processed'],
      drafts_folder: 'Entwürfe',
      from_address: 'user@example.com',
      recipient_allowlist: ['@example.org'],
      unattended_send: false,
    },
    job_id: null,
    created_by: 'user-1',
    created_at: '',
    updated_at: '',
    ...overrides,
  };
}

function kbDatasource(overrides: Partial<Datasource> = {}): Datasource {
  return {
    id: 'kb-1',
    name: 'Engineering Handbook',
    description: 'Team knowledge',
    type: 'kb',
    connection_url: 'https://github.com/acme/handbook.git',
    cli_hint: null,
    default_branch: 'main',
    config: {root_path: 'vault'},
    job_id: null,
    created_by: 'user-1',
    created_at: '',
    updated_at: '',
    ...overrides,
  };
}

const BUILTIN_DRIVERS = (driversFixture as unknown as ConnectorDriverMatrix).drivers;
const MANAGED_DRIVERS = (managedFixture as unknown as ConnectorDriverMatrix).drivers;

/** `drivers: null` is the matrix not (yet) loaded: the pre-matrix rules. */
function createComponent(
  policyAvailable = true,
  contextProjectId: string | null = null,
  drivers: ConnectorDriver[] | null = null,
) {
  const ds = kbDatasource();
  const api = {
    getDatasources: vi.fn().mockReturnValue(of([])),
    getDatasourceCatalog: vi.fn().mockReturnValue(of({items: [], next_cursor: null})),
    getLinkableDatasourceProjects: vi.fn().mockReturnValue(
      of({items: [], next_cursor: null}),
    ),
    getProject: vi.fn().mockReturnValue(of(null)),
    getProjectMembers: vi.fn().mockReturnValue(of([])),
    getDatasourceIndexStatus: vi.fn().mockReturnValue(of(null)),
    createDatasource: vi.fn().mockReturnValue(of(ds)),
    updateDatasource: vi.fn().mockReturnValue(of({status: 'updated'})),
    discoverMcpTools: vi.fn(),
    testDatasource: vi.fn().mockReturnValue(of({status: 'ok', message: 'ok'})),
    reindexDatasource: vi.fn().mockReturnValue(
      of({status: 'ready', indexed_commit: 'abcdef123456', full: false}),
    ),
    deleteDatasource: vi.fn().mockReturnValue(of({status: 'deleted'})),
    generateSshKey: vi.fn().mockReturnValue(of(null)),
  };
  const currentUser = signal({id: 'user-1', is_admin: false});
  const adminSettings = {
    mcpServerQuestions: signal<McpServerQuestionsSetting | null>(null),
    loadMcpServerQuestions: vi.fn(),
  };
  const injector = Injector.create({
    providers: [
      {provide: ApiService, useValue: api},
      {provide: AdminUsersService, useValue: adminSettings},
      {
        provide: TranslocoService,
        useValue: {
          translate: (key: string, params?: Record<string, string>) =>
            params?.['sha'] ? `${key}:${params['sha']}` : key,
        },
      },
      {provide: ViewportService, useValue: {isMobile: signal(false)}},
      {provide: UserService, useValue: {currentUser}},
      {
        provide: ConnectorDriversService,
        useValue: {
          drivers: signal(drivers),
          load: vi.fn(),
          forType: (type: string) => driverForType(drivers, type),
        },
      },
      {
        provide: ActivatedRoute,
        useValue: {
          snapshot: {
            queryParamMap: {get: (key: string) => key === 'project' ? contextProjectId : null},
          },
        },
      },
      {
        provide: CapabilitiesService,
        useValue: {
          canPublishDatasources: () => true,
          datasourceScopeAutoAttachAvailable: () => policyAvailable,
          datasourceScopeAutoAttachAvailability$: of(policyAvailable),
        },
      },
    ],
  });
  const component = runInInjectionContext(
    injector,
    () => new DatasourceListComponent(),
  );
  return {api, component, currentUser, ds, adminSettings};
}

describe('DatasourceListComponent OKF Knowledge Base support', () => {
  it('authors a KB with repository auth, branch, and OKF root config', () => {
    const {api, component} = createComponent();
    component.openCreateForm();
    component.formData = {
      name: 'Engineering Handbook',
      type: 'kb',
      connection_url: 'https://github.com/acme/handbook.git',
      description: 'Team knowledge',
      cli_hint: '',
      default_branch: 'main',
      root_path: 'vault',
      mcpTransport: 'http',
      mcpToken: '',
      mcpHeaders: [],
      mcpCommand: '',
      mcpArgs: '',
      mcpEnv: [],
      is_global: false,
      read_only: true,
      scope_mode: 'all',
      auto_attach: false,
      policy_revision: null,
    };
    component.gitAuthMethod = 'token';
    component.formCredentials.password = 'secret-token';

    component.saveForm();

    expect(api.createDatasource).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'kb',
        default_branch: 'main',
        config: {root_path: 'vault'},
        credentials: {auth_method: 'token', token: 'secret-token'},
      }),
    );
  });

  it('loads root config for editing and leaves blank credentials untouched', () => {
    const {api, component, ds} = createComponent();
    component.openEditForm(ds);
    expect(component.formData.root_path).toBe('vault');
    component.gitAuthMethod = 'ssh';
    component.gitSshKey = '';

    component.saveForm();

    expect(api.updateDatasource).toHaveBeenCalledWith(
      ds.id,
      expect.objectContaining({
        config: {root_path: 'vault'},
        credentials: undefined,
      }),
    );
  });

  it('runs normal and confirmed full rebuilds', () => {
    const {api, component, ds} = createComponent();
    const confirmSpy = vi.spyOn(globalThis, 'confirm').mockReturnValue(true);

    component.reindexDatasource(ds, false);
    component.reindexDatasource(ds, true);

    expect(api.reindexDatasource).toHaveBeenNthCalledWith(1, ds.id, false);
    expect(api.reindexDatasource).toHaveBeenNthCalledWith(2, ds.id, true);
    expect(confirmSpy).toHaveBeenCalledOnce();
    confirmSpy.mockRestore();
  });

  it('loads and formats credential-redacted index status', () => {
    const {api, component, ds} = createComponent();
    const status: DatasourceIndexStatus = {
      datasource_id: ds.id,
      status: 'ready',
      source_head: 'abcdef1234567890',
      indexed_commit: 'abcdef1234567890',
      pipeline_version: null,
      repo_name: null,
      branch: 'main',
      last_attempt_at: '2026-07-11T12:00:00Z',
      last_success_at: '2026-07-11T12:00:00Z',
      last_error: null,
    };
    api.getDatasourceCatalog.mockReturnValue(of({items: [ds], next_cursor: null}));
    api.getDatasourceIndexStatus.mockReturnValue(of(status));

    component.refresh();

    expect(component.indexStatuses()[ds.id]).toEqual(status);
    expect(component.indexStatusLabel(status)).toBe(
      'datasources.table.indexReady:abcdef12',
    );
    expect(
      component.redactIndexError(
        'fetch https://token-value@example.test failed token=token-value',
      ),
    ).toBe('fetch https://***@example.test failed token=***');
  });

  it('shows the notes the last index run skipped', () => {
    const {component, ds} = createComponent();
    const status: DatasourceIndexStatus = {
      datasource_id: ds.id,
      status: 'ready',
      source_head: null,
      indexed_commit: null,
      pipeline_version: null,
      last_attempt_at: null,
      last_success_at: null,
      last_error: null,
      advisory:
        '  1 note(s) skipped — invalid front matter: knowledge/a.md. ' +
        'Fix the YAML front matter of these files.  ',
    };

    expect(component.indexAdvisory(status)).toBe(
      '1 note(s) skipped — invalid front matter: knowledge/a.md. ' +
        'Fix the YAML front matter of these files.',
    );
    // An older orchestrator sends no field; a clean run sends null or blank.
    expect(component.indexAdvisory({...status, advisory: undefined})).toBeNull();
    expect(component.indexAdvisory({...status, advisory: null})).toBeNull();
    expect(component.indexAdvisory({...status, advisory: '   '})).toBeNull();
  });

  it('limits management actions to the creator or an admin', () => {
    const {component, currentUser, ds} = createComponent();
    expect(component.canManage(ds)).toBe(true);
    currentUser.set({id: 'other-user', is_admin: false});
    expect(component.canManage(ds)).toBe(false);
    currentUser.set({id: 'admin', is_admin: true});
    expect(component.canManage(ds)).toBe(true);
  });
});

describe('Credentials connector', () => {
  it('creates an ENV connector without requiring a URL or description', () => {
    const {component, api} = createComponent(false);
    component.openCreateForm();
    component.formData.name = 'My API key';
    component.formData.type = 'credentials';
    component.envVars = [{key: 'API_KEY', value: 'synthetic-key'}];
    expect(component.canSave()).toBe(true);
    component.saveForm();
    expect(api.createDatasource).toHaveBeenCalledWith(expect.objectContaining({
      type: 'credentials',
      credentials: {env_vars: {API_KEY: 'synthetic-key'}},
    }));
  });

  it('shows what an update dropped from the stored variables', () => {
    const {component, api} = createComponent(false);
    const dropped = 'Dropped from the stored variables: NODE_OPTIONS is not a variable';
    api.updateDatasource.mockReturnValue(of({id: 'email-1', notices: [dropped]}));
    component.openEditForm(emailDatasource({type: 'credentials', env_var_names: ['API_KEY']}));
    component.envVars = [{key: 'API_KEY', value: 'rotated'}];
    component.saveForm();
    expect(component.successMessage()).toContain(dropped);
  });

  it('keeps stored credentials on an edit without replacement values', () => {
    const {component, api} = createComponent(false);
    component.openEditForm(emailDatasource({type: 'credentials', env_var_names: ['API_KEY']}));
    expect(component.envVars).toEqual([{key: 'API_KEY', value: ''}]);
    component.formData.name = 'Renamed credentials';
    component.saveForm();
    expect(api.updateDatasource).toHaveBeenCalledWith('email-1', expect.objectContaining({
      name: 'Renamed credentials', credentials: undefined,
    }));
  });
});

describe('DatasourceListComponent email support', () => {
  it('creates a Graph mailbox without submitting IMAP or private key material', () => {
    const {api, component} = createComponent();
    component.openCreateForm();
    component.onScopeModeChange('all');
    component.formData.name = 'Microsoft mailbox';
    component.onTypeSelect('email');
    component.onEmailProviderSelect('microsoft_graph');
    Object.assign(component.emailForm, {tenant_id: 'tenant', client_id: 'app', mailbox: 'sales@example.test'});
    expect(component.canSave()).toBe(true);
    expect(component.canTestFromForm()).toBe(false);
    component.saveForm();
    expect(api.createDatasource).toHaveBeenCalledWith(expect.objectContaining({credentials: {
      backend: 'microsoft_graph', tenant_id: 'tenant', client_id: 'app', mailbox: 'sales@example.test', generate_certificate: true,
    }}));
  });

  it('keeps Graph credentials on a policy-only edit and warns about imminent expiry', () => {
    const {api, component} = createComponent();
    component.openEditForm(emailDatasource({config: {
      backend: 'microsoft_graph', tenant_id: 'tenant', client_id: 'app', mailbox: 'sales@example.test',
      expires_on: new Date(Date.now() + 86400000).toISOString().slice(0, 10),
    }}));
    expect(component.emailForm.auth).toBe('keep');
    expect(component.mailExpiresSoon()).toBe(true);
    component.emailForm.signature = 'Sales';
    component.saveForm();
    expect(api.updateDatasource.mock.calls[0][1].credentials).toBeUndefined();
  });

  it('requires an explicit confirmation for every-recipient delivery', () => {
    const {component} = createComponent();
    component.openEditForm(emailDatasource());
    component.emailForm.recipient_allowlist = '*';
    expect(component.canSave()).toBe(false);
    component.emailForm.allow_all_recipients = true;
    expect(component.canSave()).toBe(true);
  });

  it('creates a draft-tier mailbox with imap credentials and email config, no smtp', () => {
    const {api, component} = createComponent();
    component.openCreateForm();
    component.onScopeModeChange('all');
    component.formData.name = 'Personal Mailbox';
    component.onTypeSelect('email');
    component.formCredentials = {username: 'user@example.com', password: 'app-pass'};
    component.emailForm.imap_host = 'imap.example.com';
    component.emailForm.folders = 'AI, AI/Processed';
    component.emailForm.from_address = 'user@example.com';

    expect(component.canSave()).toBe(true);
    component.saveForm();

    expect(api.createDatasource).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'email',
        connection_url: undefined,
        is_global: false,
        credentials: {
          backend: 'imap_smtp',
          username: 'user@example.com',
          password: 'app-pass',
          imap: {host: 'imap.example.com', port: 993, security: 'ssl'},
        },
        config: {
          access: 'draft',
          folders: ['AI', 'AI/Processed'],
          drafts_folder: 'Drafts',
          from_address: 'user@example.com',
          recipient_allowlist: [],
          unattended_send: false,
        },
      }),
    );
  });

  it('includes the smtp block only at the send tier', () => {
    const {api, component} = createComponent();
    component.openCreateForm();
    component.formData.name = 'Sender Mailbox';
    component.onTypeSelect('email');
    component.formCredentials = {username: 'user@example.com', password: 'app-pass'};
    component.onEmailProviderSelect('yahoo');
    component.onEmailAccessChange('send');
    component.emailForm.folders = 'AI';
    component.emailForm.unattended_send = true;

    component.saveForm();

    const payload = api.createDatasource.mock.calls[0][0];
    expect(payload.credentials.imap).toEqual({
      host: 'imap.mail.yahoo.com', port: 993, security: 'ssl',
    });
    expect(payload.credentials.smtp).toEqual({
      host: 'smtp.mail.yahoo.com', port: 465, security: 'ssl',
    });
    expect(payload.config).toEqual(
      expect.objectContaining({access: 'send', folders: ['AI'], unattended_send: true}),
    );
  });

  it('requires username, app password, and imap host to create', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.onScopeModeChange('all');
    component.formData.name = 'Mailbox';
    component.onTypeSelect('email');
    expect(component.canSave()).toBe(false);
    component.formCredentials = {username: 'u@e.com', password: 'pw'};
    expect(component.canSave()).toBe(false);
    component.emailForm.imap_host = 'imap.e.com';
    expect(component.canSave()).toBe(true);
    // Send tier additionally needs an SMTP host.
    component.onEmailAccessChange('send');
    expect(component.canSave()).toBe(false);
    component.emailForm.smtp_host = 'smtp.e.com';
    expect(component.canSave()).toBe(true);
  });

  it('round-trips email config on edit and keeps blank credentials untouched', () => {
    const {api, component} = createComponent();
    const ds = emailDatasource();
    component.openEditForm(ds);

    expect(component.emailForm.access).toBe('read_write');
    expect(component.emailForm.folders).toBe('AI, AI/Processed');
    expect(component.emailForm.drafts_folder).toBe('Entwürfe');
    expect(component.emailForm.from_address).toBe('user@example.com');
    expect(component.emailForm.recipient_allowlist).toBe('@example.org');
    expect(component.emailForm.unattended_send).toBe(false);
    expect(component.canSave()).toBe(true);

    component.saveForm();

    expect(api.updateDatasource).toHaveBeenCalledWith(
      ds.id,
      expect.objectContaining({
        credentials: undefined,
        config: {
          access: 'read_write',
          folders: ['AI', 'AI/Processed'],
          drafts_folder: 'Entwürfe',
          from_address: 'user@example.com',
          recipient_allowlist: ['@example.org'],
          unattended_send: false,
        },
      }),
    );
  });

  it('prefills host/port/security from a provider preset', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.onTypeSelect('email');
    component.onEmailProviderSelect('gmail');
    expect(component.emailForm.imap_host).toBe('imap.gmail.com');
    expect(component.emailForm.imap_port).toBe('993');
    expect(component.emailForm.imap_security).toBe('ssl');
    expect(component.emailForm.smtp_host).toBe('smtp.gmail.com');
    expect(component.emailForm.smtp_port).toBe('587');
    expect(component.emailForm.smtp_security).toBe('starttls');
  });
});

describe('DatasourceListComponent MCP support', () => {
  it('offers the MCP type option', () => {
    const {component} = createComponent();

    expect(component.typeFilters).toContainEqual({
      labelKey: 'datasources.filter.mcp',
      value: 'mcp',
    });
  });

  it('builds http credentials with bearer auth on save', () => {
    const {api, component} = createComponent();
    component.openCreateForm();
    component.formData.name = 'Remote tools';
    component.onTypeSelect('mcp');
    component.formData.connection_url = 'https://mcp.example.com/mcp';
    component.formData.mcpTransport = 'http';
    component.formData.mcpToken = 'secret-token';

    component.saveForm();

    expect(api.createDatasource).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'mcp',
        connection_url: 'https://mcp.example.com/mcp',
        credentials: {
          transport: 'http',
          auth: {type: 'bearer', token: 'secret-token'},
        },
      }),
    );
  });

  it('offers no stdio transport: a stdio server no longer runs in the agent', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.onTypeSelect('mcp');
    component.onMcpTransportSelect('stdio');
    expect(component.formData.mcpTransport).toBe('http');
    component.onMcpTransportSelect('sse');
    expect(component.formData.mcpTransport).toBe('sse');
  });

  const storedStdio = (): Datasource => ({
    ...kbDatasource(),
    id: 'mcp-stdio',
    name: 'Local tools',
    type: 'mcp',
    connection_url: null,
    config: {},
    is_global: true,
    read_only: true,
  });

  it('moves a stored stdio server to plain http with its transport', () => {
    // REST hides the stored transport, so the form shows http: re-choosing
    // it is no change of the form's own, and the URL alone must carry it.
    const {api, component} = createComponent(false, null, BUILTIN_DRIVERS);
    component.openEditForm(storedStdio());
    component.onConnectionUrlChange('https://mcp.example.com/mcp');
    component.formData.connection_url = 'https://mcp.example.com/mcp';
    component.saveForm();
    const update = api.updateDatasource.mock.calls[0][1];
    expect(update.connection_url).toBe('https://mcp.example.com/mcp');
    expect(update.credentials).toEqual({transport: 'http'});
  });

  it('unpublishes a stored stdio server without touching its server', () => {
    const {api, component} = createComponent(false, null, BUILTIN_DRIVERS);
    component.openEditForm(storedStdio());
    component.formData.is_global = false;
    component.saveForm();
    const update = api.updateDatasource.mock.calls[0][1];
    expect(update.is_global).toBe(false);
    expect(update.credentials).toBeUndefined();
    expect(update.connection_url).toBeUndefined();
  });

  it('keeps a remote server\'s stored credentials when only its path changes', () => {
    const {api, component} = createComponent(false, null, BUILTIN_DRIVERS);
    component.openEditForm({...storedStdio(), connection_url: 'https://mcp.example.com/old'});
    component.onConnectionUrlChange('https://mcp.example.com/new');
    expect(component.needsSecretAgain()).toBe(false);
    component.saveForm();
    const update = api.updateDatasource.mock.calls[0][1];
    expect(update.connection_url).toBe('https://mcp.example.com/new');
    expect(update.credentials).toBeUndefined();
  });

  it('asks for the credential again when the address moves to another host', () => {
    const {api, component} = createComponent(false, null, BUILTIN_DRIVERS);
    component.openEditForm({...storedStdio(), connection_url: 'https://old.example.com/mcp'});
    expect(component.needsSecretAgain()).toBe(false);
    component.onConnectionUrlChange('https://new.example.com/mcp');
    expect(component.needsSecretAgain()).toBe(true);

    const code = 'connector_secret_required';
    const refusal = {code, message: 'server text', field: '/credentials/auth/token'};
    api.testDatasource.mockReturnValue(of({status: 'error', message: 'server text', details: {code}}));
    component.testFromForm();
    expect(component.formTestResult()?.message).toBe('datasources.form.secretAgain');
    api.updateDatasource.mockReturnValue(throwError(() => ({error: {detail: refusal}})));
    component.saveForm();
    expect(component.errorMessage()).toBe('datasources.form.secretAgain');

    component.formData.mcpToken = 'again';
    expect(component.needsSecretAgain()).toBe(false);
  });

  it('asks for nothing when the login is in the URL or an SSH key signs', () => {
    const {component} = createComponent(false, null, BUILTIN_DRIVERS);
    component.openEditForm({...storedStdio(), type: 'postgresql', connection_url: 'postgresql://a.test/x'});
    component.onConnectionUrlChange('postgresql://u:p@b.test/x');
    expect(component.needsSecretAgain()).toBe(false);
    component.openEditForm({...storedStdio(), type: 'kb', connection_url: 'https://github.com/a/b.git'});
    component.onConnectionUrlChange('https://gitlab.com/a/b.git');
    expect(component.needsSecretAgain()).toBe(true);
    component.gitAuthMethod = 'ssh';
    expect(component.needsSecretAgain()).toBe(false);
  });
});

describe('DatasourceListComponent name the agent sees (tool_name)', () => {
  const storedGraph = (over: Partial<Datasource> = {}): Datasource => ({
    ...kbDatasource(),
    id: 'mcp-graph',
    name: 'graph-c03',
    tool_name: 'graph',
    type: 'mcp',
    connection_url: 'https://graph.example.com/mcp',
    config: {},
    ...over,
  });

  it('sends the name the agent sees on create, and nothing when it is empty', () => {
    const {api, component} = createComponent();
    component.openCreateForm();
    component.formData.name = 'graph-c03';
    component.onTypeSelect('mcp');
    component.formData.connection_url = 'https://graph.example.com/mcp';
    component.formData.tool_name = ' graph ';
    component.saveForm();
    expect(api.createDatasource.mock.calls[0][0].tool_name).toBe('graph');

    component.openCreateForm();
    component.formData.name = 'Docs';
    component.onTypeSelect('mcp');
    component.formData.connection_url = 'https://docs.example.com/mcp';
    component.saveForm();
    expect(api.createDatasource.mock.calls[1][0].tool_name).toBeUndefined();
  });

  it('holds back a name the agent could not see as typed', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.formData.name = 'graph-c03';
    for (const bad of ['Graph', 'graph db', '-graph', 'graph--db', 'a'.repeat(17)]) {
      component.formData.tool_name = bad;
      expect(component.toolNameInvalid()).toBe(true);
      expect(component.canSave()).toBe(false);
    }
    for (const good of ['', 'graph', 'run-query-env', 'a'.repeat(16)]) {
      component.formData.tool_name = good;
      expect(component.toolNameInvalid()).toBe(false);
    }
  });

  it('loads it for editing and sends it only when it changed; empty clears it', () => {
    const {api, component} = createComponent(false, null, BUILTIN_DRIVERS);
    component.openEditForm(storedGraph());
    expect(component.formData.tool_name).toBe('graph');
    component.formData.description = 'Edited';
    component.saveForm();
    expect('tool_name' in api.updateDatasource.mock.calls[0][1]).toBe(false);

    component.openEditForm(storedGraph());
    component.formData.tool_name = '';
    component.saveForm();
    expect(api.updateDatasource.mock.calls[1][1].tool_name).toBeNull();

    component.openEditForm(storedGraph({tool_name: null}));
    component.formData.tool_name = 'kg';
    component.saveForm();
    expect(api.updateDatasource.mock.calls[2][1].tool_name).toBe('kg');
  });
});

describe('DatasourceListComponent MCP Test before Save', () => {
  // Test in an open form tested the saved connector: a token typed and not
  // yet saved was never sent, and the server logged a request without one.
  const saved = (over: Partial<Datasource> = {}): Datasource => ({
    ...kbDatasource(),
    id: 'mcp-1',
    name: 'Own server',
    type: 'mcp',
    connection_url: 'https://mcp.example.com/mcp',
    config: {},
    ...over,
  });

  it('tests the token typed into the open form', () => {
    const {api, component} = createComponent(false, null, BUILTIN_DRIVERS);
    component.openEditForm(saved());
    component.formData.mcpToken = 'typed-token';
    component.testFromForm();
    expect(api.testDatasource).toHaveBeenCalledWith('mcp-1', {
      connection_url: 'https://mcp.example.com/mcp',
      credentials: {transport: 'http', auth: {type: 'bearer', token: 'typed-token'}},
    });
    expect(api.updateDatasource).not.toHaveBeenCalled();
  });

  it('tests typed headers, and a typed URL with the saved token', () => {
    const {api, component} = createComponent(false, null, BUILTIN_DRIVERS);
    component.openEditForm(saved());
    component.formData.mcpHeaders = [{key: 'X-Api-Key', value: 'typed-key'}];
    component.testFromForm();
    expect(api.testDatasource).toHaveBeenLastCalledWith('mcp-1', {
      connection_url: 'https://mcp.example.com/mcp',
      credentials: {transport: 'http', auth: {type: 'headers', headers: {'X-Api-Key': 'typed-key'}}},
    });

    const other = createComponent(false, null, BUILTIN_DRIVERS);
    other.component.openEditForm(saved());
    other.component.onConnectionUrlChange('https://new.example.com/mcp');
    other.component.formData.connection_url = 'https://new.example.com/mcp';
    other.component.testFromForm();
    // No credentials: the token field is blank, so the saved token is tested.
    expect(other.api.testDatasource).toHaveBeenCalledWith('mcp-1', {
      connection_url: 'https://new.example.com/mcp',
    });
  });

  it('leaves a redacted URL and a blank token to the saved connector', () => {
    const {api, component} = createComponent(false, null, BUILTIN_DRIVERS);
    component.openEditForm(
      saved({connection_url: null, connection_url_redacted: 'https://mcp.example.com/mcp?token=***'}),
    );
    component.testFromForm();
    expect(api.testDatasource).toHaveBeenCalledWith('mcp-1', undefined);
  });

  it('says the test failed when no result comes back', () => {
    const {api, component} = createComponent(false, null, BUILTIN_DRIVERS);
    api.testDatasource.mockReturnValue(of(null));
    component.openEditForm(saved());
    component.testFromForm();
    expect(component.formTestResult()).toEqual({
      status: 'error',
      message: 'datasources.messages.testFailed',
    });
  });
});

describe('DatasourceListComponent MCP server questions', () => {
  const INSTALLED = [...BUILTIN_DRIVERS, ...MANAGED_DRIVERS];

  const remote = (config: Datasource['config'] = {}): Datasource => ({
    ...kbDatasource(),
    id: 'mcp-1',
    name: 'Civitai',
    type: 'mcp',
    connection_url: 'https://mcp.civitai.com/mcp',
    config,
  });

  const managed = (config: Datasource['config']): Datasource => ({
    ...kbDatasource(),
    id: 'gitea-1',
    name: 'Forge',
    type: 'gitea_mcp' as Datasource['type'],
    connection_url: null,
    config,
  });

  function createRemote(choice?: 'inherit' | 'decline' | 'accept') {
    const created = createComponent(false, null, INSTALLED);
    const {component} = created;
    component.openCreateForm();
    component.formData.name = 'Civitai';
    component.onTypeSelect('mcp');
    component.formData.connection_url = 'https://mcp.civitai.com/mcp';
    if (choice) component.formData.serverQuestions = choice;
    return created;
  }

  const catalog = {
    complete: true, managed: false,
    tools: ['search', 'read.item'].map(name => ({name, description: '', effect: 'read', blocked: false})),
  };

  it('tests a draft without creating it and selects across a search filter', () => {
    const {api, component} = createRemote('accept');
    api.discoverMcpTools.mockReturnValue(of(catalog));
    component.testFromForm();
    expect(api.createDatasource).not.toHaveBeenCalled();
    expect(api.discoverMcpTools).toHaveBeenCalledWith(expect.objectContaining({
      type: 'mcp', connection_url: component.formData.connection_url,
    }));
    const picker = component.picker;
    picker.mode.set('selected');
    picker.search.set('read');
    expect(picker.rows().length).toBe(1);
    picker.selectCurrent();
    component.doSave();
    expect(api.createDatasource.mock.calls[0][0]).toMatchObject({
      tool_selection: {mode: 'selected', names: ['read.item', 'search']},
      config: {server_questions: 'accept'},
    });
  });

  it('retains missing tools until explicitly cleared and fences edits with their revision', () => {
    const {api, component} = createComponent(false, null, INSTALLED);
    component.openEditForm({...remote(), tool_selection: {mode: 'selected', names: ['gone'], revision: 7}});
    api.discoverMcpTools.mockReturnValueOnce(of(catalog)).mockReturnValueOnce(of({complete: false}));
    const picker = component.picker;
    expect(picker.change()).toBeUndefined();
    component.loadMcpTools();
    expect(picker.unavailable()).toEqual(['gone']);
    component.loadMcpTools();
    expect(picker.stale()).toBe(true);
    picker.selectCurrent();
    expect([...picker.names()]).toEqual(['gone']);
    picker.toggle('gone');
    expect(picker.change()).toEqual({mode: 'selected', names: [], revision: 7});
    picker.mode.set('all');
    component.doSave();
    expect(api.updateDatasource.mock.calls[0][1].tool_selection).toEqual({mode: 'all', names: [], revision: 7});
  });

  it('reopens the committed selection while the catalog refresh is pending', () => {
    const {api, component} = createComponent(false, null, INSTALLED);
    const row: Datasource = {...remote(), tool_selection: {mode: 'selected', names: ['search'], revision: 1}};
    component.datasources.set([row]);
    component.openEditForm(row);
    component.picker.toggle('search');
    api.getDatasources.mockReturnValue(new Subject<Datasource[]>());
    api.updateDatasource.mockReturnValue(of({
      ...row, tool_selection: {mode: 'selected', names: [], revision: 2},
    }));
    component.doSave();
    component.openEditForm(component.datasources()[0]);
    expect(component.picker.names().size).toBe(0);
    component.picker.mode.set('all');
    expect(component.picker.change()).toEqual({mode: 'all', names: [], revision: 2});
  });

  it('ignores a late response from an obsolete draft', () => {
    const {api, component} = createRemote();
    const pending = new Subject<typeof catalog>();
    api.discoverMcpTools.mockReturnValue(pending);
    component.loadMcpTools();
    component.invalidateCatalog();
    pending.next(catalog);
    expect(component.picker.catalog()).toBeNull();
    expect(component.isTesting()).toBe(false);
  });

  it('offers the choice on remote and managed MCP connectors, and no other', () => {
    const {component} = createComponent(false, null, INSTALLED);
    component.openCreateForm();
    component.onTypeSelect('mcp');
    expect(component.isMcpForm()).toBe(true);
    component.onTypeSelect('gitea_mcp' as Datasource['type']);
    expect(component.isMcpForm()).toBe(true);
    component.onTypeSelect('postgresql');
    expect(component.isMcpForm()).toBe(false);
    component.onTypeSelect('repository');
    expect(component.isMcpForm()).toBe(false);
  });

  it('sends no config for a remote server that follows the default', () => {
    const {api, component} = createRemote();
    expect(component.formData.serverQuestions).toBe('inherit');
    component.saveForm();
    expect(api.createDatasource.mock.calls[0][0].config).toBeUndefined();
  });

  it.each(['decline', 'accept'] as const)('sends config.server_questions = %s when chosen', (choice) => {
    const {api, component} = createRemote(choice);
    component.saveForm();
    expect(api.createDatasource.mock.calls[0][0].config).toEqual({server_questions: choice});
  });

  it("prefills the stored choice on edit and keeps it", () => {
    const {api, component} = createComponent(false, null, INSTALLED);
    component.openEditForm(remote({server_questions: 'accept'}));
    expect(component.formData.serverQuestions).toBe('accept');
    component.saveForm();
    expect(api.updateDatasource.mock.calls[0][1].config).toEqual({server_questions: 'accept'});
  });

  it('clears a stored choice when the edit goes back to the default', () => {
    const {api, component} = createComponent(false, null, INSTALLED);
    component.openEditForm(remote({server_questions: 'decline'}));
    component.formData.serverQuestions = 'inherit';
    component.saveForm();
    expect(api.updateDatasource.mock.calls[0][1].config).toEqual({});
  });

  it('leaves an edited remote server without a choice untouched', () => {
    const {api, component} = createComponent(false, null, INSTALLED);
    component.openEditForm(remote({}));
    expect(component.formData.serverQuestions).toBe('inherit');
    component.formData.description = 'Image generation';
    component.saveForm();
    expect(api.updateDatasource.mock.calls[0][1].config).toBeUndefined();
  });

  it("merges the choice into a managed server's own config, and leaves it out for the default", () => {
    const {api, component} = createComponent(false, null, INSTALLED);
    component.openCreateForm();
    component.formData.name = 'Forge';
    component.onTypeSelect('gitea_mcp' as Datasource['type']);
    component.formData.serverQuestions = 'accept';
    component.genericFormValue.set({
      config: {url: 'https://gitea.example.com', access: 'ReadOnly'},
      credentials: {token: 'gitea-token'},
      problems: [],
    });
    component.doSave();
    expect(api.createDatasource.mock.calls[0][0].config).toEqual({
      url: 'https://gitea.example.com',
      access: 'ReadOnly',
      server_questions: 'accept',
    });

    const edit = createComponent(false, null, INSTALLED);
    edit.component.openEditForm(
      managed({url: 'https://gitea.example.com', access: 'ReadOnly', server_questions: 'accept'}),
    );
    expect(edit.component.formData.serverQuestions).toBe('accept');
    edit.component.formData.serverQuestions = 'inherit';
    edit.component.genericFormValue.set({
      config: {url: 'https://gitea.example.com', access: 'ReadOnly'},
      problems: [],
    });
    edit.component.saveForm();
    expect(edit.api.updateDatasource.mock.calls[0][1].config).toEqual({
      url: 'https://gitea.example.com',
      access: 'ReadOnly',
    });
  });

  it("names the installation default for an admin, and reads it only once", () => {
    const {component, currentUser, adminSettings} = createComponent(false, null, INSTALLED);
    currentUser.set({id: 'user-1', is_admin: true});
    component.openEditForm(remote());
    component.onTypeSelect('mcp');
    expect(adminSettings.loadMcpServerQuestions).toHaveBeenCalledTimes(1);
    expect(component.serverQuestionsInheritKey()).toBe('datasources.form.serverQuestionsInherit');
    adminSettings.mcpServerQuestions.set({default: 'accept', updated_at: null, updated_by: null});
    expect(component.serverQuestionsInheritKey()).toBe(
      'datasources.form.serverQuestionsInheritAccept',
    );
    adminSettings.mcpServerQuestions.set({default: 'decline', updated_at: null, updated_by: null});
    expect(component.serverQuestionsInheritKey()).toBe(
      'datasources.form.serverQuestionsInheritDecline',
    );
  });

  it('does not ask for the admin-only default for anyone else', () => {
    const {component, adminSettings} = createComponent(false, null, INSTALLED);
    component.openEditForm(remote());
    expect(adminSettings.loadMcpServerQuestions).not.toHaveBeenCalled();
    expect(component.serverQuestionsInheritKey()).toBe('datasources.form.serverQuestionsInherit');
  });

  it('labels the choice in both languages', () => {
    const keys = [
      'serverQuestionsLabel',
      'serverQuestionsInherit',
      'serverQuestionsInheritDecline',
      'serverQuestionsInheritAccept',
      'serverQuestionsDecline',
      'serverQuestionsAccept',
      'serverQuestionsHint',
    ];
    const enForm = en.datasources.form as Record<string, string>;
    const deForm = de.datasources.form as Record<string, string>;
    for (const key of keys) {
      expect(enForm[key], key).toBeTruthy();
      expect(deForm[key], key).toBeTruthy();
    }
  });
});

describe('DatasourceListComponent publish confirmation tiers', () => {
  it('needs no confirmation for a private save', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.formData.name = 'Mine';
    expect(component.publishConfirmTier()).toBeNull();
  });

  it('warns on a read-only publish (create)', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.formData.name = 'Org Wiki';
    component.formData.is_global = true;
    expect(component.publishConfirmTier()).toBe('warn');
  });

  it('requires the typed name on a read-write publish (create)', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.formData.name = 'Org Wiki';
    component.formData.is_global = true;
    component.formData.read_only = false;
    expect(component.publishConfirmTier()).toBe('name');
  });

  it('requires the typed name on a public RO→RW flip (edit)', () => {
    const {component, ds} = createComponent();
    component.openEditForm({...ds, is_global: true, read_only: true});
    component.formData.read_only = false;
    // kb locks to read-only; use a repository-shaped edit for the flip.
    component.formData.type = 'repository';
    expect(component.publishConfirmTier()).toBe('name');
  });

  it('needs no confirmation for unpublish or RW→RO', () => {
    const {component, ds} = createComponent();
    component.openEditForm({
      ...ds,
      type: 'repository',
      is_global: true,
      read_only: false,
    });
    component.formData.is_global = false;
    expect(component.publishConfirmTier()).toBeNull();

    component.openEditForm({
      ...ds,
      type: 'repository',
      is_global: true,
      read_only: false,
    });
    component.formData.read_only = true;
    expect(component.publishConfirmTier()).toBeNull();
  });

  it('stays silent when an already-public RW datasource is edited unchanged', () => {
    const {component, ds} = createComponent();
    component.openEditForm({
      ...ds,
      type: 'repository',
      is_global: true,
      read_only: false,
    });
    expect(component.publishConfirmTier()).toBeNull();
  });

  it('sends is_global and read_only in the create payload', () => {
    const {api, component} = createComponent();
    component.openCreateForm();
    component.formData.name = 'Org Wiki';
    component.formData.type = 'repository';
    component.formData.is_global = true;
    component.gitAuthMethod = 'token';
    component.formCredentials.password = 'tok';
    component.doSave();
    const payload = api.createDatasource.mock.calls[0][0];
    expect(payload.is_global).toBe(true);
    expect(payload.read_only).toBe(true);
  });

  it('forces read_only=true for kb in the payload', () => {
    const {api, component} = createComponent();
    component.openCreateForm();
    component.formData.name = 'Org KB';
    component.formData.type = 'kb';
    component.formData.is_global = true;
    component.formData.read_only = false; // UI forbids this; belt-and-braces
    component.doSave();
    expect(api.createDatasource.mock.calls[0][0].read_only).toBe(true);
  });

  it('openEditForm seeds visibility from the datasource', () => {
    const {component, ds} = createComponent();
    component.openEditForm({...ds, is_global: true, read_only: false});
    expect(component.formData.is_global).toBe(true);
    expect(component.formData.read_only).toBe(false);
  });

  it('clears is_global when switching the type to email', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.formData.is_global = true;
    component.onTypeSelect('email');
    expect(component.formData.is_global).toBe(false);
  });

  it('saveForm defers to the dialog when confirmation is needed', () => {
    const {api, component} = createComponent();
    component.openCreateForm();
    component.formData.name = 'Org Wiki';
    component.formData.type = 'repository';
    component.formData.is_global = true;
    component.gitAuthMethod = 'token';
    component.formCredentials.password = 'tok';

    component.saveForm();
    expect(api.createDatasource).not.toHaveBeenCalled();
    expect(component.showPublishConfirm()).toBe(true);
    expect(component.publishConfirmName()).toBeNull(); // warn tier

    component.onPublishConfirmed();
    expect(api.createDatasource).toHaveBeenCalledOnce();
  });
});

describe('DatasourceListComponent repository forge selection', () => {
  it('leaves forge blank and blocks save for a self-hosted host', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.formData.name = 'Widget';
    component.formData.type = 'repository';
    component.gitAuthMethod = 'token';
    component.formCredentials.password = 'tok';

    component.onConnectionUrlChange('https://git.example.com/acme/widget');

    expect(component.formData.forge).toBe('');
    expect(component.canSave()).toBe(false);
  });

  it('defaults forge to github for a github.com URL', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.formData.type = 'repository';

    component.onConnectionUrlChange('https://github.com/acme/widget');

    expect(component.formData.forge).toBe('github');
  });

  it('defaults forge to gitlab for a gitlab.com URL', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.formData.type = 'repository';

    component.onConnectionUrlChange('https://gitlab.com/acme/widget');

    expect(component.formData.forge).toBe('gitlab');
  });

  it('includes the chosen forge in the create payload config', () => {
    const {api, component} = createComponent();
    component.openCreateForm();
    component.formData.name = 'Widget';
    component.formData.type = 'repository';
    component.onConnectionUrlChange('https://github.com/acme/widget');
    component.gitAuthMethod = 'token';
    component.formCredentials.password = 'tok';

    component.doSave();

    const payload = api.createDatasource.mock.calls[0][0];
    expect(payload.config).toEqual({forge: 'github'});
  });

  it('lets an explicit forge selection override a self-hosted host', () => {
    const {api, component} = createComponent();
    component.openCreateForm();
    component.onScopeModeChange('all');
    component.formData.name = 'Widget';
    component.formData.type = 'repository';
    component.onConnectionUrlChange('https://git.example.com/acme/widget');
    component.onForgeSelect('gitea');
    component.gitAuthMethod = 'token';
    component.formCredentials.password = 'tok';

    expect(component.canSave()).toBe(true);
    component.doSave();

    const payload = api.createDatasource.mock.calls[0][0];
    expect(payload.config).toEqual({forge: 'gitea'});
  });

  it('keeps an explicit forge choice through further URL edits', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.onScopeModeChange('all');
    component.formData.name = 'Widget';
    component.formData.type = 'repository';
    component.onForgeSelect('gitea');

    // The bug: every keystroke on the URL re-inferred forge from the host
    // and clobbered the explicit pick back to '', re-disabling Save.
    component.onConnectionUrlChange('https://git.example.com/acme/w');
    component.onConnectionUrlChange('https://git.example.com/acme/wi');
    component.onConnectionUrlChange('https://git.example.com/acme/widget');

    expect(component.formData.forge).toBe('gitea');
    expect(component.canSave()).toBe(true);
  });

  it('round-trips the stored forge into the edit form', () => {
    const {component, ds} = createComponent();
    component.openEditForm({
      ...ds,
      type: 'repository',
      connection_url: 'https://git.example.com/acme/widget',
      config: {forge: 'gitea'},
    });

    expect(component.formData.forge).toBe('gitea');
  });

  it('includes the chosen forge in the update payload config', () => {
    const {api, component, ds} = createComponent();
    component.openEditForm({
      ...ds,
      type: 'repository',
      connection_url: 'https://git.example.com/acme/widget',
      config: {forge: 'gitea'},
    });
    component.onForgeSelect('github');
    component.gitAuthMethod = 'token';

    component.saveForm();

    expect(api.updateDatasource).toHaveBeenCalledWith(
      ds.id,
      expect.objectContaining({config: {forge: 'github'}}),
    );
  });

  // A GitHub App connector (C5) is set up through the API; editing it in the
  // form must keep the config keys the form does not render.
  const githubApp = {app_id: '4242', installation_id: '9090'};

  it('keeps a GitHub App config the form does not render on an edit', () => {
    const {api, component, ds} = createComponent();
    component.openEditForm({
      ...ds,
      type: 'repository',
      connection_url: 'https://github.com/acme/widget.git',
      config: {forge: 'github', github_app: githubApp},
    });
    component.formData.name = 'renamed';

    component.saveForm();

    expect(api.updateDatasource).toHaveBeenCalledWith(
      ds.id,
      expect.objectContaining({config: {forge: 'github', github_app: githubApp}}),
    );
  });

  it('says a GitHub App connector\'s read-only is enforced, until a token replaces it', () => {
    const {component, ds} = createComponent();
    component.openEditForm({
      ...ds,
      type: 'repository',
      connection_url: 'https://github.com/acme/widget.git',
      config: {forge: 'github', github_app: githubApp},
    });
    expect(component.isGithubAppForm()).toBe(true);
    expect(component.accessHintKey()).toBe('datasources.form.accessGithubAppHint');
    component.gitAuthMethod = 'token';
    component.formCredentials.password = 'ghp_replacement';
    expect(component.isGithubAppForm()).toBe(false);
    expect(component.accessHintKey()).toBe('datasources.form.accessReadOnlyHint');
  });

  it('drops the GitHub App config when a token replaces the App', () => {
    const {api, component, ds} = createComponent();
    component.openEditForm({
      ...ds,
      type: 'repository',
      connection_url: 'https://github.com/acme/widget.git',
      config: {forge: 'github', github_app: githubApp, later_option: 'kept'},
    });
    component.gitAuthMethod = 'token';
    component.formCredentials.password = 'ghp_replacement';

    component.saveForm();

    expect(api.updateDatasource).toHaveBeenCalledWith(
      ds.id,
      expect.objectContaining({config: {forge: 'github', later_option: 'kept'}}),
    );
  });
});

describe('DatasourceListComponent SSH connector host keys', () => {
  const hostKey = 'ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl';

  it('sends an ssh_key connector its host, user, port and pin', () => {
    const {api, component} = createComponent();
    component.openCreateForm();
    component.onScopeModeChange('all');
    component.formData.name = 'Bastion';
    component.formData.type = 'ssh_key';
    component.gitSshKey = '-----BEGIN OPENSSH PRIVATE KEY-----\nAAAA\n-----END OPENSSH PRIVATE KEY-----';
    component.sshHost = ' bastion.example.com ';
    component.sshUser = 'deploy';
    component.sshPort = '2200';
    component.sshKnownHosts = hostKey;

    component.doSave();

    expect(api.createDatasource.mock.calls[0][0].config).toEqual({
      host: 'bastion.example.com',
      user: 'deploy',
      port: 2200,
      known_hosts: hostKey,
    });
  });

  it('round-trips the endpoint on edit and clears it when the host is removed', () => {
    const {api, component, ds} = createComponent();
    component.openEditForm({
      ...ds,
      type: 'ssh_key',
      connection_url: null,
      config: {host: 'bastion.example.com', port: 2200, known_hosts: hostKey},
    });
    expect(component.sshHost).toBe('bastion.example.com');
    expect(component.sshPort).toBe('2200');
    expect(component.sshKnownHosts).toBe(hostKey);

    component.sshHost = '';
    component.saveForm();

    expect(api.updateDatasource).toHaveBeenCalledWith(
      ds.id,
      expect.objectContaining({config: {}}),
    );
  });

  it('edits the host, tests the edited host, and pins what Test reports', () => {
    const {api, component, ds} = createComponent();
    component.openEditForm({
      ...ds,
      type: 'ssh_key',
      connection_url: null,
      config: {host: 'bastion.example.com', known_hosts: `bastion.example.com ${hostKey}`},
    });
    expect(component.formTestAvailable()).toBe(true);

    // The old pin named the old host: editing the host drops it.
    component.onSshEndpointChange('host', 'new-bastion.example.com');
    component.onSshEndpointChange('port', '2200');
    expect(component.sshKnownHosts).toBe('');

    const reported = `[new-bastion.example.com]:2200 ${hostKey}`;
    api.testDatasource.mockReturnValue(
      of({status: 'ok', message: 'Reached', details: {host_key: reported}}),
    );
    component.testFromForm();

    // Test reached the endpoint being typed, not the saved one.
    expect(api.testDatasource).toHaveBeenCalledWith(ds.id, {
      config: {host: 'new-bastion.example.com', port: 2200},
    });
    expect(component.testedHostKeyToPin()).toBe(reported);
    component.pinTestedHostKey(component.testedHostKeyToPin()!);
    expect(component.testedHostKeyToPin()).toBeNull();

    component.saveForm();
    expect(api.updateDatasource).toHaveBeenCalledWith(
      ds.id,
      expect.objectContaining({
        config: {host: 'new-bastion.example.com', port: 2200, known_hosts: reported},
      }),
    );
  });

  it('offers Test for SSH-key repositories and sends the edited URL', () => {
    const {api, component, ds} = createComponent();
    component.openEditForm({
      ...ds,
      type: 'repository',
      connection_url: 'ssh://git@git.example.com:2222/acme/widget.git',
      cli_hint: 'git over ssh',
      config: {forge: 'gitea', known_hosts: `[git.example.com]:2222 ${hostKey}`},
    });
    expect(component.gitAuthMethod).toBe('ssh');
    expect(component.formTestAvailable()).toBe(true);

    component.onConnectionUrlChange('ssh://git@git2.example.com:2222/acme/widget.git');
    expect(component.sshKnownHosts).toBe('');
    component.onForgeSelect('gitea');
    component.testFromForm();
    expect(api.testDatasource).toHaveBeenCalledWith(ds.id, {
      connection_url: 'ssh://git@git2.example.com:2222/acme/widget.git',
      config: {forge: 'gitea'},
    });

    component.gitAuthMethod = 'token';
    expect(component.formTestAvailable()).toBe(false);
  });

  it('offers no Test for an ssh_key without a host', () => {
    const {component, ds} = createComponent();
    component.openEditForm({...ds, type: 'ssh_key', connection_url: null, config: {}});
    expect(component.formTestAvailable()).toBe(false);
  });

  it.each([
    ['ssh', {forge: 'github', known_hosts: hostKey}],
    ['token', {forge: 'github'}],
  ] as const)('sends the pin only with an SSH-key repository (%s)', (auth, config) => {
    const {api, component} = createComponent();
    component.openCreateForm();
    component.onScopeModeChange('all');
    component.formData.name = 'Widget';
    component.formData.type = 'repository';
    component.onConnectionUrlChange('https://github.com/acme/widget');
    component.sshKnownHosts = hostKey;
    component.gitAuthMethod = auth;
    component.gitSshKey = 'key';
    component.formCredentials.password = 'tok';

    component.doSave();

    expect(api.createDatasource.mock.calls[0][0].config).toEqual(config);
  });

  it('keeps a token repository\'s upstream CA across an edit, and only for a token', () => {
    const ca = '-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----';
    const {api, component, ds} = createComponent();
    component.openEditForm({
      ...ds,
      type: 'repository',
      connection_url: 'https://git.corp.example/acme/widget.git',
      config: {forge: 'gitlab', upstream_ca: ca},
    });
    expect(component.repoUpstreamCa).toBe(ca);
    component.doSave();
    expect(api.updateDatasource.mock.calls[0][1].config).toEqual({forge: 'gitlab', upstream_ca: ca});

    component.openCreateForm();
    expect(component.repoUpstreamCa).toBe('');
    component.onScopeModeChange('all');
    component.formData.name = 'Widget';
    component.formData.type = 'repository';
    component.onConnectionUrlChange('https://github.com/acme/widget');
    component.repoUpstreamCa = ca;
    component.gitAuthMethod = 'ssh';
    component.gitSshKey = 'key';
    component.doSave();
    expect(api.createDatasource.mock.calls[0][0].config).toEqual({forge: 'github'});
  });

  it('names every new string in the catalogue', () => {
    const form = (en as {datasources: {form: Record<string, string>}}).datasources.form;
    for (const key of [
      'upstreamCaLabel',
      'upstreamCaHint',
      'sshHostLabel',
      'sshUserLabel',
      'sshPortLabel',
      'sshHostHint',
      'sshKnownHostsLabel',
      'sshKnownHostsHint',
      'sshPinHostKey',
      'sshAgentNoticeTitle',
      'sshAgentNotice',
    ]) {
      expect(form[key], key).toBeTruthy();
    }
  });
});

describe('DatasourceListComponent availability policy', () => {
  it('passes the selected project through the server-side catalog filter', () => {
    const {api, component} = createComponent();

    component.onCatalogProjectFilter('project-a');

    expect(api.getDatasourceCatalog).toHaveBeenCalledWith(
      expect.objectContaining({project_id: 'project-a'}),
    );
  });

  it('searches and paginates authorized catalog project choices', () => {
    const {api, component} = createComponent();
    const first = {
      id: 'project-a', name: 'Application', user_role: 'owner',
      addable: true, retained_only: false, linked: false,
    } as const;
    const second = {...first, id: 'project-b', name: 'Backend'};
    api.getLinkableDatasourceProjects
      .mockReturnValueOnce(of({items: [first], next_cursor: 'next'}))
      .mockReturnValueOnce(of({items: [second], next_cursor: null}));
    component.catalogProjectSearch.set('app');

    component.loadCatalogProjects(true);
    component.loadMoreCatalogProjects();

    expect(api.getLinkableDatasourceProjects).toHaveBeenNthCalledWith(1, {
      q: 'app', cursor: undefined, limit: 50,
    });
    expect(api.getLinkableDatasourceProjects).toHaveBeenNthCalledWith(2, {
      q: 'app', cursor: 'next', limit: 50,
    });
    expect(component.catalogProjects().map(project => project.id))
      .toEqual(['project-a', 'project-b']);
  });

  it('preselects an authorized route project outside the first target page', () => {
    const {api, component} = createComponent(true, 'project-99');
    api.getLinkableDatasourceProjects.mockReturnValue(of({items: [], next_cursor: 'next'}));
    api.getProject.mockReturnValue(of({
      id: 'project-99', name: 'Distant Project', status: 'active', is_default: false,
      created_at: '', updated_at: '',
    }));
    api.getProjectMembers.mockReturnValue(of([{
      project_id: 'project-99', user_id: 'user-1', role: 'owner', joined_at: '',
    }]));

    component.openCreateForm();

    expect(component.formData.scope_mode).toBe('projects');
    expect(component.formProjectIds()).toEqual(new Set(['project-99']));
    expect(component.scopeTargets().map(project => project.id)).toContain('project-99');
  });

  it('uses legacy connector listing while the policy capability is unavailable', () => {
    const {api, component, ds} = createComponent(false);
    api.getDatasources.mockReturnValue(of([ds]));

    component.refresh();

    // Unfiltered: the page filters by type itself, and counts what it holds.
    expect(api.getDatasources).toHaveBeenCalledWith();
    expect(api.getDatasourceCatalog).not.toHaveBeenCalled();
    expect(component.datasources()).toEqual([ds]);
  });

  it('keeps legacy create available without loading or writing policy fields', () => {
    const {api, component} = createComponent(false);
    component.openCreateForm();
    component.formData.name = 'CLI docs';
    component.formData.type = 'generic';
    component.formData.description = 'CLI docs';

    expect(api.getLinkableDatasourceProjects).not.toHaveBeenCalled();
    expect(component.canSave()).toBe(true);
    component.saveForm();

    const payload = api.createDatasource.mock.calls[0][0];
    expect(payload).not.toHaveProperty('scope_mode');
    expect(payload).not.toHaveProperty('project_ids');
    expect(payload).not.toHaveProperty('auto_attach');
  });

  it('does not write an existing policy through the legacy edit form', () => {
    const {api, component, ds} = createComponent(false);
    component.openEditForm({
      ...ds,
      scope_mode: 'projects',
      project_ids: ['project-a'],
      auto_attach: true,
      policy_revision: 9,
    });

    expect(api.getLinkableDatasourceProjects).not.toHaveBeenCalled();
    component.doSave();

    const payload = api.updateDatasource.mock.calls[0][1];
    expect(payload).not.toHaveProperty('scope_mode');
    expect(payload).not.toHaveProperty('project_ids');
    expect(payload).not.toHaveProperty('auto_attach');
    expect(payload).not.toHaveProperty('policy_revision');
  });

  it('preserves an unchanged redacted connection URL and sends a deliberate replacement', () => {
    const {api, component, ds} = createComponent();
    api.updateDatasource.mockReturnValue(of(null));
    const redacted = {
      ...ds,
      type: 'postgresql' as const,
      connection_url: null,
      connection_url_redacted: true,
    };
    component.openEditForm(redacted);

    expect(component.canSave()).toBe(true);
    component.doSave();
    expect(api.updateDatasource.mock.calls[0][1]).not.toHaveProperty('connection_url');

    component.onConnectionUrlChange('postgresql://replacement.example/app');
    component.doSave();
    expect(api.updateDatasource.mock.calls[1][1].connection_url)
      .toBe('postgresql://replacement.example/app');
  });

  it('requires a deliberate scope choice and at least one project in projects mode', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.formData.name = 'CLI docs';
    component.formData.type = 'generic';
    component.formData.description = 'CLI docs';

    expect(component.canSave()).toBe(false);
    component.onScopeModeChange('projects');
    expect(component.canSave()).toBe(false);
    component.formProjectIds.set(new Set(['project-1']));
    expect(component.canSave()).toBe(true);
  });

  it('creates a project-scoped automatic connector with an explicit full project set', () => {
    const {api, component} = createComponent();
    component.openCreateForm();
    component.formData.name = 'Application DB';
    component.formData.type = 'postgresql';
    component.formData.connection_url = 'postgresql://db/app';
    component.onScopeModeChange('projects');
    component.formData.auto_attach = true;
    component.formProjectIds.set(new Set(['project-a', 'project-b']));

    component.doSave();

    expect(api.createDatasource).toHaveBeenCalledWith(expect.objectContaining({
      scope_mode: 'projects',
      project_ids: ['project-a', 'project-b'],
      auto_attach: true,
    }));
  });

  it('sends the loaded policy revision and preserves links when switching to all mode', () => {
    const {api, component, ds} = createComponent();
    component.openEditForm({
      ...ds,
      scope_mode: 'projects',
      auto_attach: true,
      policy_revision: 7,
      project_ids: ['project-a'],
    });
    component.onScopeModeChange('all');

    component.doSave();

    expect(api.updateDatasource).toHaveBeenCalledWith(
      ds.id,
      expect.objectContaining({
        scope_mode: 'all',
        auto_attach: true,
        policy_revision: 7,
        project_ids: undefined,
      }),
    );
  });

  it('distinguishes visibility from availability labels', () => {
    const {component, ds} = createComponent();
    expect(component.scopeLabelKey({...ds, is_global: true})).toBe(
      'datasources.table.scopeGlobal',
    );
    expect(component.availabilityLabel({...ds, scope_mode: 'projects', project_count: 2}))
      .toBe('datasources.table.availabilityProjects');
    // One project is "1 project", not "1 projects".
    expect(component.availabilityLabel({...ds, scope_mode: 'projects', project_count: 1}))
      .toBe('datasources.table.availabilityProject');
    expect(component.availabilityLabel({...ds, scope_mode: 'projects', project_count: 0}))
      .toBe('datasources.table.availabilityNone');
  });

  it('does not expose a partial project count for a shared connector', () => {
    const {component, currentUser, ds} = createComponent();
    currentUser.set({id: 'other-user', is_admin: false});

    expect(component.availabilityLabel({
      ...ds,
      scope_mode: 'projects',
      project_ids: ['visible-project'],
    })).toBe('datasources.table.availabilityScoped');
  });

  it('keeps selected projects removable when search or paging hides their row', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.scopeTargets.set([{
      id: 'project-a',
      name: 'Application',
      user_role: 'owner',
      addable: true,
      retained_only: false,
      linked: false,
    }]);
    component.formProjectIds.set(new Set(['project-a', 'project-off-page']));

    expect(component.selectedScopeTargets().map(project => project.name)).toEqual([
      'Application',
      'project-off-page',
    ]);
    component.toggleScopeProject(component.selectedScopeTargets()[1]);
    expect(component.formProjectIds()).toEqual(new Set(['project-a']));
  });

  it('merges unpaginated retained links into the project picker', () => {
    const {api, component, ds} = createComponent();
    api.getLinkableDatasourceProjects.mockReturnValue(of({
      items: [{
        id: 'project-a',
        name: 'Application',
        user_role: 'owner',
        addable: true,
        retained_only: false,
        linked: false,
      }],
      selected_items: [{
        id: 'project-retained',
        name: 'Former team',
        user_role: null,
        addable: false,
        retained_only: true,
        linked: true,
      }],
      next_cursor: null,
    }));

    component.openEditForm({
      ...ds,
      scope_mode: 'projects',
      project_ids: [],
      policy_revision: 3,
    });

    expect(component.formProjectIds()).toEqual(new Set(['project-retained']));
    expect(component.scopeTargets().map(project => project.name)).toEqual([
      'Former team',
      'Application',
    ]);
  });

  it('does not restore a deliberately removed final link on a search refresh', () => {
    const {api, component, ds} = createComponent();
    const retained = {
      id: 'project-retained',
      name: 'Former team',
      user_role: null,
      addable: false,
      retained_only: true,
      linked: true,
    } as const;
    api.getLinkableDatasourceProjects.mockReturnValue(of({
      items: [],
      selected_items: [retained],
      next_cursor: null,
    }));
    const confirmSpy = vi.spyOn(globalThis, 'confirm').mockReturnValue(true);
    component.openEditForm({
      ...ds,
      scope_mode: 'projects',
      project_ids: [retained.id],
      policy_revision: 3,
    });

    component.toggleScopeProject(retained);
    component.loadScopeTargets(true);

    expect(component.formProjectIds()).toEqual(new Set());
    confirmSpy.mockRestore();
  });

  it('renders native project knowledge policy as managed and omits policy writes', () => {
    const {api, component, ds} = createComponent();
    component.openEditForm({
      ...ds,
      config: {root_path: 'vault', native_project_id: 'project-a'},
      scope_mode: 'projects',
      project_ids: ['project-a'],
      auto_attach: true,
      policy_revision: 4,
    });

    expect(component.isNativeProjectConnector()).toBe(true);
    expect(component.canSave()).toBe(true);
    expect(api.getLinkableDatasourceProjects).not.toHaveBeenCalled();
    component.doSave();

    const payload = api.updateDatasource.mock.calls[0][1];
    expect(payload).not.toHaveProperty('scope_mode');
    expect(payload).not.toHaveProperty('project_ids');
    expect(payload).not.toHaveProperty('auto_attach');
    expect(payload).not.toHaveProperty('policy_revision');
  });

  it('retains the returned policy revision after create-then-test', () => {
    const {api, component, ds} = createComponent();
    api.createDatasource.mockReturnValue(of({
      ...ds,
      scope_mode: 'all',
      project_ids: [],
      auto_attach: true,
      policy_revision: 6,
    }));
    component.openCreateForm();
    component.formData.name = 'CLI docs';
    component.formData.type = 'generic';
    component.formData.description = 'CLI docs';
    component.onScopeModeChange('all');
    component.formData.auto_attach = true;

    component.testFromForm();
    component.doSave();

    expect(api.updateDatasource).toHaveBeenCalledWith(
      ds.id,
      expect.objectContaining({policy_revision: 6, auto_attach: true}),
    );
  });
});


describe('DatasourceListComponent platform-owned connectors', () => {
  const PROJECT = '11111111-1111-1111-1111-111111111111';

  function cloudFolder(overrides: Partial<Datasource> = {}): Datasource {
    return {
      id: 'folder-1',
      name: 'Acme cloud folder',
      description: null,
      type: 'cloud_folder',
      connection_url: null,
      cli_hint: null,
      default_branch: null,
      config: {},
      job_id: null,
      created_by: 'user-1',
      managed_key: `project-cloud:${PROJECT}`,
      scope_mode: 'projects',
      project_ids: [PROJECT],
      auto_attach: true,
      created_at: '',
      updated_at: '',
      ...overrides,
    };
  }

  it("treats a project's cloud folder as managed: no edit, no delete, no policy", () => {
    const {component} = createComponent();
    const folder = cloudFolder();
    expect(component.isNativeProjectConnector(folder)).toBe(true);
    // Its creator (the project's owner) can still not change it.
    expect(component.canManage(folder)).toBe(true);
    expect(component.canEditRow(folder)).toBe(false);
    expect(component.canDeleteRow(folder)).toBe(false);
    expect(component.managedLabelKey(folder)).toBe('datasources.platform.managedByProject');
    expect(en.datasources.platform.managedByProject).toBe('Kept by SRW for this project');
    // The form never opens for it: the server would refuse the save.
    component.openEditForm(folder);
    expect(component.showForm()).toBe(false);
  });

  it("keeps a project's knowledge base editable but never deletable", () => {
    const {component, ds} = createComponent();
    for (const kb of [
      {...ds, managed_key: `project-kb:${PROJECT}`},
      // Written before the key: the older marker alone.
      {...ds, config: {root_path: 'vault', native_project_id: PROJECT}},
    ]) {
      expect(component.isNativeProjectConnector(kb)).toBe(true);
      expect(component.canEditRow(kb)).toBe(true);
      expect(component.canDeleteRow(kb)).toBe(false);
      expect(component.managedLabelKey(kb)).toBe('datasources.platform.managedByProject');
    }
    component.openEditForm({...ds, managed_key: `project-kb:${PROJECT}`});
    expect(component.showForm()).toBe(true);
    // Its policy block stays the project's.
    expect(component.isNativeProjectConnector()).toBe(true);
  });

  it("says SRW manages a user's own connector, for that user", () => {
    const {component, currentUser} = createComponent();
    const outbox = cloudFolder({type: 'cloud_outbox', managed_key: 'cloud-outbox:user-1'});
    expect(component.managedLabelKey(outbox)).toBe('datasources.platform.managedForYou');
    expect(en.datasources.platform.managedForYou).toBe('Kept by SRW for you');
    currentUser.set({id: 'admin-1', is_admin: true});
    expect(component.managedLabelKey(outbox)).toBe('datasources.platform.managedForItsUser');
    // An administrator manages ordinary rows, never a platform-owned one.
    expect(component.canEditRow(outbox)).toBe(false);
    expect(component.canDeleteRow(outbox)).toBe(false);
  });

  it('leaves a user-created row as it was', () => {
    const {component, ds} = createComponent();
    expect(component.isNativeProjectConnector(ds)).toBe(false);
    expect(component.canEditRow(ds)).toBe(true);
    expect(component.canDeleteRow(ds)).toBe(true);
    expect(component.managedLabelKey(ds)).toBeNull();
    // The types only SRW makes have type labels in both catalogues.
    for (const type of ['cloud_folder', 'cloud_folder_checkout', 'cloud_outbox', 'project_memory'] as const) {
      expect(en.datasources.filter[type]).toBeTruthy();
      expect(de.datasources.filter[type]).toBeTruthy();
      expect(component.getTypeIcon(type)).not.toBe('storage');
    }
  });
});

describe('DatasourceListComponent token permission guidance', () => {
  // A PAT with the wrong permissions fails at first use, in an agent run,
  // with a forge error nobody sees. The form is where that is cheap to fix.
  it('names the permissions a knowledge base token needs', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.formData.type = 'kb';
    component.gitAuthMethod = 'token';

    expect(component.patScopeHintKey()).toBe('datasources.form.patScopesKb');
    expect(en.datasources.form.patScopesKb).toBeTruthy();
  });

  it('names the permissions a repository token needs', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.formData.type = 'repository';
    component.gitAuthMethod = 'token';

    expect(component.patScopeHintKey()).toBe('datasources.form.patScopesRepo');
    expect(en.datasources.form.patScopesRepo).toBeTruthy();
  });

  it('stays quiet where no token is being collected', () => {
    const {component} = createComponent();
    component.openCreateForm();
    component.formData.type = 'kb';
    component.gitAuthMethod = 'ssh';
    expect(component.patScopeHintKey()).toBe('');

    component.formData.type = 'postgresql';
    component.gitAuthMethod = 'token';
    expect(component.patScopeHintKey()).toBe('');
  });
});

describe('DatasourceListComponent Test connection results', () => {
  it('shows a type without a test as neither a pass nor a failure', () => {
    const {component} = createComponent();

    expect(component.testResultIcon({status: 'ok', message: 'Connected'})).toBe('check_circle');
    expect(component.testResultIcon({status: 'error', message: 'refused'})).toBe('error');
    expect(
      component.testResultIcon({status: 'unsupported', message: 'no connection test'}),
    ).toBe('info');
  });

  it('keeps an unsupported answer as it came from the API', () => {
    const {api, component} = createComponent();
    const answer = {
      status: 'unsupported' as const,
      message: 'Kubeconfig connectors have no connection test',
    };
    api.testDatasource.mockReturnValue(of(answer));

    component.testDatasource('kube-1');

    expect(component.testResults()['kube-1']).toEqual(answer);
  });
});

describe('DatasourceListComponent access levels from the capability matrix', () => {
  function create(type: Datasource['type'], drivers: ConnectorDriver[] | null = BUILTIN_DRIVERS) {
    const created = createComponent(false, null, drivers);
    created.component.openCreateForm();
    created.component.formData.name = 'Org connector';
    created.component.onTypeSelect(type);
    created.component.formData.is_global = true;
    return created;
  }

  it('offers both levels for a driver that has both, and says what read-only does', () => {
    const {component} = create('postgresql');
    expect(component.offersReadOnly()).toBe(true);
    expect(component.offersReadWrite()).toBe(true);
    // The creator's tag removes the write tools for everyone (decision 31):
    // the hint says so, and no "enforced by" claim sits under it.
    expect(component.accessHintKey()).toBe('datasources.form.accessReadOnlyHint');
    expect('publicAccessLevel' in component).toBe(false);
    // Published with no mode chosen: read-only (decision 32).
    expect(component.formReadOnly()).toBe(true);
    component.formData.read_only = false;
    expect(component.formReadOnly()).toBe(false);
  });

  it('warns under a SQL connector that its login decides what is really allowed', () => {
    const {component} = create('postgresql');
    expect(component.showsSqlLoginNotice()).toBe(true);
    // At either level: the login is chosen in this form.
    component.formData.read_only = false;
    expect(component.showsSqlLoginNotice()).toBe(true);
    for (const type of ['neo4j', 'mongodb', 'repository', 'generic'] as const) {
      expect(create(type).component.showsSqlLoginNotice(), type).toBe(false);
    }
  });

  it('names what the tag does for each kind of driver', () => {
    for (const type of ['repository', 'postgresql', 'neo4j', 'mongodb', 'webdav'] as const) {
      expect(create(type).component.accessHintKey(), type).toBe('datasources.form.accessReadOnlyHint');
    }
    // Their read-only only tells the agent: the same credential is delivered.
    for (const type of ['generic', 'credentials', 'kubeconfig', 'ssh_key', 'generic_file'] as const) {
      expect(create(type).component.accessHintKey(), type).toBe('datasources.form.accessAdvisoryHint');
    }
    expect(create('mcp').component.accessHintKey()).toBe('datasources.form.accessReadWriteOnlyHint');
    expect(create('kb').component.accessHintKey()).toBe('datasources.form.accessKbHint');
  });

  it('hides read-write for a driver forced read-only and saves it read-only', () => {
    const {api, component} = create('kb');
    expect(component.offersReadOnly()).toBe(true);
    expect(component.offersReadWrite()).toBe(false);
    component.formData.read_only = false;
    expect(component.formReadOnly()).toBe(true);
    expect(component.publishConfirmTier()).toBe('warn');
    component.doSave();
    expect(api.createDatasource.mock.calls[0][0].read_only).toBe(true);
  });

  it('hides read-only for a driver with one level and saves what it binds', () => {
    const {api, component} = create('mcp');
    expect(component.offersReadOnly()).toBe(false);
    expect(component.offersReadWrite()).toBe(true);
    // Nothing chosen, which a public connector reads as read-only; an MCP
    // server is bound read-write all the same.
    expect(component.formData.read_only).toBeNull();
    expect(component.formReadOnly()).toBe(false);
    expect(component.publishConfirmTier()).toBe('name');
    component.formData.mcpTransport = 'http';
    component.formData.connection_url = 'https://mcp.example.com';
    component.doSave();
    expect(api.createDatasource.mock.calls[0][0].read_only).toBe(false);
  });

  it('edits a stored public MCP row without the read-write gate, though its flag is fixed up', () => {
    const {api, component} = createComponent(false, null, BUILTIN_DRIVERS);
    component.openEditForm({
      ...kbDatasource(),
      id: 'mcp-1',
      type: 'mcp',
      connection_url: 'https://mcp.example.com',
      config: {},
      is_global: true,
      read_only: true,
    });
    component.formData.description = 'Only the description changed';
    expect(component.publishConfirmTier()).toBeNull();
    component.saveForm();
    expect(component.showPublishConfirm()).toBe(false);
    expect(api.updateDatasource.mock.calls[0][1].read_only).toBe(false);
  });

  it('badges a listed public row by what its driver binds, not a contradicting flag', () => {
    const {component} = createComponent(false, null, BUILTIN_DRIVERS);
    const row = (type: Datasource['type'], readOnly: boolean) => ({
      ...kbDatasource(), type, is_global: true, read_only: readOnly,
    });
    expect(component.isPublicReadWrite(row('mcp', true))).toBe(true);
    expect(component.isPublicReadWrite(row('kb', false))).toBe(false);
    expect(component.isPublicReadWrite(row('postgresql', true))).toBe(false);
    expect(component.isPublicReadWrite(row('postgresql', false))).toBe(true);
  });

  it('keeps the pre-matrix rule until the matrix loads', () => {
    const kb = create('kb', null).component;
    expect(kb.offersReadWrite()).toBe(false);
    expect(kb.accessHintKey()).toBe('datasources.form.accessKbHint');
    const mcp = create('mcp', null).component;
    expect(mcp.offersReadOnly()).toBe(true);
    expect(mcp.offersReadWrite()).toBe(true);
    expect(mcp.isPublicReadWrite({...kbDatasource(), type: 'mcp', read_only: true})).toBe(false);
  });
});

describe("DatasourceListComponent the creator's read-only tag", () => {
  function createPrivate(type: Datasource['type'] = 'postgresql') {
    const created = createComponent(false, null, BUILTIN_DRIVERS);
    created.component.openCreateForm();
    created.component.formData.name = 'Orders DB';
    created.component.onTypeSelect(type);
    created.component.formData.connection_url = 'postgresql://reader@db/orders';
    return created;
  }

  it('is offered on a private connector too, read-write until chosen', () => {
    const {api, component} = createPrivate();
    expect(component.formData.is_global).toBe(false);
    expect(component.showsAccessChoice()).toBe(true);
    expect(component.formReadOnly()).toBe(false);
    expect(component.publishConfirmTier()).toBeNull();
    component.doSave();
    // Never chosen: nothing is sent, so the server's default stands.
    expect(api.createDatasource.mock.calls[0][0].read_only).toBeUndefined();
  });

  it("saves a private connector's read-only tag once its creator chooses it", () => {
    const {api, component} = createPrivate();
    component.formData.read_only = true;
    expect(component.formReadOnly()).toBe(true);
    // Read-only is exposure-reducing: no confirmation for a private save.
    expect(component.publishConfirmTier()).toBeNull();
    component.doSave();
    expect(api.createDatasource.mock.calls[0][0].read_only).toBe(true);
  });

  it('shows a stored tag on an edit and lets its creator lift it', () => {
    const {api, component, ds} = createComponent(false, null, BUILTIN_DRIVERS);
    component.openEditForm({
      ...ds,
      type: 'postgresql',
      connection_url: 'postgresql://reader@db/orders',
      config: {},
      is_global: false,
      read_only: true,
    });
    expect(component.formReadOnly()).toBe(true);
    component.formData.read_only = false;
    component.saveForm();
    expect(api.updateDatasource.mock.calls[0][1].read_only).toBe(false);
  });

  it('leaves an untagged stored connector untouched on an edit', () => {
    const {api, component, ds} = createComponent(false, null, BUILTIN_DRIVERS);
    component.openEditForm({
      ...ds,
      type: 'postgresql',
      connection_url: 'postgresql://reader@db/orders',
      config: {},
      is_global: false,
      read_only: null,
    });
    expect(component.formReadOnly()).toBe(false);
    component.saveForm();
    expect(api.updateDatasource.mock.calls[0][1].read_only).toBeUndefined();
  });

  it("is not offered for a project's native KB, which its agents write with kb_write", () => {
    const {api, component} = createComponent(false, null, BUILTIN_DRIVERS);
    component.openEditForm(
      kbDatasource({config: {root_path: 'vault', native_project_id: 'project-a'}}),
    );
    expect(component.isNativeProjectConnector()).toBe(true);
    expect(component.showsAccessChoice()).toBe(false);
    component.saveForm();
    expect(api.updateDatasource.mock.calls[0][1].read_only).toBeUndefined();
  });

  it('badges a private connector its creator tagged read-only in the list', () => {
    const {component} = createComponent(false, null, BUILTIN_DRIVERS);
    const row = (type: Datasource['type'], over: Partial<Datasource>) =>
      kbDatasource({type, ...over});
    expect(component.isPrivateReadOnly(row('postgresql', {read_only: true}))).toBe(true);
    expect(component.isPrivateReadOnly(row('postgresql', {read_only: false}))).toBe(false);
    expect(component.isPrivateReadOnly(row('postgresql', {read_only: null}))).toBe(false);
    // A public row keeps its RW badge rule.
    expect(
      component.isPrivateReadOnly(row('postgresql', {read_only: true, is_global: true})),
    ).toBe(false);
    // An MCP server binds every tool whatever the flag says.
    expect(component.isPrivateReadOnly(row('mcp', {read_only: true}))).toBe(false);
  });

  it('is not offered for email, whose tier choice is its own', () => {
    const {component} = createPrivate('email');
    expect(component.showsAccessChoice()).toBe(false);
    component.formData.read_only = true;
    expect(component.savedReadOnly()).toBeUndefined();
  });

  it('says in both languages what the tag does, for everyone, and promises nothing', () => {
    const keys = [
      'accessReadOnlyHint',
      'accessAdvisoryHint',
      'accessReadWriteOnlyHint',
      'accessKbHint',
      'accessGithubAppHint',
    ];
    const enForm = (en as {datasources: {form: Record<string, string>}}).datasources.form;
    const deForm = (de as {datasources: {form: Record<string, string>}}).datasources.form;
    expect(enForm['accessLabel']).toBeTruthy();
    expect(deForm['accessLabel']).toBeTruthy();
    for (const key of keys) {
      expect(enForm[key], key).toMatch(/everyone who uses/);
      expect(deForm[key], key).toMatch(/alle, die/);
      // SRW assists and never guarantees (decision 18).
      expect(enForm[key], key).not.toMatch(/enforced|guarantee|impossible|cannot write/i);
      expect(deForm[key], key).not.toMatch(/erzwungen|garantiert|unmöglich/i);
    }
    // What a read-only tag does, in plain words, and who still decides.
    expect(enForm['accessReadOnlyHint']).toMatch(/no write tools/);
    expect(enForm['accessReadOnlyHint']).toMatch(/credential still decides/);
    expect(deForm['accessReadOnlyHint']).toMatch(/keine Schreibwerkzeuge/);
    // The hints that said a public flag was only declared are gone.
    for (const old of ['visibilityCredentialHint', 'visibilityKbHint', 'visibilityGithubAppHint']) {
      expect(enForm[old], old).toBeUndefined();
      expect(deForm[old], old).toBeUndefined();
    }
  });
});

describe('DatasourceListComponent bespoke and generic forms', () => {
  const IMAGE_DRIVER: ConnectorDriver = {
    ...BUILTIN_DRIVERS.find((driver) => driver.name === 'srw.generic/v1')!,
    name: 'community.ticketing/v1',
    legacy_type: 'generic',
  };

  it('uses the installed live SIP driver and submits its generated model/config/secret fields', () => {
    const driver: ConnectorDriver = {...IMAGE_DRIVER, name: 'srw.gpt-live-sip/v1',
      legacy_type: 'gpt_live_sip', title: 'Voice line', legacy_connection_url: 'forbidden',
      config_schema: {type: 'object', required: ['model'], properties: {
        model: {type: 'string', 'x-srw-model-capability': 'live_voice'},
      }}};
    const {component, api} = createComponent(false, null, [...BUILTIN_DRIVERS, driver]);
    component.openCreateForm();
    component.onTypeSelect('gpt_live_sip');
    component.formData.name = 'Empfang';
    expect(component.useGenericForm()).toBe(true);
    expect(component.formDriver()?.name).toBe('srw.gpt-live-sip/v1');
    component.genericFormValue.set({config: {model: 'gpt-live-1', max_duration_s: 900},
      credentials: {webhook_secret: 'whsec_synthetic'}, problems: []});
    component.doSave();
    expect(api.createDatasource).toHaveBeenCalledWith(expect.objectContaining({type: 'gpt_live_sip',
      config: {model: 'gpt-live-1', max_duration_s: 900}, credentials: {webhook_secret: 'whsec_synthetic'}}));
    component.openEditForm(emailDatasource({id: 'phone-1', type: 'gpt_live_sip'}));
    expect(component.formData.type).toBe('gpt_live_sip');
    expect(component.editingId()).toBe('phone-1');
    expect(component.useGenericForm()).toBe(true);
  });

  it('uses the bespoke section of every built-in, and the generic form only in the dev preview', () => {
    const {component} = createComponent(false, null, BUILTIN_DRIVERS);
    component.openCreateForm();
    component.onTypeSelect('postgresql');
    expect(component.hasBespokeForm()).toBe(true);
    expect(component.useGenericForm()).toBe(false);
    component.setGenericFormPreview(true);
    expect(component.useGenericForm()).toBe(true);
    component.closeForm();
    expect(component.genericFormPreview()).toBe(false);
  });

  it('keeps the bespoke form while the matrix is unknown', () => {
    const {component} = createComponent(false, null, null);
    component.openCreateForm();
    component.setGenericFormPreview(true);
    expect(component.useGenericForm()).toBe(false);
  });

  it('gives a driver without a bespoke form the generic form', () => {
    const {component} = createComponent(false, null, [IMAGE_DRIVER]);
    component.openCreateForm();
    component.onTypeSelect('generic');
    expect(component.hasBespokeForm()).toBe(false);
    expect(component.useGenericForm()).toBe(true);
  });

  it('submits what the generic form holds once it has no problem left, and lets the API decide', () => {
    const {api, component} = createComponent(false, null, BUILTIN_DRIVERS);
    component.openCreateForm();
    component.formData.name = 'Graph';
    component.onTypeSelect('neo4j');
    component.setGenericFormPreview(true);
    expect(component.canSave()).toBe(false);
    // An edit that would wipe the stored password holds back Save.
    component.genericFormValue.set({
      credentials: {username: 'neo'},
      problems: [{pointer: '/credentials/password', reason: 'required'}],
    });
    expect(component.canSave()).toBe(false);
    component.genericFormValue.set({
      connection_url: 'bolt://graph:7687',
      credentials: {username: 'neo', password: 'pw'},
      problems: [],
    });
    expect(component.canSave()).toBe(true);
    component.doSave();
    expect(api.createDatasource).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'neo4j',
        connection_url: 'bolt://graph:7687',
        credentials: {username: 'neo', password: 'pw'},
        config: undefined,
      }),
    );
  });

  it("shows the API's refusal in the generic form, at the field it names", () => {
    const {api, component} = createComponent(false, null, BUILTIN_DRIVERS);
    api.createDatasource.mockReturnValue(
      throwError(() => ({error: {detail: {message: 'bad host', field: '/config/host'}}})),
    );
    component.openCreateForm();
    component.formData.name = 'Box';
    component.onTypeSelect('ssh_key');
    component.setGenericFormPreview(true);
    component.genericFormValue.set({config: {host: '-oProxyCommand=x'}, problems: []});
    component.doSave();
    expect(component.genericFormError()).toEqual({message: 'bad host', field: '/config/host'});
    expect(component.errorMessage()).toBeNull();
  });

  it('keeps the bespoke error banner outside the generic form', () => {
    const {api, component} = createComponent(false, null, BUILTIN_DRIVERS);
    api.createDatasource.mockReturnValue(throwError(() => ({error: {detail: 'refused'}})));
    component.openCreateForm();
    component.formData.name = 'Graph';
    component.onTypeSelect('neo4j');
    component.formData.connection_url = 'bolt://graph:7687';
    component.doSave();
    expect(component.errorMessage()).toBe('refused');
    expect(component.genericFormError()).toBeNull();
  });

  it('prefills the generic form on an edit from config and URL only', () => {
    const {component} = createComponent(false, null, BUILTIN_DRIVERS);
    const email = emailDatasource();
    component.openEditForm(email);
    expect(component.genericFormExisting).toEqual({
      connection_url: null,
      connection_url_redacted: undefined,
      config: email.config,
    });
  });
});

describe('DatasourceListComponent managed MCP servers', () => {
  const INSTALLED = [...BUILTIN_DRIVERS, ...MANAGED_DRIVERS];
  const gitea = MANAGED_DRIVERS.find((driver) => driver.legacy_type === 'gitea_mcp')!;

  function create(drivers: ConnectorDriver[] | null = INSTALLED) {
    const created = createComponent(false, null, drivers);
    created.component.openCreateForm();
    created.component.formData.name = 'Forge';
    created.component.onTypeSelect('gitea_mcp' as Datasource['type']);
    return created;
  }

  it('offers each managed server the matrix installs as a type, and no other', () => {
    expect(gitea).toBeTruthy();
    expect(createComponent(false, null, INSTALLED).component.managedDrivers()).toEqual(MANAGED_DRIVERS);
    // Not installed (the chart names no image), or the matrix not loaded yet.
    expect(createComponent(false, null, BUILTIN_DRIVERS).component.managedDrivers()).toEqual([]);
    expect(createComponent(false, null, null).component.managedDrivers()).toEqual([]);
    // A development MCP server is in no catalogue, though it runs the same way.
    const testServer: ConnectorDriver = {
      ...gitea,
      name: 'srw.mcp-test/v1',
      legacy_type: 'mcp_test',
      trust: {...gitea.trust, tier: 'development'},
    };
    expect(
      createComponent(false, null, [...INSTALLED, testServer]).component.managedDrivers(),
    ).toEqual(MANAGED_DRIVERS);
  });

  it('labels every managed type in both languages', () => {
    const enTypes = en.datasources.filter as Record<string, string>;
    const deTypes = de.datasources.filter as Record<string, string>;
    for (const driver of MANAGED_DRIVERS) {
      expect(enTypes[driver.legacy_type!], driver.name).toBeTruthy();
      expect(deTypes[driver.legacy_type!], driver.name).toBeTruthy();
    }
  });

  it("renders one through the generic form, offering the driver's own levels", () => {
    const {component} = create();
    expect(component.formDriver()).toBe(gitea);
    expect(component.hasBespokeForm()).toBe(false);
    expect(component.useGenericForm()).toBe(true);
    // Both of its levels, with what the read-only tag does.
    component.formData.is_global = true;
    expect(component.offersReadOnly()).toBe(true);
    expect(component.offersReadWrite()).toBe(true);
    expect(component.accessHintKey()).toBe('datasources.form.accessReadOnlyHint');
  });

  it('creates it from what the generic form holds: config and token, no connection URL', () => {
    const {api, component} = create();
    expect(component.canSave()).toBe(false);
    component.genericFormValue.set({
      config: {url: 'https://gitea.example.com', access: 'ReadOnly'},
      credentials: {token: 'gitea-token'},
      problems: [],
    });
    expect(component.canSave()).toBe(true);
    component.doSave();
    expect(api.createDatasource).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'gitea_mcp',
        connection_url: undefined,
        config: {url: 'https://gitea.example.com', access: 'ReadOnly'},
        credentials: {token: 'gitea-token'},
      }),
    );
  });
});

describe('DatasourceListComponent catalog lists and filters', () => {
  const PROJECT = '33333333-3333-3333-3333-333333333333';
  const OWN = kbDatasource({id: 'own-pg', name: 'Sales database', type: 'postgresql'});
  const OWN_KB = kbDatasource({id: 'own-kb', name: 'Handbook'});
  const FOLDER = kbDatasource({
    id: 'folder',
    name: 'Atlas cloud folder (33333333)',
    type: 'cloud_folder',
    managed_key: `project-cloud:${PROJECT}`,
    native_project_name: 'Atlas',
  });
  const PROJECT_KB = kbDatasource({
    id: 'project-kb',
    name: 'Atlas Knowledge (33333333)',
    managed_key: `project-kb:${PROJECT}`,
    native_project_name: 'Atlas',
  });
  const COPY = kbDatasource({
    id: 'copy',
    name: 'Atlas folder copy (33333333)',
    type: 'cloud_folder_checkout',
    managed_key: `project-cloud-checkout:${PROJECT}`,
    native_project_name: 'Atlas',
  });
  const MY_CLOUD = kbDatasource({
    id: 'my-cloud',
    name: 'My cloud',
    type: 'cloud_folder',
    managed_key: 'user-cloud-root:user-1',
  });

  it('lists your own connectors and hides what SRW keeps, saying so with a token', () => {
    const {api, component} = createComponent();
    component.refresh();

    expect(component.showKept()).toBe(false);
    expect(api.getDatasourceCatalog).toHaveBeenCalledTimes(1);
    expect(api.getDatasourceCatalog).toHaveBeenLastCalledWith(
      expect.objectContaining({managed: false}),
    );
    expect(component.filterTokens().map((token) => token.id)).toEqual(['kept']);
  });

  it('loads what SRW keeps as a second list when it is shown, and only then', () => {
    const {api, component} = createComponent();
    component.refresh();
    api.getDatasourceCatalog.mockClear();

    component.setShowKept(true);
    expect(api.getDatasourceCatalog).toHaveBeenCalledTimes(1);
    expect(api.getDatasourceCatalog).toHaveBeenLastCalledWith(
      expect.objectContaining({managed: true}),
    );
    // Already shown: nothing more to load.
    component.setShowKept(true);
    expect(api.getDatasourceCatalog).toHaveBeenCalledTimes(1);
    // A refresh now reloads both lists.
    component.refresh();
    expect(api.getDatasourceCatalog.mock.calls.map((call) => call[0].managed)).toEqual([
      true,
      false,
      true,
    ]);
    expect(component.filterTokens().map((token) => token.id)).toEqual([]);
  });

  it('removing the token shows what SRW keeps', () => {
    const {api, component} = createComponent();
    component.removeFilterToken('kept');
    expect(component.showKept()).toBe(true);
    expect(api.getDatasourceCatalog).toHaveBeenLastCalledWith(
      expect.objectContaining({managed: true}),
    );
  });

  it('splits the legacy list into the two lists itself', () => {
    // Policy off: one unpaged list of everything the user may see.
    const {api, component} = createComponent(false);
    api.getDatasources.mockReturnValue(of([FOLDER, OWN, PROJECT_KB, OWN_KB]));
    component.refresh();

    expect(component.filteredDatasources().map((ds) => ds.id)).toEqual(['own-pg', 'own-kb']);
    expect(component.keptRows().map((ds) => ds.id)).toEqual(['folder', 'project-kb']);
    // The legacy list filters what it holds: no request per type.
    api.getDatasources.mockClear();
    component.onTypeFilter('kb');
    expect(api.getDatasources).not.toHaveBeenCalled();
    expect(component.filteredDatasources().map((ds) => ds.id)).toEqual(['own-kb']);
    expect(component.keptRows().map((ds) => ds.id)).toEqual(['project-kb']);
  });

  it('groups what SRW keeps by project, named after it, in a fixed order', () => {
    const {component} = createComponent();
    component.keptDatasources.set([PROJECT_KB, MY_CLOUD, FOLDER, COPY]);

    const groups = component.keptGroups();
    expect(groups.map((group) => [group.key, group.label || group.labelKey])).toEqual([
      [`project:${PROJECT}`, 'Atlas'],
      ['yours', 'datasources.kept.yours'],
    ]);
    expect(groups[0].projectId).toBe(PROJECT);
    expect(groups[0].rows.map((ds) => ds.id)).toEqual(['folder', 'copy', 'project-kb']);
  });

  it('names a project the catalog sent no name for by its short id', () => {
    const {component} = createComponent();
    component.keptDatasources.set([{...FOLDER, native_project_name: null}]);
    expect(component.keptGroups()[0].label).toBe('datasources.kept.unnamedProject');
  });

  it("puts another person's own cloud in a group of its own", () => {
    const {component} = createComponent();
    component.keptDatasources.set([{...MY_CLOUD, managed_key: 'user-cloud-root:someone-else'}]);
    expect(component.keptGroups().map((group) => group.key)).toEqual(['others']);
  });

  it('builds the type strip from the counts: all first, then the types there are, in order', () => {
    const {component} = createComponent();
    component.ownTypeCounts.set({postgresql: 2, kb: 1, gpt_live_sip: 3});
    component.keptTypeCounts.set({cloud_folder: 4, kb: 2});

    expect(component.typeChips()).toEqual([
      {value: 'all', count: 6},
      {value: 'kb', count: 1},
      {value: 'postgresql', count: 2},
      {value: 'gpt_live_sip', count: 3},
    ]);

    // With what SRW keeps shown, its types count too.
    component.showKept.set(true);
    expect(component.typeChips()).toEqual([
      {value: 'all', count: 12},
      {value: 'kb', count: 3},
      {value: 'postgresql', count: 2},
      {value: 'gpt_live_sip', count: 3},
      {value: 'cloud_folder', count: 4},
    ]);
  });

  it('keeps the selected type in the strip at zero, so it can be cleared', () => {
    const {component} = createComponent();
    component.ownTypeCounts.set({postgresql: 2});
    component.typeFilter.set('neo4j');
    expect(component.typeChips().map((chip) => [chip.value, chip.count])).toEqual([
      ['all', 2],
      ['postgresql', 2],
      ['neo4j', 0],
    ]);
  });

  it('takes the counts from the first page of each list', () => {
    const {api, component} = createComponent();
    api.getDatasourceCatalog.mockReturnValue(
      of({items: [], next_cursor: null, type_counts: {postgresql: 5}}),
    );
    component.refresh();
    expect(component.ownTypeCounts()).toEqual({postgresql: 5});
  });

  it('a type is one request, and choosing it again is none', () => {
    const {api, component} = createComponent();
    component.onTypeFilter('postgresql');
    expect(api.getDatasourceCatalog).toHaveBeenLastCalledWith(
      expect.objectContaining({type: 'postgresql', managed: false}),
    );
    const calls = api.getDatasourceCatalog.mock.calls.length;
    component.onTypeFilter('postgresql');
    expect(api.getDatasourceCatalog.mock.calls.length).toBe(calls);
  });

  it('gives every applied filter but the type a token, and each token removes its filter', () => {
    const {api, component} = createComponent();
    component.showKept.set(true);
    component.catalogSearch.set('sales');
    component.typeFilter.set('postgresql');
    component.scopeFilter.set('projects');
    component.automaticFilter.set('manual');
    component.ownershipFilter.set('mine');
    component.visibilityFilter.set('public');
    component.catalogProjectId.set('project-a');

    expect(component.filterTokens().map((token) => [token.id, token.labelKey])).toEqual([
      ['search', 'datasources.catalog.token.search'],
      ['project', 'datasources.catalog.token.project'],
      ['availability', 'datasources.catalog.token.availability'],
      ['automatic', 'datasources.catalog.token.manual'],
      ['ownership', 'datasources.catalog.token.mine'],
      ['visibility', 'datasources.catalog.token.public'],
    ]);
    expect(component.filterTokens()[0].labelParams).toEqual({term: 'sales'});

    for (const id of ['search', 'project', 'availability', 'automatic', 'ownership', 'visibility']) {
      component.removeFilterToken(id);
    }
    expect(component.filterTokens()).toEqual([]);
    expect(component.typeFilter()).toBe('postgresql');
    expect(api.getDatasourceCatalog).toHaveBeenLastCalledWith(
      expect.objectContaining({managed: true, type: 'postgresql', limit: 50}),
    );
  });

  it('Clear all goes back to the defaults, what SRW keeps hidden again, in one request', () => {
    const {api, component} = createComponent();
    component.showKept.set(true);
    component.catalogSearch.set('sales');
    component.typeFilter.set('postgresql');
    component.ownershipFilter.set('mine');
    api.getDatasourceCatalog.mockClear();

    component.clearFilters();

    expect(api.getDatasourceCatalog).toHaveBeenCalledTimes(1);
    expect(api.getDatasourceCatalog).toHaveBeenLastCalledWith({limit: 50, managed: false});
    expect(component.showKept()).toBe(false);
    expect(component.filterTokens().map((token) => token.id)).toEqual(['kept']);
  });

  it('says why your list is empty: a filter, or nothing made yet', () => {
    const {component} = createComponent();
    expect(component.emptyKind()).toBe('none');
    // Showing what SRW keeps narrows nothing.
    component.showKept.set(true);
    expect(component.emptyKind()).toBe('none');
    component.typeFilter.set('neo4j');
    expect(component.emptyKind()).toBe('filtered');
    component.typeFilter.set('all');
    component.visibilityFilter.set('public');
    expect(component.emptyKind()).toBe('filtered');
  });

  it('names a row SRW keeps for what it is, and any other by its type', () => {
    const {component} = createComponent();
    expect(component.typeLabelKey(FOLDER)).toBe('datasources.platform.kind.projectCloud');
    expect(component.typeLabelKey(PROJECT_KB)).toBe('datasources.platform.kind.projectKb');
    expect(component.typeLabelKey(OWN)).toBe('datasources.filter.postgresql');
  });

  it('gives a row a menu only when something is behind it', () => {
    const {component} = createComponent();
    expect(component.hasRowMenu(OWN)).toBe(true);
    expect(component.canDeleteRow(PROJECT_KB)).toBe(false);
    expect(component.hasRowMenu(PROJECT_KB)).toBe(true);
    expect(component.hasRowMenu(FOLDER)).toBe(false);
  });

  it('asks before deleting, and deletes only once the user confirms', () => {
    const {api, component} = createComponent();
    component.deleteDatasource(OWN);
    expect(component.pendingDelete()).toBe(OWN);
    expect(api.deleteDatasource).not.toHaveBeenCalled();

    component.confirmDelete();
    expect(api.deleteDatasource).toHaveBeenCalledWith('own-pg');
    expect(component.pendingDelete()).toBeNull();
  });

  it('deletes nothing when the dialog is dismissed, and never a row SRW keeps', () => {
    const {api, component} = createComponent();
    component.deleteDatasource(OWN);
    component.pendingDelete.set(null);
    component.confirmDelete();
    component.deleteDatasource(PROJECT_KB);
    expect(component.pendingDelete()).toBeNull();
    expect(api.deleteDatasource).not.toHaveBeenCalled();
  });

  it('has the strings of the lists, the filters and the delete dialog in English and German', () => {
    for (const bundle of [en, de]) {
      const strings = (bundle as unknown as {
        datasources: {
          kept: Record<string, string>;
          catalog: Record<string, string> & {token: Record<string, string>};
          empty: Record<string, {title: string; hint: string}>;
          deleteDialog: Record<string, string>;
        };
      }).datasources;
      for (const key of ['title', 'hint', 'yoursTitle', 'show', 'showHint', 'none', 'yours', 'others', 'unnamedProject']) {
        expect(strings.kept[key], key).toBeTruthy();
      }
      for (const key of ['filters', 'clearFilters', 'typeGroup', 'appliedGroup', 'removeToken']) {
        expect(strings.catalog[key], key).toBeTruthy();
      }
      for (const key of ['search', 'project', 'availability', 'automatic', 'manual', 'mine', 'shared', 'private', 'public', 'keptHidden']) {
        expect(strings.catalog.token[key], key).toBeTruthy();
      }
      for (const kind of ['none', 'filtered']) {
        expect(strings.empty[kind].title, kind).toBeTruthy();
        expect(strings.empty[kind].hint, kind).toBeTruthy();
      }
      for (const key of ['title', 'message', 'namePrompt', 'confirm', 'cancel']) {
        expect(strings.deleteDialog[key], key).toBeTruthy();
      }
    }
  });
});

describe('DatasourceListComponent editing a description', () => {
  it('clears a description emptied on edit, instead of keeping the old one', () => {
    const {api, component} = createComponent(false);
    const ds = kbDatasource({id: 'pg', name: 'Bookings', type: 'postgresql', description: 'Bearer abc'});
    component.openEditForm(ds);
    component.formData.description = '   ';
    component.saveForm();
    // An omitted field means "unchanged" to the server.
    expect(api.updateDatasource.mock.calls[0][1].description).toBe('');
  });

  it('clears the CLI hint of an environment connector, and leaves other types\' alone', () => {
    const {api, component} = createComponent(false);
    component.openEditForm(kbDatasource({id: 'env', name: 'Billing API', type: 'generic', description: 'Invoices', cli_hint: 'curl $API'}));
    component.formData.cli_hint = '';
    component.saveForm();
    expect(api.updateDatasource.mock.calls[0][1].cli_hint).toBe('');

    api.updateDatasource.mockClear();
    component.openEditForm(kbDatasource({id: 'pg', name: 'Bookings', type: 'postgresql'}));
    component.saveForm();
    expect(api.updateDatasource.mock.calls[0][1].cli_hint).toBeUndefined();
  });
});

describe('DatasourceListComponent the right to create connectors', () => {
  afterEach(() => TestBed.resetTestingModule());

  /** The page with no connector on it. Its parts stay plain elements here. */
  function render(may: boolean) {
    const {api} = createComponent();
    TestBed.configureTestingModule({
      imports: [
        TranslocoTestingModule.forRoot({
          langs: {en},
          translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
          preloadLangs: true,
        }),
      ],
      providers: [
        {provide: ApiService, useValue: api},
        {provide: AdminUsersService, useValue: {mcpServerQuestions: signal(null), loadMcpServerQuestions: vi.fn()}},
        {provide: ViewportService, useValue: {isMobile: signal(false)}},
        {provide: UserService, useValue: {currentUser: signal({id: 'user-1', is_admin: false})}},
        {provide: ConnectorDriversService, useValue: {drivers: signal(null), load: vi.fn(), forType: () => null}},
        {provide: ActivatedRoute, useValue: {snapshot: {queryParamMap: {get: () => null}}}},
        {
          provide: CapabilitiesService,
          useValue: {
            canPublishDatasources: () => false,
            canCreateDatasources: () => may,
            datasourceScopeAutoAttachAvailable: () => true,
            datasourceScopeAutoAttachAvailability$: of(true),
          },
        },
      ],
    }).overrideComponent(DatasourceListComponent, {
      set: {imports: [TranslocoPipe], schemas: [NO_ERRORS_SCHEMA]},
    });
    const fixture = TestBed.createComponent(DatasourceListComponent);
    fixture.detectChanges();
    const host = fixture.nativeElement as HTMLElement;
    const create = [...host.querySelectorAll('app-button')]
      .filter((button) => button.textContent?.includes(en.datasources.new))
      .map((button) => (button as unknown as {disabled: boolean}).disabled);
    return {fixture, create, reason: () => host.querySelector('[data-create-locked]')?.textContent};
  }

  it('locks both buttons and says whom to ask', () => {
    const {create, reason} = render(false);
    expect(create).toEqual([true, true]);
    expect(reason()).toContain(en.grants.locked.create_datasources);
  });

  it('says nothing to who may', () => {
    const {create, reason} = render(true);
    expect(create).toEqual([false, false]);
    expect(reason()).toBeUndefined();
  });

  it('still opens a connector to change it, without the notice', () => {
    const {fixture, reason} = render(false);
    fixture.componentInstance.openEditForm(kbDatasource());
    expect(fixture.componentInstance.editingId()).toBe('kb-1');
    fixture.changeDetectorRef.markForCheck();
    fixture.detectChanges();
    expect(reason()).toBeUndefined();
  });
});
