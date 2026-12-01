import {CUSTOM_ELEMENTS_SCHEMA, Pipe, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoService} from '@jsverse/transloco';
import {afterEach, beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import {of, Subject, throwError} from 'rxjs';
import {AdminModelsService} from '../../../core/services/admin-models.service';
import {AdminProvidersService} from '../../../core/services/admin-providers.service';
import {AdminUsersService} from '../../../core/services/admin-users.service';
import {ApiService} from '../../../core/services/api.service';
import {AdminModelsCoordinatorService} from '../models/admin-models-coordinator.service';
import {
  accessApplies,
  accessProjectOptions,
  accessUserOptions,
  AdminCatalogComponent,
  openTwinOf,
} from './admin-catalog.component';
import {CatalogModel, CatalogModelAccess} from '../../../core/models/api.model';

/**
 * Admin → Models: who may use a row (restricted_models.md, WP5). The dialog
 * writes the flag and the whole list in one PUT on Save; the pure helpers
 * build its pickers and the alias warning.
 */

function row(overrides: Partial<CatalogModel> = {}): CatalogModel {
  return {
    id: 'row-1',
    provider_kind: 'system',
    provider_ref: 'openai',
    model_id: 'gpt-6-sol',
    display_label: 'GPT 6 Sol',
    capabilities: ['chat'],
    family: 'gpt-6',
    context_window: null,
    resolved_context_window: 1_048_576,
    context_window_source: 'family_default',
    reasoning_level: null,
    params_json: null,
    enabled: true,
    seeded_from: null,
    notes: null,
    created_at: null,
    updated_at: null,
    client_protocol: null,
    access: 'everyone',
    access_count: 0,
    ...overrides,
  } as CatalogModel;
}

const ACCESS: CatalogModelAccess = {
  model_row_id: 'row-1',
  model_id: 'gpt-6-sol',
  access: 'restricted',
  users: [{id: 'u-gone', display_name: 'Gone User', email: 'gone@example.test', granted_by: null, created_at: null}],
  projects: [{id: 'p-1', name: 'Personal', is_default: true, granted_by: null, created_at: null}],
};

describe('access helpers', () => {
  it('takes no setting on an embedding- or rerank-only row', () => {
    expect(accessApplies({capabilities: ['chat']})).toBe(true);
    expect(accessApplies({capabilities: ['chat', 'embedding']})).toBe(true);
    expect(accessApplies({capabilities: ['vision']})).toBe(true);
    expect(accessApplies({capabilities: ['embedding']})).toBe(false);
    expect(accessApplies({capabilities: ['embedding', 'rerank']})).toBe(false);
  });

  it('finds an enabled open row serving the same upstream model', () => {
    const restricted = row({id: 'a', model_id: 'claude-opus-anthropic', served_model_id: 'claude-opus', access: 'restricted'});
    const openTwin = row({id: 'b', model_id: 'claude-opus'});
    const disabledTwin = row({id: 'c', model_id: 'claude-opus-harness', served_model_id: 'claude-opus', enabled: false});
    const restrictedTwin = row({id: 'd', model_id: 'claude-opus-x', served_model_id: 'claude-opus', access: 'restricted'});
    expect(openTwinOf(restricted, [restricted, openTwin, disabledTwin])?.id).toBe('b');
    expect(openTwinOf(restricted, [restricted, disabledTwin, restrictedTwin])).toBeNull();
    expect(openTwinOf(restricted, [restricted, row({id: 'e', model_id: 'other'})])).toBeNull();
  });

  it('labels users "Name (email)" and keeps listed and selected ids the user list lacks', () => {
    const options = accessUserOptions(
      [{id: 'u-1', display_name: 'Ada', email: 'ada@example.test'}],
      ACCESS.users,
      ['u-1', 'u-unknown'],
      (name, email) => `${name} (${email})`,
    );
    expect(options).toEqual([
      {value: 'u-1', label: 'Ada (ada@example.test)'},
      {value: 'u-gone', label: 'Gone User (gone@example.test)'},
      {value: 'u-unknown', label: 'u-unknown'},
    ]);
  });

  it('marks personal projects and keeps listed projects the project list lacks', () => {
    const options = accessProjectOptions(
      [{id: 'p-2', name: 'Thesis', is_default: false}],
      ACCESS.projects,
      ['p-1'],
      (name) => `${name} (personal)`,
    );
    expect(options).toEqual([
      {value: 'p-2', label: 'Thesis'},
      {value: 'p-1', label: 'Personal (personal)'},
    ]);
  });
});

@Pipe({name: 'transloco', standalone: true})
class TestTranslocoPipe {
  transform(key: string): string {
    return key;
  }
}

describe('Access dialog', () => {
  const models = {
    models: signal<CatalogModel[]>([]),
    families: signal(['default']),
    familyDefaults: signal<Record<string, number>>({}),
    loading: signal(false),
    loadModels: vi.fn(),
    loadFamilies: vi.fn(),
    detectFamily: vi.fn(() => of({family: 'default', source: 'fallback'})),
    createModel: vi.fn(() => of({} as never)),
    updateModel: vi.fn(() => of({})),
    deleteModel: vi.fn(() => of({warning: null})),
    testModel: vi.fn(() => of({})),
    getModelAccess: vi.fn(() => of(structuredClone(ACCESS))),
    setModelAccess: vi.fn(() => of(structuredClone(ACCESS))),
  };
  const providers = {
    systemApiKeys: signal([]),
    systemEndpoints: signal([]),
    subscriptionAvailability: signal(null),
    loadSystemApiKeys: vi.fn(),
    loadSystemEndpoints: vi.fn(),
    loadSubscriptionAvailability: vi.fn(),
    discoverSystemEndpointModels: vi.fn(),
    importSubscriptionModels: vi.fn(),
  };
  const users = {
    users: signal([{id: 'u-1', display_name: 'Ada', email: 'ada@example.test'}]),
    loadUsers: vi.fn(),
  };
  const api = {getProjects: vi.fn(() => of([{id: 'p-2', name: 'Thesis', is_default: false}]))};

  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(() => {
    vi.clearAllMocks();
    models.models.set([]);
  });

  afterEach(() => vi.restoreAllMocks());

  function setup() {
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({
      imports: [AdminCatalogComponent],
      providers: [
        {provide: TranslocoService, useValue: {translate: vi.fn((key: string) => key)}},
        {provide: AdminModelsService, useValue: models},
        {provide: AdminProvidersService, useValue: providers},
        {provide: AdminUsersService, useValue: users},
        {provide: ApiService, useValue: api},
        {provide: AdminModelsCoordinatorService, useValue: {discoverEndpoint$: new Subject<string>()}},
      ],
    });
    TestBed.overrideComponent(AdminCatalogComponent, {
      set: {imports: [TestTranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]},
    });
    const fixture = TestBed.createComponent(AdminCatalogComponent);
    fixture.detectChanges();
    return fixture;
  }

  it('shows the indicator on a chat row and not on an embedding-only row', () => {
    models.models.set([
      row(),
      row({id: 'row-2', model_id: 'te3', capabilities: ['embedding']}),
      row({id: 'row-3', model_id: 'gpt-r', access: 'restricted', access_count: 3}),
    ]);
    const fixture = setup();
    const cells = (fixture.nativeElement as HTMLElement).querySelectorAll('[data-testid="access-cell"]');
    expect(cells.length).toBe(2);
    expect(cells[0].textContent?.trim()).toBe('admin.catalog.access.everyoneShort');
    expect(cells[1].classList.contains('restricted')).toBe(true);
    expect(fixture.componentInstance.accessLabel(row({access: 'restricted', access_count: 3}))).toBe(
      'admin.catalog.access.restrictedCount',
    );
  });

  it('opens on the stored flag and list, loading users and projects only then', () => {
    const fixture = setup();
    expect(users.loadUsers).not.toHaveBeenCalled();
    const component = fixture.componentInstance;
    component.openAccess(row());
    expect(models.getModelAccess).toHaveBeenCalledWith('row-1');
    expect(users.loadUsers).toHaveBeenCalled();
    expect(api.getProjects).toHaveBeenCalledTimes(1);
    expect(component.accessMode()).toBe('restricted');
    expect(component.accessUsers()).toEqual(['u-gone']);
    expect(component.accessProjects()).toEqual(['p-1']);
    expect(component.accessUserOptions().map((o) => o.value)).toEqual(['u-1', 'u-gone']);
    expect(component.accessProjectOptions().map((o) => o.value)).toEqual(['p-2', 'p-1']);

    component.closeAccess();
    component.openAccess(row());
    expect(api.getProjects).toHaveBeenCalledTimes(1);
  });

  it('writes nothing while the admin edits; Save sends the flag and the whole list once', () => {
    const fixture = setup();
    const component = fixture.componentInstance;
    component.openAccess(row());
    component.accessUsers.set(['u-gone', 'u-1']);
    component.setAccessMode('everyone');
    expect(models.setModelAccess).not.toHaveBeenCalled();

    component.saveAccess();
    expect(models.setModelAccess).toHaveBeenCalledExactlyOnceWith('row-1', {
      access: 'everyone',
      user_ids: ['u-gone', 'u-1'],
      project_ids: ['p-1'],
    });
    expect(component.accessRow()).toBeNull();
  });

  it("keeps the dialog open with the server's refusal", () => {
    models.setModelAccess.mockReturnValueOnce(
      throwError(() => ({
        status: 409,
        error: {
          detail: {
            code: 'model.default_pinned',
            message: "'gpt-6-sol' is the system default for chat; a restricted model can't be a system default.",
            kinds: ['chat'],
          },
        },
      })) as never,
    );
    const fixture = setup();
    const component = fixture.componentInstance;
    component.openAccess(row());
    component.saveAccess();
    expect(component.accessRow()?.id).toBe('row-1');
    expect(component.accessSaving()).toBe(false);
    expect(component.accessError()).toBe(
      "'gpt-6-sol' is the system default for chat; a restricted model can't be a system default.",
    );
    fixture.detectChanges();
    expect(
      (fixture.nativeElement as HTMLElement).querySelector('[data-testid="access-error"]')?.textContent,
    ).toContain('system default for chat');
  });

  it('shows a 400 string refusal too', () => {
    models.setModelAccess.mockReturnValueOnce(
      throwError(() => ({status: 400, error: {detail: 'Unknown user id(s): u-gone'}})) as never,
    );
    const component = setup().componentInstance;
    component.openAccess(row());
    component.saveAccess();
    expect(component.accessError()).toBe('Unknown user id(s): u-gone');
  });

  it('warns in the dialog when an open row serves the same upstream model', () => {
    const restricted = row({id: 'row-1', model_id: 'claude-opus-anthropic', served_model_id: 'claude-opus', access: 'restricted'});
    models.models.set([restricted, row({id: 'row-2', model_id: 'claude-opus', display_label: 'Opus'})]);
    const fixture = setup();
    fixture.componentInstance.openAccess(restricted);
    fixture.detectChanges();
    expect(
      (fixture.nativeElement as HTMLElement).querySelector('[data-testid="access-twin-warning"]'),
    ).not.toBeNull();
    fixture.componentInstance.setAccessMode('everyone');
    fixture.detectChanges();
    expect(
      (fixture.nativeElement as HTMLElement).querySelector('[data-testid="access-twin-warning"]'),
    ).toBeNull();
  });

  it('says the access list is lost when a restricted row is deleted', () => {
    const confirmSpy = vi.spyOn(window, 'confirm').mockReturnValue(false);
    const component = setup().componentInstance;
    component.deleteRow(row({access: 'restricted', access_count: 2}));
    expect(confirmSpy).toHaveBeenLastCalledWith('admin.catalog.access.deleteConfirmRestricted');
    component.deleteRow(row());
    expect(confirmSpy).toHaveBeenLastCalledWith('admin.catalog.deleteConfirm');
    expect(models.deleteModel).not.toHaveBeenCalled();
  });
});
