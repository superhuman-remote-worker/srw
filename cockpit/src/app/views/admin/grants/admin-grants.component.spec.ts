import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {FormsModule} from '@angular/forms';
import {TestBed} from '@angular/core/testing';
import {provideRouter, RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {afterEach, beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import {of, throwError} from 'rxjs';
import de from '../../../../assets/i18n/de-DE.json';
import en from '../../../../assets/i18n/en.json';
import {AdminGrantsService} from '../../../core/services/admin-grants.service';
import {AdminModelsService} from '../../../core/services/admin-models.service';
import {AdminProvidersService} from '../../../core/services/admin-providers.service';
import {AdminUsersService} from '../../../core/services/admin-users.service';
import {ApiService} from '../../../core/services/api.service';
import {CatalogModel, Grant, GrantCatalog} from '../../../core/models/api.model';
import {AdminGrantsComponent, appliedGrant, modelSelectionOptions} from './admin-grants.component';

/**
 * The model_selection editor (restricted_models.md, WP6): a multi-select over
 * the full catalog that writes only on Save. The comma-separated text field it
 * replaces wrote on every blur from one page-wide draft, so focusing and
 * leaving it deleted the list, and a draft typed for one scope landed on the
 * next.
 */

function model(model_id: string, over: Partial<CatalogModel> = {}): CatalogModel {
  return {
    id: `row-${model_id}`,
    provider_kind: 'system',
    provider_ref: 'openai',
    model_id,
    display_label: model_id.toUpperCase(),
    capabilities: ['chat'],
    enabled: true,
    ...over,
  } as CatalogModel;
}

const CATALOG: GrantCatalog = {
  model_selection: {
    type: 'list',
    default: null,
    restrict_only: true,
    description: 'No setting allows every model; an empty list allows none.',
  },
} as GrantCatalog;

function grant(value: unknown): Grant {
  return {key: 'model_selection', value_json: value, granted_by: null, updated_at: '2026-11-29T00:00:00Z'};
}

describe('modelSelectionOptions', () => {
  it('labels every catalog row, disabled ones too, and marks ids it no longer holds', () => {
    const options = modelSelectionOptions(
      [
        model('gpt-a'),
        model('local-b', {provider_kind: 'endpoint', provider_ref: 'ep-1', display_label: 'Local B', enabled: false}),
      ],
      [{id: 'ep-1', label: 'vLLM box'}],
      ['gpt-a', 'gone-model'],
      (id) => `${id} — no longer in the catalog`,
    );
    expect(options).toEqual([
      {value: 'gpt-a', label: 'GPT-A · gpt-a · openai'},
      {value: 'local-b', label: 'Local B · local-b · vLLM box'},
      {value: 'gone-model', label: 'gone-model — no longer in the catalog'},
    ]);
  });
});

describe('AdminGrantsComponent model_selection', () => {
  const grants = signal<Grant[]>([]);
  const svc = {
    grants,
    globalGrants: signal<Grant[] | null>([]),
    catalog: signal<GrantCatalog>(CATALOG),
    load: vi.fn(),
    setGrant: vi.fn(() => of({})),
    deleteGrant: vi.fn(() => of({})),
  };
  const users = {
    users: signal([
      {id: 'u-1', display_name: 'Ada', email: 'ada@example.test', is_admin: false},
      {id: 'u-2', display_name: 'Bo', email: 'bo@example.test', is_admin: false},
    ]),
    loadUsers: vi.fn(),
  };
  const api = {
    getProjects: vi.fn(() => of([])),
    getExperts: vi.fn(() => of([])),
    getApplicationExpertDefaults: vi.fn(() => of({defaults: {}})),
  };
  const catalogModels = signal<CatalogModel[]>([model('gpt-a'), model('gpt-b')]);

  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(() => {
    vi.clearAllMocks();
    grants.set([]);
    catalogModels.set([model('gpt-a'), model('gpt-b')]);
  });

  afterEach(() => TestBed.resetTestingModule());

  function setup(scopeId = 'u-1') {
    TestBed.configureTestingModule({
      imports: [
        AdminGrantsComponent,
        TranslocoTestingModule.forRoot({
          langs: {en},
          translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
        }),
      ],
      providers: [
        provideRouter([]),
        {provide: AdminGrantsService, useValue: svc},
        {provide: AdminUsersService, useValue: users},
        {provide: ApiService, useValue: api},
        {provide: AdminModelsService, useValue: {models: catalogModels, loadModels: vi.fn()}},
        {provide: AdminProvidersService, useValue: {systemEndpoints: signal([]), loadSystemEndpoints: vi.fn()}},
      ],
    });
    // The primitives stay unknown elements: vitest runs Angular JIT, where a
    // signal input cannot be property-bound (see admin-catalog.pricing.spec.ts),
    // and the sidebar toggle needs the shell.
    TestBed.overrideComponent(AdminGrantsComponent, {
      set: {
        imports: [FormsModule, TranslocoPipe, RouterLink],
        schemas: [CUSTOM_ELEMENTS_SCHEMA],
      },
    });
    const fixture = TestBed.createComponent(AdminGrantsComponent);
    fixture.detectChanges();
    fixture.componentInstance.onScopeId(scopeId);
    fixture.detectChanges();
    return fixture;
  }

  it('renders a multi-select, and focusing and leaving it writes nothing', () => {
    grants.set([grant(['gpt-a'])]);
    const fixture = setup();
    const root = fixture.nativeElement as HTMLElement;
    const cell = root.querySelector('[data-testid="model-selection"]')!;
    expect(cell.querySelector('input')).toBeNull();
    const picker = cell.querySelector('app-multi-select') as HTMLElement & {selected?: string[]};
    expect(picker).not.toBeNull();
    expect(picker.selected).toEqual(['gpt-a']);
    for (const type of ['focus', 'focusin', 'blur', 'focusout']) {
      picker.dispatchEvent(new FocusEvent(type, {bubbles: true}));
    }
    fixture.detectChanges();
    expect(svc.setGrant).not.toHaveBeenCalled();
    expect(svc.deleteGrant).not.toHaveBeenCalled();
    expect(fixture.componentInstance.modelListDirty()).toBe(false);
  });

  it('writes nothing per tick and the whole list once on Save', () => {
    const fixture = setup();
    const component = fixture.componentInstance;
    component.onModelSelection(['gpt-a']);
    component.onModelSelection(['gpt-a', 'gpt-b']);
    expect(svc.setGrant).not.toHaveBeenCalled();
    expect(component.modelListDirty()).toBe(true);

    component.saveModelList();
    expect(svc.setGrant).toHaveBeenCalledExactlyOnceWith('user', 'u-1', 'model_selection', ['gpt-a', 'gpt-b']);
    expect(svc.load).toHaveBeenLastCalledWith('user', 'u-1');
    expect(component.listDraft()).toBeNull();
  });

  it('Save is disabled until the ticks differ from the stored list', () => {
    grants.set([grant(['gpt-a'])]);
    const fixture = setup();
    const save = () =>
      (fixture.nativeElement as HTMLElement).querySelector('[data-testid="model-selection-save"]') as HTMLElement & {
        disabled: boolean;
      };
    expect(save().disabled).toBe(true);
    fixture.componentInstance.onModelSelection(['gpt-a', 'gpt-b']);
    fixture.detectChanges();
    expect(save().disabled).toBe(false);
  });

  it('shows a stored id the catalog no longer holds, and unticking it removes it', () => {
    grants.set([grant(['gpt-a', 'gone-model'])]);
    const fixture = setup();
    const component = fixture.componentInstance;
    const stale = component.modelOptions().find((o) => o.value === 'gone-model');
    expect(stale?.label).toBe('gone-model — no longer in the catalog');
    expect(component.modelSelection()).toEqual(['gpt-a', 'gone-model']);

    component.onModelSelection(['gpt-a']);
    component.saveModelList();
    expect(svc.setGrant).toHaveBeenCalledExactlyOnceWith('user', 'u-1', 'model_selection', ['gpt-a']);
  });

  it('an empty selection saved removes the row, as Allow all models does', () => {
    grants.set([grant(['gpt-a'])]);
    const component = setup().componentInstance;
    component.onModelSelection([]);
    component.saveModelList();
    expect(svc.deleteGrant).toHaveBeenCalledExactlyOnceWith('user', 'u-1', 'model_selection');
    expect(svc.setGrant).not.toHaveBeenCalled();

    svc.deleteGrant.mockClear();
    component.allowAllModels();
    expect(svc.deleteGrant).toHaveBeenCalledExactlyOnceWith('user', 'u-1', 'model_selection');
  });

  it('a scope switch does not carry a draft to the next user', () => {
    const fixture = setup('u-1');
    const component = fixture.componentInstance;
    component.onModelSelection(['gpt-a']);
    expect(component.modelListDirty()).toBe(true);

    component.onScopeId('u-2');
    expect(component.modelListDirty()).toBe(false);
    expect(component.modelSelection()).toEqual([]);
    component.saveModelList();
    expect(svc.setGrant).not.toHaveBeenCalled();
    expect(svc.deleteGrant).not.toHaveBeenCalled();
  });

  it("keeps the draft and shows the server's refusal", () => {
    svc.setGrant.mockReturnValueOnce(
      throwError(() => ({error: {detail: 'model_selection: not in the model catalog: x'}})) as never,
    );
    const fixture = setup();
    const component = fixture.componentInstance;
    component.onModelSelection(['x']);
    component.saveModelList();
    fixture.detectChanges();
    expect(component.modelSelection()).toEqual(['x']);
    expect(component.listSaving()).toBe(false);
    expect((fixture.nativeElement as HTMLElement).querySelector('.banner.err')?.textContent).toContain(
      'not in the model catalog: x',
    );
  });
});

const BOOL_NO = {type: 'bool', default: false, restrict_only: true} as const;
const BOOL_YES = {type: 'bool', default: true, restrict_only: true} as const;
const MODES = {type: 'enum', default: 'full', restrict_only: true, order: ['review', 'partial', 'full']} as const;
const MODELS = {type: 'list', default: null, restrict_only: true} as const;

/** The same rule as the server's `resolve_grants` for one scope below Global. */
describe('appliedGrant', () => {
  it.each([
    // spec, own setting, Global's setting, what applies, where it comes from
    [BOOL_NO, undefined, undefined, false, 'default'],
    [BOOL_YES, undefined, undefined, true, 'default'],
    [BOOL_NO, undefined, true, true, 'global'],
    [BOOL_YES, undefined, false, false, 'global'],
    [BOOL_NO, true, undefined, true, 'here'],
    [BOOL_NO, false, true, false, 'here'],
    [BOOL_NO, true, true, true, 'here'],
    // Global's Deny beats the Allow of a person.
    [BOOL_NO, true, false, false, 'limited'],
    [MODES, undefined, 'review', 'review', 'global'],
    [MODES, 'full', 'review', 'review', 'limited'],
    [MODES, 'review', 'full', 'review', 'here'],
    [MODELS, undefined, undefined, null, 'default'],
    // A stored null is no setting.
    [MODELS, null, ['a'], ['a'], 'global'],
    [MODELS, ['a'], ['a', 'b'], ['a'], 'here'],
    [MODELS, ['a', 'c'], ['a', 'b'], ['a'], 'limited'],
  ])('%#: %o, own %o, Global %o', (spec, own, global, value, source) => {
    expect(appliedGrant(spec as never, own, global)).toEqual({value, source});
  });
});

describe('AdminGrantsComponent: what applies', () => {
  const KEY = 'create_datasources';
  const grants = signal<Grant[]>([]);
  const globalGrants = signal<Grant[] | null>([]);
  const svc = {
    grants,
    globalGrants,
    catalog: signal<GrantCatalog>({
      [KEY]: {...BOOL_NO, description: 'Create connectors.'},
      browser: {...BOOL_YES},
      autonomy_ceiling: {...MODES, order: [...MODES.order]},
      permission_mode: {
        type: 'enum', default: 'autonomous', restrict_only: true, order: ['read_only', 'auto_accept', 'autonomous'],
      },
      model_selection: {...MODELS},
    }),
    load: vi.fn(),
    setGrant: vi.fn(() => of({})),
    deleteGrant: vi.fn(() => of({})),
  };

  const row = (key: string, value: unknown): Grant => ({
    key, value_json: value, granted_by: null, updated_at: '2026-12-30T00:00:00Z',
  });

  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(() => {
    grants.set([]);
    globalGrants.set([]);
  });

  afterEach(() => TestBed.resetTestingModule());

  function setup(scope: 'user' | 'project' | 'global', lang: 'en' | 'de-DE' = 'en') {
    TestBed.configureTestingModule({
      imports: [
        AdminGrantsComponent,
        TranslocoTestingModule.forRoot({
          langs: {en, 'de-DE': de},
          translocoConfig: {availableLangs: ['en', 'de-DE'], defaultLang: lang},
        }),
      ],
      providers: [
        provideRouter([]),
        {provide: AdminGrantsService, useValue: svc},
        {provide: AdminUsersService, useValue: {users: signal([]), loadUsers: vi.fn()}},
        {
          provide: ApiService,
          useValue: {
            getProjects: () => of([]),
            getExperts: () => of([]),
            getApplicationExpertDefaults: () => of({defaults: {}}),
          },
        },
        {provide: AdminModelsService, useValue: {models: signal([]), loadModels: vi.fn()}},
        {provide: AdminProvidersService, useValue: {systemEndpoints: signal([]), loadSystemEndpoints: vi.fn()}},
      ],
    });
    TestBed.overrideComponent(AdminGrantsComponent, {
      set: {imports: [FormsModule, TranslocoPipe, RouterLink], schemas: [CUSTOM_ELEMENTS_SCHEMA]},
    });
    const fixture = TestBed.createComponent(AdminGrantsComponent);
    fixture.componentInstance.onScopeKindChange(scope);
    if (scope !== 'global') fixture.componentInstance.onScopeId('s-1');
    fixture.detectChanges();
    const host = fixture.nativeElement as HTMLElement;
    const text = (el: Element | null | undefined) => el?.textContent?.replace(/\s+/g, ' ').trim() ?? '';
    const line = (key: string) => host.querySelector(`[data-grant="${key}"]`);
    return {
      page: () => text(host),
      applies: (key: string) => text(line(key)?.querySelector('[data-applies]')),
      inherit: (key: string) => text(line(key)?.querySelector('option[value="__inherit__"]')),
      note: (key: string) => text(line(key)?.querySelector('[data-grant-note]')),
    };
  }

  it('a person without a setting has what Global says, not the built-in default', () => {
    globalGrants.set([row(KEY, true), row('autonomy_ceiling', 'review'), row('model_selection', ['a', 'b'])]);
    const view = setup('user');
    expect(view.applies(KEY)).toBe('Applies now: Allow from Global');
    expect(view.inherit(KEY)).toBe('Inherit (Allow, from Global)');
    expect(view.applies('autonomy_ceiling')).toBe('Applies now: review from Global');
    expect(view.applies('model_selection')).toBe('Applies now: Models on the list: 2 from Global');
    expect(view.applies('browser')).toBe('Applies now: Allow built-in default');
    expect(view.inherit('browser')).toBe('Inherit (Allow, built-in default)');
    expect(view.note(KEY)).toBe('');
  });

  it("a person's Allow below Global's Deny shows Deny and says why", () => {
    grants.set([row(KEY, true)]);
    globalGrants.set([row(KEY, false)]);
    const view = setup('user');
    expect(view.applies(KEY)).toBe('Applies now: Deny limited by Global');
    expect(view.note(KEY)).toBe(en.grants.page.deniedByGlobal);
  });

  it('a mode stored under its old name counts as the mode it means', () => {
    globalGrants.set([row('permission_mode', 'supervised')]);
    expect(setup('project').applies('permission_mode')).toBe('Applies now: read_only from Global');
  });

  it('says nothing about a Global setting it could not read', () => {
    globalGrants.set(null);
    grants.set([row('browser', false)]);
    const view = setup('user');
    expect(view.applies(KEY)).toBe('Applies now: —');
    expect(view.applies('browser')).toBe('Applies now: —');
    expect(view.inherit(KEY)).toBe('Inherit');
    expect(view.note(KEY)).toBe('');
  });

  it('at Global, Inherit is the way to allow some people only', () => {
    const view = setup('global');
    expect(view.applies(KEY)).toBe('Applies now: Deny built-in default');
    expect(view.note(KEY)).toBe(en.grants.page.globalInherit);
    // Inherit means everybody there.
    expect(view.note('browser')).toBe('');
  });

  it("at Global, Deny says that it beats every person's Allow", () => {
    grants.set([row(KEY, false), row('browser', false)]);
    const view = setup('global');
    expect(view.applies(KEY)).toBe('Applies now: Deny set here');
    expect(view.note(KEY)).toBe(en.grants.page.globalDenyInstead);
    expect(view.note('browser')).toBe(en.grants.page.globalDeny);
  });

  it('explains it above the table, in both languages', () => {
    expect(setup('user').page()).toContain(en.grants.page.limit);
    TestBed.resetTestingModule();
    const view = setup('user', 'de-DE');
    expect(view.page()).toContain(de.grants.page.limit);
    expect(view.applies(KEY)).toBe('Gilt jetzt: Deny eingebauter Standard');
  });
});
