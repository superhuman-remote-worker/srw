import {CUSTOM_ELEMENTS_SCHEMA, Pipe, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoService} from '@jsverse/transloco';
import {By} from '@angular/platform-browser';
import {afterEach, beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import {of, Subject, throwError} from 'rxjs';
import {AdminModelsService} from '../../../core/services/admin-models.service';
import {AdminProvidersService} from '../../../core/services/admin-providers.service';
import {AdminModelsCoordinatorService} from '../models/admin-models-coordinator.service';
import {
  AdminCatalogComponent,
  CatalogEditDraft,
  catalogEditPatch,
  toggledCapabilities,
} from './admin-catalog.component';
import {CatalogModel} from '../../../core/models/api.model';
import {EmbeddingFieldsComponent} from './embedding-fields.component';

/**
 * Admin → Models: the Edit dialog. A row's label, served model id,
 * capabilities, family, context window and TTS voice can be changed after the
 * row was added; the model ID and provider cannot (sessions, jobs and
 * defaults name the model by its ID). Save sends only what changed, and
 * nothing for an untouched dialog.
 */

function row(overrides: Partial<CatalogModel> = {}): CatalogModel {
  return {
    id: 'row-1',
    provider_kind: 'system',
    provider_ref: 'anthropic',
    model_id: 'claude-sonnet-5-5-api',
    served_model_id: null,
    display_label: 'claude-sonnet-5-5-api',
    capabilities: ['chat', 'auxiliary', 'vision'],
    family: 'claude-sonnet-5',
    context_window: null,
    resolved_context_window: 393_216,
    context_window_source: 'family_default',
    reasoning_level: null,
    params_json: null,
    enabled: true,
    seeded_from: null,
    notes: null,
    created_at: null,
    updated_at: null,
    client_protocol: null,
    color: null,
    maker: 'anthropic',
    default_color: 'copper',
    ...overrides,
  };
}

function draftOf(m: CatalogModel, overrides: Partial<CatalogEditDraft> = {}): CatalogEditDraft {
  return {
    displayLabel: m.display_label,
    servedModelId: m.served_model_id ?? '',
    capabilities: [...(m.capabilities ?? [])],
    family: m.family,
    contextWindow: m.context_window,
    voice: typeof m.params_json?.['voice'] === 'string' ? (m.params_json['voice'] as string) : '',
    requestFields: '',
    ...overrides,
  };
}

const models = {
  models: signal<CatalogModel[]>([]),
  families: signal(['default', 'claude-opus-5-5']),
  familyDefaults: signal<Record<string, number>>({'claude-opus-5-5': 524_288}),
  loading: signal(false),
  loadModels: vi.fn(),
  loadFamilies: vi.fn(),
  detectFamily: vi.fn(() => of({family: 'default', source: 'fallback'})),
  createModel: vi.fn(() => of({} as never)),
  updateModel: vi.fn(() => of({} as never)),
  deleteModel: vi.fn(() => of({warning: null})),
  testModel: vi.fn(() => of({})),
};

const providers = {
  systemApiKeys: signal([{provider: 'anthropic'}]),
  systemEndpoints: signal([]),
  subscriptionAvailability: signal(null),
  loadSystemApiKeys: vi.fn(),
  loadSystemEndpoints: vi.fn(),
  loadSubscriptionAvailability: vi.fn(),
  discoverSystemEndpointModels: vi.fn(),
  importSubscriptionModels: vi.fn(),
};

@Pipe({name: 'transloco', standalone: true})
class TestTranslocoPipe {
  transform(key: string): string {
    return key;
  }
}

function translate(key: string, params?: Record<string, unknown>): string {
  return params ? `${key} ${JSON.stringify(params)}` : key;
}

function setup() {
  TestBed.resetTestingModule();
  TestBed.configureTestingModule({
    imports: [AdminCatalogComponent, EmbeddingFieldsComponent],
    providers: [
      {provide: TranslocoService, useValue: {translate: vi.fn(translate)}},
      {provide: AdminModelsService, useValue: models},
      {provide: AdminProvidersService, useValue: providers},
      {provide: AdminModelsCoordinatorService, useValue: {discoverEndpoint$: new Subject<string>()}},
    ],
  });
  TestBed.overrideComponent(AdminCatalogComponent, {
    set: {imports: [TestTranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]},
  });
  TestBed.overrideComponent(EmbeddingFieldsComponent, {
    set: {imports: [TestTranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]},
  });
  const fixture = TestBed.createComponent(AdminCatalogComponent);
  fixture.detectChanges();
  return fixture;
}

describe('AdminCatalogComponent — edit a row', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(() => {
    vi.clearAllMocks();
    models.models.set([]);
  });

  afterEach(() => vi.restoreAllMocks());

  it('puts an Edit button on every row, which opens the dialog on that row', () => {
    models.models.set([row(), row({id: 'row-2', model_id: 'tavily', capabilities: ['search']})]);
    const fixture = setup();
    const el = fixture.nativeElement as HTMLElement;
    const buttons = el.querySelectorAll('[data-testid="edit-row"]');
    expect(buttons.length).toBe(2);

    buttons[0].dispatchEvent(new CustomEvent('clicked'));
    fixture.detectChanges();
    expect(fixture.componentInstance.editRow()?.id).toBe('row-1');
    // The model ID and provider are shown, not offered as fields.
    expect(el.querySelector('[data-testid="edit-identity"]')?.textContent).toContain('claude-sonnet-5-5-api');
    expect(el.querySelector('[data-testid="edit-identity"]')?.textContent).toContain('anthropic');
    expect(el.querySelector('[data-testid="edit-label"]')).not.toBeNull();
    expect(el.querySelector('[data-testid="edit-served"]')).not.toBeNull();
    expect(el.querySelector('[data-testid="edit-family"]')).not.toBeNull();
    expect(el.querySelector('[data-testid="edit-context"]')).not.toBeNull();
    expect(el.querySelector('[data-testid="edit-voice"]')).toBeNull();
    // Only the capabilities an edit may change are checkboxes.
    const boxes = Array.from(el.querySelectorAll('[data-testid="edit-caps"] app-checkbox'));
    expect(boxes.map((b) => (b as unknown as {ariaLabel: string}).ariaLabel))
      .toEqual(['chat', 'auxiliary', 'embedding', 'vision', 'whisper', 'tts', 'rerank', 'admin.catalog.embedding.role']);
  });

  it('pairs picture search only with embedding and saves the measured length and unrelated settings', () => {
    const component = setup().componentInstance;
    component.toggleFormCapability('media_embedding', true);
    expect(component.formCapabilities()).toEqual(['media_embedding']);
    component.toggleFormCapability('embedding', true);
    expect(component.formCapabilities()).toEqual(['embedding', 'media_embedding']);
    expect(toggledCapabilities(component.formCapabilities(), 'vision', true)).toEqual(['embedding', 'vision']);
    component.formProviderKey.set('system:openai');
    component.formModelId.set('squares');
    component.formEmbedding.set({recipe: 'gemma', min_score: 0});
    component.submit();
    expect(models.createModel).toHaveBeenCalledWith(expect.objectContaining({
      params_json: {embedding: {api: 'content', recipe: 'gemma', min_score: 0}},
    }));
    component.openEdit(row({capabilities: ['media_embedding'], params_json: {
      pricing_id: 'p', embedding: {api: 'content', dimensions: 48, min_score: 0.4},
    }}));
    component.editEmbedding.update(s => ({...s, min_score: null}));
    component.saveEdit();
    expect(models.updateModel).toHaveBeenCalledWith('row-1', {params_json: {
      pricing_id: 'p', embedding: {api: 'content', dimensions: 48, min_score: null},
    }});
  });

  it.each(['embedding', 'media_embedding'] as const)('edits the request format and instructions for %s', capability => {
    const component = setup().componentInstance;
    component.openEdit(row({capabilities: [capability], params_json: {embedding: {dimensions: 48}}}));
    const fixture = TestBed.createComponent(EmbeddingFieldsComponent);
    Object.assign(fixture.componentInstance, {
      prefix: signal('edit'), settings: component.editEmbedding, pictures: signal(capability === 'media_embedding'),
    });
    fixture.detectChanges();
    for (const [field, value] of [['api', 'messages'], ['recipe', 'qwen3-vl']]) {
      const select = fixture.debugElement.queryAll(By.css('app-select')).find(s => s.nativeElement.inputId === 'edit-' + field)!;
      expect(select.nativeElement.disabled).toBe(false);
      expect(select.nativeElement.querySelector('option[value="' + value + '"]')).toBeTruthy();
      select.triggerEventHandler('changed', value);
      fixture.detectChanges();
      expect(select.nativeElement.value).toBe(value);
    }
    component.saveEdit();
    expect(models.updateModel).toHaveBeenCalledWith('row-1', {params_json: {
      embedding: {api: 'messages', recipe: 'qwen3-vl', dimensions: 48},
    }});
  });

  it('shows a search row its capabilities as badges and offers no served model id', () => {
    models.models.set([row({id: 'row-2', model_id: 'tavily', capabilities: ['search', 'fetch']})]);
    const fixture = setup();
    const el = fixture.nativeElement as HTMLElement;
    fixture.componentInstance.openEdit(models.models()[0]);
    fixture.detectChanges();
    expect(el.querySelector('[data-testid="edit-caps"]')).toBeNull();
    const badges = el.querySelectorAll('[data-testid="edit-caps-fixed"] app-badge');
    expect(Array.from(badges).map((b) => b.textContent?.trim())).toEqual(['search', 'fetch']);
    expect(el.querySelector('[data-testid="edit-served"]')).toBeNull();
    expect(el.querySelector('[data-testid="edit-family"]')).toBeNull();
  });

  it('opens on the stored values, the explicit window as the exact count', () => {
    const component = setup().componentInstance;
    component.openEdit(row({
      display_label: 'Sonnet 5.5',
      served_model_id: 'claude-sonnet-5-5',
      context_window: 128_000,
      family: 'claude-opus-5-5',
    }));
    expect(component.editLabel()).toBe('Sonnet 5.5');
    expect(component.editServedModelId()).toBe('claude-sonnet-5-5');
    expect(component.editCapabilities()).toEqual(['chat', 'auxiliary', 'vision']);
    expect(component.editFamily()).toBe('claude-opus-5-5');
    // "128k" would read back as 131072.
    expect(component.editContextText()).toBe('128000');
    expect(component.editContextWindow()).toBe(128_000);
  });

  it("offers the row's own family even when the family list lacks it", () => {
    const component = setup().componentInstance;
    component.openEdit(row({family: 'claude-sonnet-5'}));
    expect(component.editFamilyOptions()).toEqual(['claude-sonnet-5', 'default', 'claude-opus-5-5']);
    component.openEdit(row({family: 'claude-opus-5-5'}));
    expect(component.editFamilyOptions()).toEqual(['default', 'claude-opus-5-5']);
  });

  it('sends nothing for an untouched dialog and closes it', () => {
    const component = setup().componentInstance;
    component.openEdit(row({context_window: 262_144, served_model_id: 'claude-sonnet-5-5'}));
    component.saveEdit();
    expect(models.updateModel).not.toHaveBeenCalled();
    expect(component.editRow()).toBeNull();
  });

  it('sends only the changed fields', () => {
    const component = setup().componentInstance;
    component.openEdit(row());
    component.editLabel.set('Claude Sonnet 5.5');
    component.editServedModelId.set(' claude-sonnet-5-5 ');
    component.editContextText.set('256k');
    component.saveEdit();
    expect(models.updateModel).toHaveBeenCalledExactlyOnceWith('row-1', {
      display_label: 'Claude Sonnet 5.5',
      served_model_id: 'claude-sonnet-5-5',
      context_window: 262_144,
    });
    expect(component.editRow()).toBeNull();
  });

  it('clears a served model id and an explicit window back to null', () => {
    const component = setup().componentInstance;
    component.openEdit(row({served_model_id: 'claude-sonnet-5-5', context_window: 131_072}));
    component.editServedModelId.set('');
    component.pickEditContextWindow('');
    component.saveEdit();
    expect(models.updateModel).toHaveBeenCalledExactlyOnceWith('row-1', {
      served_model_id: null,
      context_window: null,
    });
  });

  it('refuses an unreadable context window and keeps the dialog open', () => {
    const component = setup().componentInstance;
    component.openEdit(row());
    component.editContextText.set('lots');
    expect(component.editContextInvalid()).toBe(true);
    component.saveEdit();
    expect(models.updateModel).not.toHaveBeenCalled();
    expect(component.editError()).toBe('admin.catalog.edit.invalidContextWindow');
    expect(component.editRow()?.id).toBe('row-1');
  });

  it('toggles capabilities, refuses none, and sends them in catalog order', () => {
    const component = setup().componentInstance;
    component.openEdit(row({capabilities: ['chat']}));
    component.toggleEditCapability('chat', false);
    component.saveEdit();
    expect(models.updateModel).not.toHaveBeenCalled();
    expect(component.editError()).toBe('admin.catalog.edit.noCapability');

    component.toggleEditCapability('vision', true);
    component.toggleEditCapability('chat', true);
    component.saveEdit();
    expect(models.updateModel).toHaveBeenCalledExactlyOnceWith('row-1', {capabilities: ['chat', 'vision']});
  });

  it('does not add or remove search, fetch, live voice or image generation', () => {
    const component = setup().componentInstance;
    component.openEdit(row());
    for (const c of ['search', 'fetch', 'live_voice', 'image_generation'] as const) {
      expect(component.editCapabilityLocked(c)).toBe(true);
      component.toggleEditCapability(c, true);
    }
    expect(component.editCapabilities()).toEqual(['chat', 'auxiliary', 'vision']);
    expect(component.editCapabilityLocked('tts')).toBe(false);

    // A search row keeps all of its capabilities, and has no family or window.
    component.openEdit(row({id: 'row-2', model_id: 'tavily', capabilities: ['search', 'fetch'], params_json: {provider: 'tavily', ops: ['search', 'extract']}}));
    expect(component.editCapabilityLocked('chat')).toBe(true);
    component.toggleEditCapability('fetch', false);
    expect(component.editCapabilities()).toEqual(['search', 'fetch']);
    expect(component.editTakesFamily()).toBe(false);
    component.editLabel.set('Tavily');
    component.saveEdit();
    expect(models.updateModel).toHaveBeenCalledExactlyOnceWith('row-2', {display_label: 'Tavily'});
  });

  it("merges a TTS voice into the row's params, keeping its other keys", () => {
    const component = setup().componentInstance;
    const tts = row({
      model_id: 'kokoro',
      capabilities: ['tts'],
      params_json: {voice: 'af_heart', pricing_id: ''},
    });
    component.openEdit(tts);
    expect(component.editTakesVoice()).toBe(true);
    expect(component.editVoice()).toBe('af_heart');
    component.editVoice.set('bf_emma');
    component.saveEdit();
    expect(models.updateModel).toHaveBeenCalledExactlyOnceWith('row-1', {
      params_json: {voice: 'bf_emma', pricing_id: ''},
    });

    models.updateModel.mockClear();
    component.openEdit(tts);
    component.editVoice.set('  ');
    component.saveEdit();
    expect(models.updateModel).toHaveBeenCalledExactlyOnceWith('row-1', {params_json: {pricing_id: ''}});
  });

  it('asks the Helm question for a Helm-managed row, and sends nothing on No', () => {
    const confirmSpy = vi.spyOn(window, 'confirm').mockReturnValue(false);
    const component = setup().componentInstance;
    const managed = row({managed_by_helm: true, source: 'helm'});
    component.openEdit(managed);
    // An untouched dialog asks nothing.
    component.saveEdit();
    expect(confirmSpy).not.toHaveBeenCalled();

    component.openEdit(managed);
    component.editLabel.set('Sonnet');
    component.saveEdit();
    expect(confirmSpy).toHaveBeenCalledTimes(1);
    expect(models.updateModel).not.toHaveBeenCalled();
    expect(component.editRow()?.id).toBe('row-1');
  });

  it("keeps the dialog open with the server's refusal", () => {
    models.updateModel.mockReturnValueOnce(
      throwError(() => ({status: 400, error: {detail: 'The model id must extend the served model id.'}})) as never,
    );
    const component = setup().componentInstance;
    component.openEdit(row());
    component.editServedModelId.set('gpt-6');
    component.saveEdit();
    expect(component.editRow()?.id).toBe('row-1');
    expect(component.editSaving()).toBe(false);
    expect(component.editError()).toBe('The model id must extend the served model id.');
  });
});

describe('catalogEditPatch', () => {
  it('is null when nothing changed', () => {
    const m = row({context_window: 131_072, served_model_id: 'claude-sonnet-5-5'});
    expect(catalogEditPatch(m, draftOf(m))).toBeNull();
    // Capabilities in another order are the same set.
    expect(catalogEditPatch(m, draftOf(m, {capabilities: ['vision', 'chat', 'auxiliary']}))).toBeNull();
  });

  it('falls back to the model ID for an empty label', () => {
    const m = row({display_label: 'Sonnet'});
    expect(catalogEditPatch(m, draftOf(m, {displayLabel: '  '}))).toEqual({
      display_label: 'claude-sonnet-5-5-api',
    });
  });

  it('leaves family and window alone on a search row', () => {
    const m = row({capabilities: ['search'], family: 'default'});
    expect(catalogEditPatch(m, draftOf(m, {family: 'claude-opus-5-5', contextWindow: 1000}))).toBeNull();
  });
});

describe('toggledCapabilities', () => {
  it('keeps catalog order and makes live voice and image generation exclusive', () => {
    expect(toggledCapabilities(['vision'], 'chat', true)).toEqual(['chat', 'vision']);
    expect(toggledCapabilities(['chat', 'vision'], 'chat', false)).toEqual(['vision']);
    expect(toggledCapabilities(['chat', 'vision'], 'live_voice', true)).toEqual(['live_voice']);
    expect(toggledCapabilities(['image_generation'], 'chat', true)).toEqual(['chat']);
  });
});
