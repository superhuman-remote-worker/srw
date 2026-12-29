import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import {of, Subject} from 'rxjs';
import {AdminModelsService} from '../../../core/services/admin-models.service';
import {AdminProvidersService} from '../../../core/services/admin-providers.service';
import {AdminModelsCoordinatorService} from '../models/admin-models-coordinator.service';
import {AdminCatalogComponent} from './admin-catalog.component';
import {
  CatalogModel,
  ImportableDiscoveryResult,
  LlmEndpoint,
  SubscriptionDiscoveredModel,
} from '../../../core/models/api.model';
import en from '../../../../assets/i18n/en.json';

const ELEVENLABS: LlmEndpoint = {
  id: 'ep-eleven',
  label: 'ElevenLabs',
  base_url: 'https://api.elevenlabs.io',
  key_prefix: null,
  transport_kind: null,
  service_adapter: 'elevenlabs',
  discoverable: true,
  created_at: null,
  updated_at: null,
  models: [],
};

const READ_ALOUD_ROW = {
  id: 'row-1',
  provider_kind: 'endpoint',
  provider_ref: 'ep-eleven',
  model_id: 'eleven_multilingual_v2',
  display_label: 'ElevenLabs Multilingual v2',
  capabilities: ['tts'],
  family: 'elevenlabs',
  params_json: {provider: 'elevenlabs', voice: 'of-the-admin'},
  enabled: true,
} as unknown as CatalogModel;

function found(id: string, overrides: Partial<SubscriptionDiscoveredModel> = {}): SubscriptionDiscoveredModel {
  return {
    id,
    display_label: `Label of ${id}`,
    owned_by: null,
    sources: [],
    providers: [],
    account_ids: [],
    client_protocol: null,
    context_window: null,
    max_output_tokens: null,
    family: 'elevenlabs',
    capability_hints: ['tts'],
    support: 'supported',
    support_reason: null,
    registered: false,
    catalog_id: null,
    routing_drift: false,
    params: {provider: 'elevenlabs', voice: 'the-usual-voice-81'},
    ...overrides,
  };
}

const SCRIBE = found('scribe_v3', {
  capability_hints: ['whisper'],
  params: {provider: 'elevenlabs', live_voice: {only: true}},
});
const TURBO = found('eleven_v4_turbo');
const PREVIEW = found('eleven_v5_preview', {
  support: 'needs_review',
  support_reason: 'ElevenLabs gives access to this model on request',
});

function answer(models: SubscriptionDiscoveredModel[]): ImportableDiscoveryResult {
  return {
    subscription: false,
    importable: true,
    ok: true,
    status: 200,
    error: null,
    probe_url: 'https://api.elevenlabs.io/v1/models',
    models,
  };
}

const models = {
  models: signal([READ_ALOUD_ROW]),
  families: signal(['default', 'elevenlabs']),
  familyDefaults: signal<Record<string, number>>({}),
  loading: signal(false),
  loadModels: vi.fn(),
  loadFamilies: vi.fn(),
  detectFamily: vi.fn(() => of({family: 'default', source: 'fallback'})),
  createModel: vi.fn(() => of({} as never)),
};

function setup() {
  const providers = {
    systemApiKeys: signal([]),
    systemEndpoints: signal([ELEVENLABS]),
    subscriptionAvailability: signal(null),
    loadSystemApiKeys: vi.fn(),
    loadSystemEndpoints: vi.fn(),
    loadSubscriptionAvailability: vi.fn(),
    discoverSystemEndpointModels: vi.fn(() =>
      of(answer([found('eleven_multilingual_v2', {registered: true}), TURBO, SCRIBE, PREVIEW])),
    ),
    importSubscriptionModels: vi.fn(() => of({created: ['scribe_v3'], skipped: [], rejected: []})),
  };
  const coordinator = {discoverEndpoint$: new Subject<string>()};
  TestBed.resetTestingModule();
  TestBed.configureTestingModule({
    imports: [
      AdminCatalogComponent,
      TranslocoTestingModule.forRoot({langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}}),
    ],
    providers: [
      {provide: AdminModelsService, useValue: models},
      {provide: AdminProvidersService, useValue: providers},
      {provide: AdminModelsCoordinatorService, useValue: coordinator},
    ],
  });
  TestBed.overrideComponent(AdminCatalogComponent, {
    set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]},
  });
  TestBed.inject(TranslocoService).setTranslation(en, 'en');
  const fixture = TestBed.createComponent(AdminCatalogComponent);
  fixture.detectChanges();
  const component = fixture.componentInstance;
  const pane = () => fixture.nativeElement.querySelector('.discover-pane') as HTMLElement;
  const rows = () =>
    Array.from(pane().querySelectorAll('.subs-model-row')).map((row) =>
      (row.textContent ?? '').replace(/\s+/g, ' ').trim(),
    );
  return {fixture, component, providers, coordinator, pane, rows};
}

describe('AdminCatalogComponent — Discover on ElevenLabs', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(() => {
    vi.clearAllMocks();
  });

  function discovered() {
    const page = setup();
    page.coordinator.discoverEndpoint$.next('ep-eleven');
    page.fixture.detectChanges();
    return page;
  }

  it('asks an endpoint whose rows name the adapter, and lists its models', () => {
    const {providers, pane, rows} = discovered();

    expect(providers.discoverSystemEndpointModels).toHaveBeenCalledWith('ep-eleven');
    expect(pane().textContent).not.toContain('there is no model list to discover');
    expect(rows()).toHaveLength(4);
  });

  it('says what each model is for, and nothing that belongs to the proxy', () => {
    const {pane, rows} = discovered();
    const row = (id: string) => rows().find((text) => text.startsWith(id))!;

    expect(row('scribe_v3')).toContain('recognises speech');
    expect(row('scribe_v3')).toContain('only for voices');
    expect(row('eleven_v4_turbo')).toContain('speaks');
    expect(row('eleven_v4_turbo')).not.toContain('only for voices');
    expect(row('eleven_v5_preview')).toContain('on request at ElevenLabs');
    expect(row('eleven_multilingual_v2')).toContain('registered');
    for (const words of ['source unknown', 'Cap context window', 'Source attribution', 'needs review']) {
      expect(pane().textContent).not.toContain(words);
    }
  });

  it('adds all with one click, or those that are ticked', () => {
    const {component, providers} = discovered();
    component.importCapText.set('200k');

    component.addAllSupportedModels();
    // The box for the cap is not shown here, so what stands in it does not count.
    expect(providers.importSubscriptionModels).toHaveBeenLastCalledWith('ep-eleven', undefined, false, null);

    component.toggleSelection(PREVIEW, true);
    component.addSelectedModels();
    expect(providers.importSubscriptionModels).toHaveBeenLastCalledWith(
      'ep-eleven', ['eleven_v5_preview'], true, null,
    );
    expect(component.importResult()?.created).toEqual(['scribe_v3']);
  });

  it('keeps the mark and the format of a model that is added through the form', () => {
    const {component} = discovered();

    component.applySubscriptionModel(SCRIBE);
    component.submit();

    expect(models.createModel).toHaveBeenLastCalledWith(
      expect.objectContaining({
        model_id: 'scribe_v3',
        capabilities: ['whisper'],
        family: 'elevenlabs',
        params_json: {provider: 'elevenlabs', live_voice: {only: true}},
      }),
    );
  });

  it('takes the voice of the form for a model that speaks', () => {
    const {component} = discovered();

    component.applySubscriptionModel(TURBO);
    expect(component.formVoice()).toBe('the-usual-voice-81');
    component.formVoice.set('another-voice-82');
    component.submit();

    expect(models.createModel).toHaveBeenLastCalledWith(
      expect.objectContaining({params_json: {provider: 'elevenlabs', voice: 'another-voice-82'}}),
    );
  });
});
