import {Injector, runInInjectionContext, signal} from '@angular/core';
import {HttpErrorResponse} from '@angular/common/http';
import {ActivatedRoute, Router, convertToParamMap} from '@angular/router';
import {TranslocoService} from '@jsverse/transloco';
import {of, throwError} from 'rxjs';
import {describe, expect, it, vi} from 'vitest';
import fixture from '../../core/models/fixtures/voice-models.json';
import {OwnVoiceEngine, VoiceChoices, VoiceDocument, VoiceItem} from '../../core/models/voice.model';
import {ApiService} from '../../core/services/api.service';
import {ModelService} from '../../core/services/model.service';
import {ViewModeService} from '../../core/services/view-mode.service';
import {UserService} from '../../core/services/user.service';
import {VoicePipelineEditorComponent} from './voice-pipeline-editor.component';

const USER = '0a1b2c3d-0000-4000-8000-000000000001';
const STORED: VoiceDocument = {
  apiVersion: 'srw/v1alpha1', kind: 'Expert',
  metadata: {name: 'front-desk', scope: {kind: 'Account', name: USER}, annotations: {'srw.io/display-name': 'Front desk'}},
  spec: {runtime: {adapter: 'srw/v1', config: {config: {driver: 'live', live: {prompt: 'Speak warmly.', engine: {model: 'gpt-live-1.1'}}}}}},
};
const ITEM: VoiceItem = {resource: STORED, uid: 'u-1', resourceVersion: 7, installationManaged: false, linkedId: 'x-1'};
const USES = [{type: 'automation', id: 'a-1', label: 'Reception'}];
const CHOICES = fixture as unknown as VoiceChoices;
const OWN: OwnVoiceEngine = {
  language: 'en', stt: {model: 'scribe_v3'}, llm: {model: 'gemma-4-12b-it'}, tts: {model: 'kokoro-82m', voice: 'af_heart'},
};
const OWN_ITEM = {resource: {...STORED, spec: {runtime: {adapter: 'srw/v1', config: {config: {driver: 'live' as const, live: {engine: OWN}}}}}}};

function create(opts: {uid?: string; item?: Partial<VoiceItem>; duplicateOf?: VoiceDocument; models?: string[]; loading?: boolean; choices?: VoiceChoices | null; warnings?: string[]; shared?: boolean; admin?: boolean; asUser?: boolean; owner?: string} = {}) {
  const api = {
    getProjects: vi.fn().mockReturnValue(of([{id: 'p-1', name: 'Hotel', user_role: 'editor'}])),
    getResource: vi.fn().mockReturnValue(of({...ITEM, ...opts.item})),
    getVoiceDetails: vi.fn().mockReturnValue(of({uses: USES, warnings: opts.warnings ?? [], shared: !!opts.shared, owner: opts.owner ?? USER, live: null})),
    getVoiceChoices: vi.fn().mockReturnValue(opts.choices === null ? throwError(() => new Error('down')) : of(opts.choices ?? CHOICES)),
    applyManifest: vi.fn().mockReturnValue(of({resources: [{uid: 'u-1', resourceVersion: 8, changed: true}]})),
  };
  const router = {
    navigate: vi.fn().mockResolvedValue(true),
    getCurrentNavigation: () => (opts.duplicateOf ? {extras: {state: {duplicateOf: opts.duplicateOf}}} : null),
  };
  const models = {
    load: vi.fn(), loading: signal(!!opts.loading),
    liveVoiceModels: signal((opts.models ?? ['gpt-live-1.1', 'cascade-gpu', 'cascade-cpu']).map((id) => ({id, label: id, configured: true}))),
  };
  const injector = Injector.create({providers: [
    {provide: ApiService, useValue: api},
    {provide: ModelService, useValue: models},
    {provide: Router, useValue: router},
    {provide: ActivatedRoute, useValue: {snapshot: {paramMap: convertToParamMap(opts.uid ? {uid: opts.uid} : {})}}},
    {provide: UserService, useValue: {currentUser: signal({id: USER, is_admin: !!opts.admin}), currentUserId: signal(USER)}},
    {provide: ViewModeService, useValue: {effectiveMode: signal(opts.asUser ? 'me' : 'all')}},
    {provide: TranslocoService, useValue: {
      getActiveLang: () => 'en',
      translate: (key: string, args?: object) => key + (args ? `:${Object.values(args).join('/')}` : ''),
    }},
  ]});
  const c = runInInjectionContext(injector, () => new VoicePipelineEditorComponent());
  c.ngOnInit();
  const refuse = (status: number, detail: unknown) =>
    api.applyManifest.mockReturnValue(throwError(() => new HttpErrorResponse({status, error: {detail}})));
  const inner = c as unknown as {
    missing(k: string): boolean; warnings(): string[]; room(): string; setScope(key: string): void;
    sharing(): string | null; sharingChanged(change: {shared: boolean; version: number | null}): void;
  };
  return {c, api, router, refuse, inner, missing: (kind: 'pipeline' | 'gpt-live') => inner.missing(kind)};
}

describe('VoicePipelineEditorComponent', () => {
  it('asks first what the voice is based on, and offers only what is there', () => {
    const {c, missing} = create({models: ['gpt-live-1.1']});
    expect(c.value().kind).toBeNull();
    expect(missing('pipeline')).toBe(true);
    expect(missing('gpt-live')).toBe(false);
    c.choose('gpt-live');
    expect(c.value()).toMatchObject({kind: 'gpt-live', engines: {'gpt-live': {model: 'gpt-live-1.1'}}});
  });

  it('does not call a kind missing before the models are read', () => {
    expect(create({models: [], loading: true}).missing('pipeline')).toBe(false);
  });

  it('stores a new voice where it was asked to and opens it', () => {
    const {c, api, router} = create();
    c.choose('gpt-live');
    c.patch({displayName: 'Night desk', prompt: 'Speak slowly.', scope: {kind: 'Project', name: 'p-1'}});
    api.applyManifest.mockReturnValue(of({resources: [{uid: 'u-new', resourceVersion: 1, changed: true}]}));
    c.save();
    const [document, versions] = api.applyManifest.mock.calls[0];
    expect(document).toEqual({
      apiVersion: 'srw/v1alpha1', kind: 'Expert',
      metadata: {name: 'night-desk', scope: {kind: 'Project', name: 'p-1'}, annotations: {'srw.io/display-name': 'Night desk'}},
      spec: {runtime: {adapter: 'srw/v1', config: {config: {driver: 'live', live: {prompt: 'Speak slowly.', engine: {model: 'gpt-live-1.1'}}}}}},
    });
    expect(versions).toBeUndefined();
    expect(router.navigate).toHaveBeenCalledExactlyOnceWith(['/voice-pipelines', 'u-new']);
  });

  it('asks for a name and a model before it asks the server', () => {
    const {c, api} = create();
    c.patch({kind: 'installed'});
    c.save();
    expect(c.fieldErrors()).toEqual({name: 'voicePipelines.errors.name', model: 'voicePipelines.errors.model'});
    expect(api.applyManifest).not.toHaveBeenCalled();
    c.patch({displayName: 'x'});
    expect(c.fieldErrors()).toEqual({model: 'voicePipelines.errors.model'});
  });

  it('starts a pipeline of three models, and says of each what is missing or wrong', () => {
    const {c, api} = create();
    c.choose('pipeline');
    expect(c.value()).toMatchObject({kind: 'stages', engines: {stages: {language: 'en'}}});
    c.patch({displayName: 'Desk'});
    c.save();
    expect(Object.keys(c.fieldErrors())).toEqual(['stt.model', 'llm.model', 'tts.model']);
    c.patch({engines: {...c.value().engines, stages: {...OWN, tts: {...OWN.tts, settings: {speed: 9}}}}});
    expect(c.fieldErrors()).toEqual({});
    c.save();
    expect(c.fieldErrors()).toEqual({'tts.settings.speed': 'voicePipelines.problem.out_of_range:0.25/4'});
    expect(api.applyManifest).not.toHaveBeenCalled();
    c.patch({engines: {...c.value().engines, stages: OWN}});
    c.save();
    expect(api.applyManifest.mock.calls[0][0].spec.runtime.config.config.live).toEqual({engine: OWN});
  });

  it('starts with an installed voice where the gateway cannot speak with models of one\'s own', () => {
    const {c} = create({choices: {...CHOICES, gateways: [{...CHOICES.gateways[0], own_voices: false}]}});
    c.choose('pipeline');
    expect(c.value().kind).toBe('installed');
  });

  it('asks again for what there is to choose from, with the project the voice is for', () => {
    const {c, api, inner} = create({choices: null});
    expect(api.getVoiceChoices).toHaveBeenLastCalledWith([]);
    expect([c.choicesFailed(), c.choices()]).toEqual([true, null]);
    api.getVoiceChoices.mockReturnValue(of(CHOICES));
    inner.setScope('Project/p-1');
    expect(api.getVoiceChoices).toHaveBeenLastCalledWith(['p-1']);
    expect([c.choicesFailed(), c.choices()]).toEqual([false, CHOICES]);
  });

  it('leaves the check of three models to the server when it could not read them', () => {
    const {c, api} = create({uid: 'u-1', item: OWN_ITEM, choices: null});
    c.save();
    expect(api.applyManifest).toHaveBeenCalledOnce();
  });

  it('warns before saving that the texts leave no room for a talk', () => {
    const {c, inner, api} = create({uid: 'u-1', item: OWN_ITEM});
    expect(inner.warnings()).toEqual([]);
    c.patch({prompt: 'x'.repeat(47_000)});
    expect(inner.room()).toMatch(/^voicePipelines\.room:13,753\/12,288\//);
    expect(inner.warnings()).toEqual([inner.room()]);
    // A warning, no refusal.
    c.save();
    expect(api.applyManifest).toHaveBeenCalledOnce();
    c.patch({engines: {...c.value().engines, stages: {...OWN, llm: {model: 'qwen-3.8-27b'}}}});
    expect(inner.room()).toBe('');
  });

  it("shows what the server says is wrong with a stored voice, until it is changed", () => {
    const {c, inner} = create({uid: 'u-1', warnings: ['no room for a talk']});
    expect(inner.warnings()).toEqual(['no room for a talk']);
    c.patch({prompt: 'x'});
    expect(inner.warnings()).toEqual([]);
    c.save();
    expect(inner.warnings()).toEqual(['no room for a talk']);
  });

  it('shows a refusal of a setting at its field, one of a list with its line, and one it does not draw above the form', () => {
    const {c, refuse} = create({uid: 'u-1', item: OWN_ITEM});
    refuse(422, 'live.engine.tts.settings.speed: must be a number from 0.7 to 1.2');
    c.save();
    expect(c.fieldErrors()).toEqual({'tts.settings.speed': 'must be a number from 0.7 to 1.2'});
    refuse(422, 'live.engine.hold_phrases[1]: at most 80 characters');
    c.save();
    expect(c.fieldErrors()).toEqual({hold_phrases: 'voicePipelines.problem.line:2/at most 80 characters'});
    // Kokoro's server gets no such setting: there is no field.
    refuse(422, 'live.engine.tts.settings.stability: is not a field');
    c.save();
    expect(c.fieldErrors()).toEqual({});
    expect(c.error()).toBe('live.engine.tts.settings.stability: is not a field');
  });

  it('hands the tests the voice as a save would store it', () => {
    const {c, api} = create({uid: 'u-1', item: OWN_ITEM});
    c.patch({prompt: ' Speak slowly. '});
    expect(c.live()).toEqual({prompt: 'Speak slowly.', engine: OWN});
    c.save();
    expect(api.applyManifest.mock.calls[0][0].spec.runtime.config.config.live).toEqual(c.live());
  });

  it('knows when a voice cannot speak yet, whatever its name', () => {
    const {c} = create();
    expect(c.value().displayName).toBe('');
    c.choose('gpt-live');
    expect(c.cannotSpeak()).toBe(false);
    c.choose('pipeline');
    expect(c.cannotSpeak()).toBe(true);
    c.patch({engines: {...c.value().engines, stages: OWN}});
    expect(c.cannotSpeak()).toBe(false);
    c.patch({engines: {...c.value().engines, stages: {...OWN, tts: {...OWN.tts, settings: {speed: 9}}}}});
    expect(c.cannotSpeak()).toBe(true);
  });

  it('shows what a test refused at its field, and leaves the rest to the test', () => {
    const {c} = create({uid: 'u-1', item: OWN_ITEM});
    c.testRefused({field: 'live.engine.llm.temperature', message: 'must be a number from 0 to 2'});
    expect(c.fieldErrors()).toEqual({'llm.temperature': 'must be a number from 0 to 2'});
    c.testRefused({field: 'live.test.situations', message: 'at most 20'});
    c.testRefused({field: 'live.engine.stt.settings.keywords', message: 'is not a field'});
    expect(c.fieldErrors()).toEqual({'llm.temperature': 'must be a number from 0 to 2'});
    expect(c.error()).toBe('');
  });

  it('opens a stored voice with what uses it, and saves it with the version it read', () => {
    const {c, api, router} = create({uid: 'u-1'});
    expect(api.getResource).toHaveBeenCalledExactlyOnceWith('u-1');
    expect(api.getVoiceDetails).toHaveBeenCalledExactlyOnceWith('x-1');
    expect(c.uses()).toEqual(USES);
    c.patch({displayName: 'Evening desk'});
    c.save();
    expect(api.applyManifest.mock.calls[0][0].metadata).toEqual({...STORED.metadata, annotations: {'srw.io/display-name': 'Evening desk'}});
    expect(api.applyManifest.mock.calls[0][1]).toEqual({[`Expert/Account/${USER}/front-desk`]: 7});
    expect(c.saved()).toBe(true);
    c.patch({description: 'x'});
    expect(c.saved()).toBe(false);
    c.save();
    expect(api.applyManifest.mock.calls[1][1]).toEqual({[`Expert/Account/${USER}/front-desk`]: 8});
    expect(router.navigate).not.toHaveBeenCalled();
  });

  it("shows a refusal at its field, and one about no field above the form", () => {
    const {c, refuse} = create({uid: 'u-1'});
    refuse(422, 'live.prompt: 31 characters too long.');
    c.save();
    expect(c.fieldErrors()).toEqual({prompt: '31 characters too long.'});
    expect(c.error()).toBe('');
    refuse(422, "The voice 'front-desk' cannot speak: its model 'gpt-live-1.1' is switched off (Admin → Models)");
    c.save();
    expect(c.fieldErrors()).toEqual({});
    expect(c.error()).toContain('is switched off');
    refuse(422, {code: 'SchemaInvalid', message: 'not a name', path: '/metadata/name'});
    c.save();
    expect(c.error()).toBe('not a name');
    refuse(500, undefined);
    c.save();
    expect(c.error()).toBe('voicePipelines.errors.saveFailed');
  });

  it('tells a taken name of a new voice from a voice somebody else changed', () => {
    const made = create();
    made.c.choose('gpt-live');
    made.c.patch({displayName: 'Front desk'});
    made.refuse(409, 'Updating a resource requires its expected resource version.');
    made.c.save();
    expect(made.c.fieldErrors()).toEqual({name: 'voicePipelines.errors.nameTaken'});
    expect(made.c.conflict()).toBe(false);

    const changed = create({uid: 'u-1'});
    changed.refuse(409, 'Resource version changed; read the current resource and retry.');
    changed.c.save();
    expect(changed.c.conflict()).toBe(true);
    changed.c.load();
    expect(changed.c.conflict()).toBe(false);
  });

  it('says a name is taken when the same voice stands there already and nothing was made', () => {
    const {c, api, router} = create();
    c.choose('gpt-live');
    c.patch({displayName: 'Front desk'});
    api.applyManifest.mockReturnValue(of({resources: [{uid: 'u-1', resourceVersion: 7, changed: false}]}));
    c.save();
    expect(c.fieldErrors()).toEqual({name: 'voicePipelines.errors.nameTaken'});
    expect(router.navigate).not.toHaveBeenCalled();
  });

  it.each([
    ['everybody', {resource: {...STORED, metadata: {...STORED.metadata, scope: {kind: 'Catalog' as const, name: 'shared'}}}}],
    ['a project definition', {managedBy: 'm-1'}],
  ])('only shows a voice of %s, which this person may not change', (_, item) => {
    const {c, router} = create({uid: 'u-1', item});
    expect(c.readOnly()).toBe(true);
    c.duplicate();
    expect(router.navigate).toHaveBeenCalledExactlyOnceWith(
      ['/voice-pipelines/new'], {state: {duplicateOf: ('resource' in item ? item.resource : STORED)}},
    );
  });

  const OTHERS = {resource: {...STORED, metadata: {...STORED.metadata, scope: {kind: 'Account' as const, name: 'somebody'}}}};
  it.each([
    ['its owner has no switch while it is private', {}, null, false],
    ['its owner can take the sharing back, and until then not change it', {shared: true}, 'x-1', true],
    ['an admin shares it', {admin: true}, 'x-1', false],
    ['an admin changes a shared one of somebody else', {admin: true, shared: true, owner: 'somebody', item: OTHERS}, 'x-1', false],
    ["an admin shares somebody else's private one without changing it", {admin: true, owner: 'somebody', item: OTHERS}, 'x-1', true],
    ['an admin who views SRW as a user is a user', {admin: true, asUser: true}, null, false],
    ['… and may take back their own', {admin: true, asUser: true, shared: true}, 'x-1', true],
    ['somebody who only uses it', {shared: true, owner: 'somebody', item: OTHERS}, null, true],
    ['one in the shared place says it by its place', {admin: true, shared: true, item: {resource: {...STORED, metadata: {...STORED.metadata, scope: {kind: 'Catalog' as const, name: 'shared'}}}}}, null, false],
    ['one that a project definition keeps', {admin: true, shared: true, item: {managedBy: 'm-1'}}, null, true],
  ])('sharing: %s', (_, opts, voice, readOnly) => {
    const {c, inner} = create({uid: 'u-1', ...opts});
    expect(inner.sharing()).toBe(voice);
    expect(c.readOnly()).toBe(readOnly);
  });

  it('saves with the version that sharing left, and leaves what was typed alone', () => {
    const {c, api, inner} = create({uid: 'u-1', admin: true});
    c.patch({displayName: 'Evening desk'});
    inner.sharingChanged({shared: true, version: 23});
    expect(c.shared()).toBe(true);
    expect(c.value().displayName).toBe('Evening desk');
    c.save();
    expect(api.applyManifest.mock.calls[0][1]).toEqual({[`Expert/Account/${USER}/front-desk`]: 23});
    inner.sharingChanged({shared: false, version: null});
    expect(c.shared()).toBe(false);
    expect(c.item()!.resourceVersion).toBe(8);
  });

  it('starts a copy as an own voice under a name of its own', () => {
    const {c} = create({duplicateOf: STORED});
    expect(c.value()).toMatchObject({
      displayName: 'voicePipelines.editor.copyName:Front desk', kind: 'gpt-live', prompt: 'Speak warmly.', scope: {kind: 'Account', name: 'me'},
    });
    expect(c.item()).toBeNull();
  });
});
