import {Injector, runInInjectionContext, signal} from '@angular/core';
import {HttpErrorResponse} from '@angular/common/http';
import {ActivatedRoute, Router, convertToParamMap} from '@angular/router';
import {TranslocoService} from '@jsverse/transloco';
import {of, throwError} from 'rxjs';
import {describe, expect, it, vi} from 'vitest';
import {VoiceDocument, VoiceItem} from '../../core/models/voice.model';
import {ApiService} from '../../core/services/api.service';
import {ModelService} from '../../core/services/model.service';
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

function create(opts: {uid?: string; item?: Partial<VoiceItem>; duplicateOf?: VoiceDocument; models?: string[]; loading?: boolean} = {}) {
  const api = {
    getProjects: vi.fn().mockReturnValue(of([{id: 'p-1', name: 'Hotel', user_role: 'editor'}])),
    getResource: vi.fn().mockReturnValue(of({...ITEM, ...opts.item})),
    getVoiceUses: vi.fn().mockReturnValue(of(USES)),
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
    {provide: UserService, useValue: {currentUser: signal({id: USER, is_admin: false}), currentUserId: signal(USER)}},
    {provide: TranslocoService, useValue: {translate: (key: string, args?: {name?: string}) => key + (args?.name ? `:${args.name}` : '')}},
  ]});
  const c = runInInjectionContext(injector, () => new VoicePipelineEditorComponent());
  c.ngOnInit();
  const refuse = (status: number, detail: unknown) =>
    api.applyManifest.mockReturnValue(throwError(() => new HttpErrorResponse({status, error: {detail}})));
  return {c, api, router, refuse, missing: (kind: 'pipeline' | 'gpt-live') => (c as unknown as {missing(k: string): boolean}).missing(kind)};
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
    c.choose('pipeline');
    c.save();
    expect(c.fieldErrors()).toEqual({name: 'voicePipelines.errors.name', model: 'voicePipelines.errors.model'});
    expect(api.applyManifest).not.toHaveBeenCalled();
    c.patch({displayName: 'x'}, 'name');
    expect(c.fieldErrors()).toEqual({model: 'voicePipelines.errors.model'});
  });

  it('opens a stored voice with what uses it, and saves it with the version it read', () => {
    const {c, api, router} = create({uid: 'u-1'});
    expect(api.getResource).toHaveBeenCalledExactlyOnceWith('u-1');
    expect(api.getVoiceUses).toHaveBeenCalledExactlyOnceWith('x-1');
    expect(c.uses()).toEqual(USES);
    c.patch({displayName: 'Evening desk'}, 'name');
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

  it('starts a copy as an own voice under a name of its own', () => {
    const {c} = create({duplicateOf: STORED});
    expect(c.value()).toMatchObject({
      displayName: 'voicePipelines.editor.copyName:Front desk', kind: 'gpt-live', prompt: 'Speak warmly.', scope: {kind: 'Account', name: 'me'},
    });
    expect(c.item()).toBeNull();
  });
});
