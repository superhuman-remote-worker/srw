import {Injector, runInInjectionContext, signal} from '@angular/core';
import {Router} from '@angular/router';
import {TranslocoService} from '@jsverse/transloco';
import {of, throwError} from 'rxjs';
import {describe, expect, it, vi} from 'vitest';
import {Voice} from '../../core/models/voice.model';
import {ApiService} from '../../core/services/api.service';
import {ModelService} from '../../core/services/model.service';
import {UserService} from '../../core/services/user.service';
import {ViewportService} from '../../core/services/viewport.service';
import {VoicePipelinesListComponent} from './voice-pipelines-list.component';

const voice = (over: Partial<Voice> = {}): Voice => ({
  id: 'x-1', name: 'front-desk-1', display_name: 'Front desk', description: '', owner_id: 'u-1', manifest_uid: 'm-1',
  engine: {model: 'gpt-live-1.1', voice: 'marin'}, scope: {kind: 'Account', name: 'u-1'}, ...over,
});

function create(rows: Voice[] = [voice()], admin = false) {
  const api = {
    getProjects: vi.fn().mockReturnValue(of([])),
    listVoices: vi.fn().mockReturnValue(of(rows)),
    getResource: vi.fn().mockReturnValue(of({resource: {kind: 'Expert', metadata: {name: 'front-desk'}}})),
  };
  const router = {navigate: vi.fn()};
  const injector = Injector.create({providers: [
    {provide: ApiService, useValue: api},
    {provide: Router, useValue: router},
    {provide: ModelService, useValue: {
      load: vi.fn(), liveVoiceModels: signal([{id: 'gpt-live-1.1', label: 'GPT-Live 1.1', configured: true}]),
      models: signal([{group: 'House', provider: 'x', configured: true, models: ['gemma-4-12b-it'], labels: {'gemma-4-12b-it': 'Gemma 4'}}]),
      whisperModels: signal([{id: 'scribe_v3', label: 'Scribe v3', configured: true}]),
      ttsModels: signal([{id: 'kokoro-82m', label: 'Kokoro', configured: true}]),
    }},
    {provide: UserService, useValue: {currentUser: signal({id: 'u-1', is_admin: admin}), currentUserId: signal('u-1')}},
    {provide: ViewportService, useValue: {isMobile: signal(false)}},
    {provide: TranslocoService, useValue: {translate: (key: string) => key}},
  ]});
  const c = runInInjectionContext(injector, () => new VoicePipelinesListComponent());
  c.ngOnInit();
  return {c, api, router};
}

describe('VoicePipelinesListComponent', () => {
  it('lists the voices by the name people read', () => {
    const {c} = create([voice({display_name: 'Workshop'}), voice({display_name: 'Évening'}), voice({display_name: 'front desk'})]);
    expect(c.voices()!.map((v) => v.display_name)).toEqual(['Évening', 'front desk', 'Workshop']);
  });

  it.each([
    [{model: 'gpt-live-1.1', voice: 'marin', voice_label: 'Marin, calm'}, 'GPT-Live 1.1 · Marin, calm'],
    [{model: 'gpt-live-1.1', voice: 'marin'}, 'GPT-Live 1.1 · marin'],
    [{model: 'cascade-off'}, 'cascade-off'],
    [{stt: {model: 'scribe_v3'}, llm: {model: 'gemma-4-12b-it'}, tts: {model: 'kokoro-82m', voice: 'af_heart'}}, 'Scribe v3 · Gemma 4 · Kokoro · af_heart'],
    [{stt: {model: 'only-for-voices'}, llm: {model: 'gemma-4-12b-it'}}, 'only-for-voices · Gemma 4'],
    [null, ''],
  ])('says what %j is made of', (engine, words) => {
    const {c} = create();
    expect(c.madeOf(voice({engine}))).toBe(words);
  });

  it.each([
    ['the own voice', voice(), false, true],
    ["somebody's voice in a project", voice({owner_id: 'u-2', scope: {kind: 'Project', name: 'p-1'}}), false, true],
    ["everybody's voice", voice({scope: {kind: 'Catalog', name: 'shared'}}), false, false],
    ["everybody's voice, to an admin", voice({owner_id: 'u-2', scope: {kind: 'Catalog', name: 'shared'}}), true, true],
    ["another person's voice", voice({owner_id: 'u-2', scope: {kind: 'Account', name: 'u-2'}}), false, false],
    ['a voice without a stored resource', voice({manifest_uid: null}), true, false],
  ])('offers to delete %s: %#', (_, row, admin, offered) => {
    expect(create([row], admin).c.canDelete(row)).toBe(offered);
  });

  it.each([
    ['the own voice', voice(), 'workspaces.scope.mine'],
    ['the own voice, shared', voice({is_global: true}), 'workspaces.scope.mine · voicePipelines.list.shared'],
    ["somebody else's, shared", voice({scope: {kind: 'Account', name: 'u-2'}, is_global: true}), 'workspaces.scope.someone · voicePipelines.list.shared'],
    ['one in the shared place', voice({scope: {kind: 'Catalog', name: 'shared'}, is_global: true}), 'workspaces.scope.shared'],
    ['one of a server that does not say', voice({scope: null}), ''],
  ])('says whose it is: %s', (_, row, words) => {
    expect(create([row]).c.whose(row)).toBe(words);
  });

  it('opens, copies and deletes a voice by its stored resource', () => {
    const {c, api, router} = create();
    c.open(voice());
    expect(router.navigate).toHaveBeenLastCalledWith(['/voice-pipelines', 'm-1']);
    c.duplicate(voice());
    expect(api.getResource).toHaveBeenCalledExactlyOnceWith('m-1');
    expect(router.navigate).toHaveBeenLastCalledWith(['/voice-pipelines/new'], {state: {duplicateOf: {kind: 'Expert', metadata: {name: 'front-desk'}}}});
    c.askDelete(voice());
    expect(c.pendingDelete()).toEqual({id: 'x-1', uid: 'm-1', name: 'Front desk'});
  });

  it('says that the voices could not be read, and reads them again', () => {
    const {c, api} = create();
    api.listVoices.mockReturnValueOnce(throwError(() => new Error('down')));
    c.load();
    expect(c.voices()).toBeNull();
    expect(c.error()).toBe('voicePipelines.list.failed');
    c.load();
    expect(c.voices()).toHaveLength(1);
    expect(c.error()).toBe('');
  });
});
