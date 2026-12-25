import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import en from '../../../assets/i18n/en.json';
import fixture from '../../core/models/fixtures/voice-models.json';
import {VoiceChoices} from '../../core/models/voice.model';
import {ModelService} from '../../core/services/model.service';
import {VoiceEngineComponent} from './voice-engine.component';
import {VoiceEngines, VoiceFormValue, emptyVoice} from './voice-pipeline-utils';

const words = en.voicePipelines;
const CHOICES = fixture as unknown as VoiceChoices;
const engines = (change: Partial<VoiceEngines>): VoiceEngines => ({...emptyVoice({kind: 'Account', name: 'me'}).engines, ...change});

describe('VoiceEngineComponent', () => {
  beforeAll(() => ɵresolveComponentResources(() => Promise.resolve('')));
  afterEach(() => TestBed.resetTestingModule());

  function mount(change: Partial<VoiceFormValue>, ids = ['gpt-live-1.1', 'cascade-gpu', 'cascade-cpu'], loading = false, given: object = {}) {
    TestBed.configureTestingModule({
      imports: [VoiceEngineComponent, TranslocoTestingModule.forRoot({langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}})],
      providers: [{provide: ModelService, useValue: {
        loading: signal(loading), liveVoiceModels: signal(ids.map((id) => ({id, label: `${id} (label)`, configured: true}))),
      }}],
    });
    TestBed.overrideComponent(VoiceEngineComponent, {set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]}});
    TestBed.inject(TranslocoService).setTranslation(en, 'en');
    const fixture = TestBed.createComponent(VoiceEngineComponent);
    const inputs = {value: {...emptyVoice({kind: 'Account', name: 'me'}), ...change}, ...given};
    for (const [name, value] of Object.entries(inputs)) Object.defineProperty(fixture.componentInstance, name, {value: signal(value)});
    const [changed, retry] = [vi.fn(), vi.fn()];
    fixture.componentInstance.changed.subscribe(changed);
    fixture.componentInstance.retry.subscribe(retry);
    fixture.detectChanges();
    const root = fixture.nativeElement as HTMLElement;
    return {
      root, changed, retry, component: fixture.componentInstance as unknown as {
        choose(kind: string): void; chooseBase(base: string): void; set(change: object): void; setStages(stages: object): void;
        eagernessOf(value: string | null): string | undefined;
      },
      labels: [...root.querySelectorAll('app-form-field')].map((field) => (field as unknown as {label: string}).label),
      models: [...(root.querySelector('app-select')?.querySelectorAll('option') ?? [])].map((option) => option.textContent),
      radios: [...root.querySelectorAll('app-radio')].map((radio) => radio.textContent),
    };
  }

  it('offers a pipeline of three models beside the installed voices', () => {
    const {root, radios, labels} = mount({kind: 'stages'}, undefined, false, {choices: CHOICES});
    expect(radios).toEqual([words.kind.pipeline.title, words.kind['gpt-live'].title, words.kind.pipeline.source.stages, words.kind.pipeline.source.installed]);
    expect(labels).toEqual([]);
    expect((root.querySelector('app-voice-stages') as unknown as {choices: unknown}).choices).toBe(CHOICES);
    expect(root.textContent).toContain(words.kind.pipeline.source.stagesWhat);
  });

  it('waits for what there is to choose from, and offers to ask again where that failed', () => {
    const waiting = mount({kind: 'stages'}).root;
    expect(waiting.querySelector('app-spinner')).not.toBeNull();
    expect(waiting.querySelector('app-voice-stages')).toBeNull();
    TestBed.resetTestingModule();
    const {root, retry} = mount({kind: 'stages'}, undefined, false, {choicesFailed: true});
    expect(root.querySelector('[role=alert]')?.textContent).toContain(words.own.failed);
    root.querySelector('app-button')!.dispatchEvent(new CustomEvent('clicked'));
    expect(retry).toHaveBeenCalledOnce();
  });

  it('offers the installed voices as they are', () => {
    const {root, labels, models} = mount({kind: 'installed'});
    expect(labels).toEqual([words.form.installed]);
    expect(models).toEqual([words.form.choose, 'cascade-gpu (label)', 'cascade-cpu (label)']);
    expect(root.textContent).toContain(words.kind.pipeline.source.installedWhat);
  });

  it('gives GPT-Live its own fields and versions', () => {
    const {root, radios, labels, models} = mount({kind: 'gpt-live'});
    expect(labels).toEqual([words.form.model, words.form.voice, words.form.voiceLabel, words.form.eagerness]);
    expect(models).toEqual([words.form.choose, 'gpt-live-1.1 (label)']);
    expect(radios).toHaveLength(2);
    expect(root.querySelector('.what')?.textContent).toBe(words.kind['gpt-live'].what);
  });

  it('says that nothing is installed, once it knows', () => {
    expect(mount({kind: 'installed'}, ['gpt-live-1.1']).root.querySelector('.missing')?.textContent).toBe(words.kind.pipeline.missing);
    TestBed.resetTestingModule();
    expect(mount({kind: 'installed'}, [], true).root.querySelector('.missing')).toBeNull();
  });

  it('keeps showing a stored model that is no longer offered', () => {
    const stored = engines({installed: {model: 'cascade-off'}});
    expect(mount({kind: 'installed', engines: stored}, ['gpt-live-1.1']).models).toEqual([words.form.choose, 'cascade-off — not available to you']);
    TestBed.resetTestingModule();
    expect(mount({kind: 'installed', engines: stored}, [], true).models).toEqual([words.form.choose]);
  });

  it('changes the shown kind and leaves the others as they were', () => {
    const stored = engines({installed: {model: 'cascade-gpu'}, 'gpt-live': {model: 'gpt-live-1.1', voice: 'marin'}});
    const {component, changed} = mount({kind: 'gpt-live', engines: stored});
    component.set({voice_label: 'Marin, calm'});
    expect(changed).toHaveBeenLastCalledWith({kind: 'gpt-live', engines: {
      ...stored, 'gpt-live': {model: 'gpt-live-1.1', voice: 'marin', voice_label: 'Marin, calm'}}});
    component.chooseBase('pipeline');
    expect(changed).toHaveBeenLastCalledWith({kind: 'installed', engines: stored});
    component.choose('stages');
    expect(changed).toHaveBeenLastCalledWith({kind: 'stages', engines: {...stored, stages: {language: 'en'}}});
    expect([component.eagernessOf('high'), component.eagernessOf(''), component.eagernessOf(null)]).toEqual(['high', undefined, undefined]);
  });

  it('takes a change of the three models as it comes', () => {
    const stored = engines({installed: {model: 'cascade-gpu'}});
    const {component, changed} = mount({kind: 'stages', engines: stored}, undefined, false, {choices: CHOICES});
    component.setStages({llm: {model: 'qwen-3.8-27b'}});
    expect(changed).toHaveBeenLastCalledWith({kind: 'stages', engines: {...stored, stages: {llm: {model: 'qwen-3.8-27b'}}}});
  });
});
