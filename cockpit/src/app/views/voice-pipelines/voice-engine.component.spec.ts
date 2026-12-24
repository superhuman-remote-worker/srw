import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import en from '../../../assets/i18n/en.json';
import {ModelService} from '../../core/services/model.service';
import {VoiceEngineComponent} from './voice-engine.component';
import {VoiceFormValue, emptyVoice} from './voice-pipeline-utils';

const words = en.voicePipelines;

describe('VoiceEngineComponent', () => {
  beforeAll(() => ɵresolveComponentResources(() => Promise.resolve('')));
  afterEach(() => TestBed.resetTestingModule());

  function mount(change: Partial<VoiceFormValue>, ids = ['gpt-live-1.1', 'cascade-gpu', 'cascade-cpu'], loading = false) {
    TestBed.configureTestingModule({
      imports: [VoiceEngineComponent, TranslocoTestingModule.forRoot({langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}})],
      providers: [{provide: ModelService, useValue: {
        loading: signal(loading), liveVoiceModels: signal(ids.map((id) => ({id, label: `${id} (label)`, configured: true}))),
      }}],
    });
    TestBed.overrideComponent(VoiceEngineComponent, {set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]}});
    TestBed.inject(TranslocoService).setTranslation(en, 'en');
    const fixture = TestBed.createComponent(VoiceEngineComponent);
    const value: VoiceFormValue = {...emptyVoice({kind: 'Account', name: 'me'}), ...change};
    Object.defineProperty(fixture.componentInstance, 'value', {value: signal(value)});
    const changed = vi.fn();
    fixture.componentInstance.changed.subscribe(changed);
    fixture.detectChanges();
    const root = fixture.nativeElement as HTMLElement;
    return {
      root, changed, component: fixture.componentInstance as unknown as {
        choose(kind: string): void; set(change: object): void; eagernessOf(value: string | null): string | undefined;
      },
      labels: [...root.querySelectorAll('app-form-field')].map((field) => (field as unknown as {label: string}).label),
      models: [...(root.querySelector('app-select')?.querySelectorAll('option') ?? [])].map((option) => option.textContent),
    };
  }

  it('offers a pipeline the installed voices, and says that own stages come later', () => {
    const {root, labels, models} = mount({kind: 'pipeline'});
    expect(labels).toEqual([words.form.installed]);
    expect(models).toEqual([words.form.choose, 'cascade-gpu (label)', 'cascade-cpu (label)']);
    expect(root.querySelector('.what')?.textContent).toContain(words.kind.pipeline.later);
  });

  it('gives GPT-Live its own fields and versions', () => {
    const {root, labels, models} = mount({kind: 'gpt-live'});
    expect(labels).toEqual([words.form.model, words.form.voice, words.form.voiceLabel, words.form.eagerness]);
    expect(models).toEqual([words.form.choose, 'gpt-live-1.1 (label)']);
    expect(root.textContent).not.toContain(words.kind.pipeline.later);
  });

  it('says that nothing is installed, once it knows', () => {
    expect(mount({kind: 'pipeline'}, ['gpt-live-1.1']).root.querySelector('.missing')?.textContent).toBe(words.kind.pipeline.missing);
    TestBed.resetTestingModule();
    expect(mount({kind: 'pipeline'}, [], true).root.querySelector('.missing')).toBeNull();
  });

  it('keeps showing a stored model that is no longer offered', () => {
    const engines = {pipeline: {model: 'cascade-off'}, 'gpt-live': {}};
    expect(mount({kind: 'pipeline', engines}, ['gpt-live-1.1']).models).toEqual([words.form.choose, 'cascade-off — not available to you']);
    TestBed.resetTestingModule();
    expect(mount({kind: 'pipeline', engines}, [], true).models).toEqual([words.form.choose]);
  });

  it('changes the shown kind and leaves the other as it was', () => {
    const engines = {pipeline: {model: 'cascade-gpu'}, 'gpt-live': {model: 'gpt-live-1.1', voice: 'marin'}};
    const {component, changed} = mount({kind: 'gpt-live', engines});
    component.set({voice_label: 'Marin, calm'});
    expect(changed).toHaveBeenLastCalledWith({kind: 'gpt-live', engines: {
      pipeline: {model: 'cascade-gpu'}, 'gpt-live': {model: 'gpt-live-1.1', voice: 'marin', voice_label: 'Marin, calm'}}});
    component.choose('pipeline');
    expect(changed).toHaveBeenLastCalledWith({kind: 'pipeline', engines});
    expect([component.eagernessOf('high'), component.eagernessOf(''), component.eagernessOf(null)]).toEqual(['high', undefined, undefined]);
  });
});
