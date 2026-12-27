import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {of} from 'rxjs';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import {ApiService} from '../../core/services/api.service';
import {CapabilitiesService} from '../../core/services/capabilities.service';
import {PersonalMemoryService} from '../../core/services/personal-memory.service';
import {OwnNotesComponent} from './own-notes.component';
import en from '../../../assets/i18n/en.json';

const P = en.memoryPick;

async function mount(options: {
  installed?: boolean; note?: Promise<unknown>; project?: string | null; projectOff?: boolean;
} = {}) {
  const memory = {get: vi.fn().mockReturnValue(options.note ?? Promise.resolve({available: true, paused: false}))};
  const api = {getProject: vi.fn((id: string) => of({id, personal_memory_enabled: options.projectOff ? false : true}))};
  const installed = signal(options.installed ?? true);
  TestBed.configureTestingModule({
    imports: [OwnNotesComponent, TranslocoTestingModule.forRoot({
      langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true,
    })],
    providers: [
      {provide: PersonalMemoryService, useValue: memory},
      {provide: ApiService, useValue: api},
      {provide: CapabilitiesService, useValue: {personalMemoryAvailable: installed}},
    ],
  });
  TestBed.overrideComponent(OwnNotesComponent, {set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]}});
  const fixture = TestBed.createComponent(OwnNotesComponent);
  const project = signal<string | null>(options.project ?? null);
  Object.defineProperty(fixture.componentInstance, 'projectId', {value: project});
  const settle = async () => {
    fixture.detectChanges();
    await fixture.whenStable();
    TestBed.tick();
    fixture.detectChanges();
  };
  await settle();
  const host = fixture.nativeElement as HTMLElement;
  return {component: fixture.componentInstance, memory, api, installed, project, settle, host,
    text: () => (host.textContent ?? '').trim()};
}

describe("the user's own notes in New Session", () => {
  beforeAll(async () => { await ɵresolveComponentResources(() => Promise.resolve('')); });
  afterEach(() => TestBed.resetTestingModule());

  it('go along by themselves, and can be left out of this session', async () => {
    const {component, host, settle, text} = await mount();
    const button = host.querySelector('app-switch')! as unknown as {checked: boolean} & HTMLElement;
    expect(button.checked).toBe(true);
    expect(text()).toContain(P.ownNotes);
    expect(text()).toContain(P.ownNotesOn);
    const left = vi.fn();
    component.along.subscribe(left);
    button.dispatchEvent(Object.assign(new Event('changed')));
    component.along.set(false);
    await settle();
    expect(left).toHaveBeenLastCalledWith(false);
    expect(text()).toContain(P.ownNotesOff);
  });

  it('are not asked about where the installation has no personal memory', async () => {
    const {memory, text, installed, settle} = await mount({installed: false});
    expect(memory.get).not.toHaveBeenCalled();
    expect(text()).toBe('');
    // The answer about the installation comes later.
    installed.set(true);
    await settle();
    expect(memory.get).toHaveBeenCalledTimes(1);
    expect(text()).toContain(P.ownNotes);
  });

  it.each([{available: true, paused: true}, {available: false, paused: false}])(
    'are not mentioned where they would not go along (%o)', async (note) => {
      const {text, api} = await mount({note: Promise.resolve(note), project: 'p1'});
      expect(text()).toBe('');
      expect(api.getProject).not.toHaveBeenCalled();
    });

  it('are one plain line, without a switch, when it cannot be told', async () => {
    const {host, text} = await mount({note: Promise.reject(new Error('503'))});
    expect(host.querySelector('app-switch')).toBeNull();
    expect(text()).toBe(P.ownNotesMaybe);
  });

  it('are not promised in a project whose owner turned them off', async () => {
    const {host, project, settle, text} = await mount({project: 'p1', projectOff: true});
    expect(host.querySelector('app-switch')).toBeNull();
    expect(text()).toBe(en.chat.personalMemoryOff);
    project.set(null);
    await settle();
    expect(text()).toContain(P.ownNotes);
  });
});
