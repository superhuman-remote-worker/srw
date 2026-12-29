import {DatePipe} from '@angular/common';
import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {Router, RouterLink, provideRouter} from '@angular/router';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {of, throwError} from 'rxjs';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import {ProjectMemories, ProjectMemoriesService, ProjectMemory} from '../../core/services/project-memories.service';
import {ProjectMemoriesComponent} from './project-memories.component';
import en from '../../../assets/i18n/en.json';

const T = en.projectMemories;
const anna = {
  id: 'a', project_id: 'p1', name: 'Anna', used: {lines: 12, characters: 900}, created_at: '2026-12-27T10:00:00Z',
  updated_at: '2026-12-27T11:00:00Z', last_writer: 'agent', officers: ['night-shift'], automations: ['Morning mail'],
};
const ben = {...anna, id: 'b', name: 'Ben', officers: [], automations: []};
const ALL = {create: true, write: true, manage: true};
const NONE = {create: false, write: false, manage: false};

function list(over: Partial<ProjectMemories> = {}): ProjectMemories {
  return {
    memories: [anna, ben], available: true, reason: null, reason_text: null, shared: true, permissions: ALL, ...over,
  };
}

function mount(open: string | null = null, answer = list()) {
  const service = {
    list: vi.fn().mockReturnValue(of(answer)),
    source: vi.fn((project: string, id: string) => ({project, id})),
    rename: vi.fn(),
    delete: vi.fn().mockReturnValue(of(undefined)),
    create: vi.fn(),
  };
  TestBed.configureTestingModule({
    imports: [ProjectMemoriesComponent, TranslocoTestingModule.forRoot({
      langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true,
    })],
    providers: [provideRouter([]), {provide: ProjectMemoriesService, useValue: service}],
  });
  TestBed.overrideComponent(ProjectMemoriesComponent, {set: {
    imports: [DatePipe, RouterLink, TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA],
  }});
  const fixture = TestBed.createComponent(ProjectMemoriesComponent);
  const component = fixture.componentInstance;
  const memoryId = signal(open);
  Object.assign(component, {projectId: signal('p1'), memoryId});
  const show = () => { fixture.detectChanges(); fixture.detectChanges(); };
  show();
  const host = fixture.nativeElement as HTMLElement;
  const navigate = vi.spyOn(TestBed.inject(Router), 'navigate').mockResolvedValue(true);
  return {
    component, service, memoryId, show, host, navigate, text: () => (host.textContent ?? '').replace(/\s+/g, ' '),
    action: (name: string) => host.querySelector<HTMLElement>(`[data-action="${name}"]`),
  };
}

describe("a project's memories", () => {
  beforeAll(async () => { await ɵresolveComponentResources(() => Promise.resolve('')); });
  afterEach(() => TestBed.resetTestingModule());

  it('lists each with its size, its last change and who has it', () => {
    const {host, text} = mount();
    const rows = [...host.querySelectorAll('[data-testid="memory-row"]')];
    expect(rows).toHaveLength(2);
    expect(rows[0].textContent).toContain('Lines: 12');
    expect(rows[0].textContent).toContain('Changed:');
    expect(rows[0].textContent).toContain('Officers: night-shift.');
    expect(rows[0].textContent).toContain('Automations: Morning mail.');
    expect(rows[1].textContent).not.toContain('Officers');
    expect(rows[0].querySelector('a')?.getAttribute('href')).toBe('/projects/p1?tab=memories&memory=a');
    expect(text()).toContain(T.whoReads);
    expect(text()).not.toMatch(/projectMemories\./);
  });

  it('opens one in the shared editor, with the way back', () => {
    const {host, component, service} = mount('a');
    expect(service.source).toHaveBeenCalledWith('p1', 'a');
    const editor = host.querySelector('app-memory-note') as unknown as {source: unknown; name: string; editable: boolean};
    expect(editor).toMatchObject({source: {project: 'p1', id: 'a'}, name: 'Anna', editable: true});
    expect(host.querySelector('a.back')?.getAttribute('href')).toBe('/projects/p1?tab=memories');
    // The same source as long as the same memory is shown.
    expect(component.source()).toBe(component.source());
  });

  it('gives a reader the text and nothing to change', () => {
    const {host, action} = mount('b', list({permissions: NONE}));
    expect((host.querySelector('app-memory-note') as unknown as {editable: boolean}).editable).toBe(false);
    expect(host.querySelector('app-inline-editable-text')).toBeNull();
    expect(host.querySelector('h2')?.textContent).toContain('Ben');
    for (const name of ['copy', 'delete', 'new']) expect(action(name)).toBeNull();
    TestBed.resetTestingModule();
    expect(mount(null, list({permissions: NONE})).action('new')).toBeNull();
  });

  it('renames it in place, and says when the name is taken', () => {
    const {component, service, show, text, host} = mount('b');
    component.rename('b', ' Ben ');
    expect(service.rename).not.toHaveBeenCalled();
    service.rename.mockReturnValue(of({id: 'b', project_id: 'p1', name: 'Benno'}));
    component.rename('b', 'Benno');
    show();
    expect(component.name()).toBe('Benno');
    expect((host.querySelector('app-memory-note') as unknown as {name: string}).name).toBe('Benno');
    service.rename.mockReturnValue(throwError(() => ({
      status: 409, error: {detail: {code: 'memory_name_taken', message: 'x', memory: {id: 'a', name: 'Anna'}}},
    })));
    component.rename('b', 'anna');
    show();
    expect(text()).toContain(en.errors.code.memory_name_taken);
    expect(component.name()).toBe('Benno');
  });

  it('does not offer to delete one that somebody has, and names who', () => {
    const {action, text} = mount('a');
    expect((action('delete') as unknown as {disabled: boolean}).disabled).toBe(true);
    expect(text()).toContain('Officers: night-shift.');
    expect(text()).toContain(T.inUse);
  });

  it('knows from its own read who has it by now', () => {
    const {component, show, action} = mount('b');
    expect((action('delete') as unknown as {disabled: boolean}).disabled).toBe(false);
    component.note.set({...ben, officers: ['late-shift'], automations: []} as unknown as ProjectMemory);
    show();
    expect((action('delete') as unknown as {disabled: boolean}).disabled).toBe(true);
    // An answer to an edit does not say who has it: what was known holds.
    component.note.set({...ben, officers: undefined, automations: undefined} as unknown as ProjectMemory);
    show();
    expect(component.inUse()).toBe(false);
  });

  it('deletes one after the question, and goes back to the list without it', () => {
    const {component, service, show, action, navigate, memoryId, host} = mount('b');
    action('delete')!.dispatchEvent(new Event('clicked'));
    show();
    expect(component.confirming()).toBe(true);
    expect(service.delete).not.toHaveBeenCalled();
    expect((host.querySelector('app-confirm-name-dialog') as unknown as {message: string}).message).toContain('“Ben”');
    host.querySelector('app-confirm-name-dialog')!.dispatchEvent(new Event('confirmed'));
    expect(service.delete).toHaveBeenCalledWith('p1', 'b');
    expect(navigate).toHaveBeenCalledWith(['/projects', 'p1'], {queryParams: {tab: 'memories'}});
    service.list.mockReturnValue(of(list({memories: [anna]})));
    memoryId.set(null);
    show();
    expect(host.querySelectorAll('[data-testid="memory-row"]')).toHaveLength(1);
  });

  it('makes a new one and a copy of one, and opens it', () => {
    const {component, action, show, host, navigate, memoryId} = mount();
    action('new')!.dispatchEvent(new Event('clicked'));
    show();
    expect(host.querySelector('app-new-memory')).toBeTruthy();
    expect(component.copyOf()).toBeNull();
    component.open({id: 'c'});
    expect(navigate).toHaveBeenLastCalledWith(['/projects', 'p1'], {queryParams: {tab: 'memories', memory: 'c'}});
    memoryId.set('a');
    show();
    expect(host.querySelector('app-new-memory')).toBeNull();
    action('copy')!.dispatchEvent(new Event('clicked'));
    show();
    expect((host.querySelector('app-new-memory') as unknown as {copyOf: string}).copyOf).toBe('a');
  });

  it('says why a project cannot keep a memory', () => {
    const {text, action} = mount(null, list({
      memories: [], available: false, reason: 'no_vault', permissions: {...ALL, create: false},
    }));
    expect(text()).toContain(T.reasons.no_vault);
    expect(text()).toContain(T.empty);
    expect(action('new')).toBeNull();
  });

  it('shows a refused list as a refusal, never as a project without memories', () => {
    const {component, service, show, text} = mount();
    service.list.mockReturnValue(throwError(() => ({
      status: 403, error: {detail: 'These memories belong to somebody else.'},
    })));
    component.list.set(null);
    component.load();
    show();
    expect(text()).toContain('These memories belong to somebody else.');
    expect(text()).not.toContain(T.empty);
  });

  it('does not speak of other readers in a personal project', () => {
    const {text} = mount(null, list({shared: false}));
    expect(text()).toContain(T.onlyYou);
    expect(text()).not.toContain(T.whoReads);
  });
});
