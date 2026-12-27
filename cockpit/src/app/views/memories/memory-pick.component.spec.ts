import {CUSTOM_ELEMENTS_SCHEMA, Injector, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {RouterLink, provideRouter} from '@angular/router';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {Subject, of, throwError} from 'rxjs';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import type {WorkMemory} from '../../core/models/api.model';
import {ProjectMemories, ProjectMemoriesService} from '../../core/services/project-memories.service';
import {MemoryPick, MemoryPickComponent, MemoryPickMode} from './memory-pick.component';
import {NewMemoryComponent} from './new-memory.component';
import en from '../../../assets/i18n/en.json';

const P = en.memoryPick;
const row = (id: string, name: string) => ({
  id, name, project_id: 'p1', used: {lines: 1, characters: 9}, created_at: '', updated_at: '', last_writer: null,
  officers: [], automations: [],
});
function answer(over: Partial<ProjectMemories> = {}): ProjectMemories {
  return {
    memories: [row('a', 'Anna'), row('b', 'Ben')], available: true, reason: null, reason_text: null, shared: true,
    permissions: {create: true, write: true, manage: true}, ...over,
  };
}

/** The row as the list of connectors hosts it. */
function mount(options: {
  list?: ProjectMemories; mode?: MemoryPickMode; initial?: WorkMemory | null; disabled?: boolean;
} = {}) {
  const service = {
    list: vi.fn().mockReturnValue(of(options.list ?? answer())),
    create: vi.fn(),
  };
  TestBed.configureTestingModule({
    imports: [MemoryPickComponent, NewMemoryComponent, TranslocoTestingModule.forRoot({
      langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true,
    })],
    providers: [provideRouter([]), {provide: ProjectMemoriesService, useValue: service}],
  });
  TestBed.overrideComponent(MemoryPickComponent, {set: {
    imports: [RouterLink, TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA],
  }});
  const fixture = TestBed.createComponent(MemoryPickComponent);
  const host = {
    project: signal<string | null>('p1'),
    mode: signal<MemoryPickMode>(options.mode ?? 'choose'),
    initial: signal<WorkMemory | null>(options.initial ?? null),
    context: signal('projects:p1'),
    changed: vi.fn(),
  };
  const pick = new MemoryPick(fixture.componentRef.injector.get(Injector), host);
  // Signal inputs cannot be bound in this pipeline.
  Object.assign(fixture.componentInstance, {pick: signal(pick), disabled: signal(options.disabled ?? false)});
  const show = () => { TestBed.tick(); fixture.detectChanges(); };
  show();
  const element = fixture.nativeElement as HTMLElement;
  const select = () => element.querySelector<HTMLSelectElement>('[data-testid="memory-select"]');
  return {
    pick, host, service, show, element, select,
    text: () => (element.textContent ?? '').replace(/\s+/g, ' '),
    options: () => [...(select()?.options ?? [])].map((o) => (o.textContent ?? '').trim()),
    choose: (value: string) => {
      select()!.value = value;
      select()!.dispatchEvent(new Event('change'));
      show();
    },
  };
}

describe('MemoryPick', () => {
  beforeAll(async () => { await ɵresolveComponentResources(() => Promise.resolve('')); });
  afterEach(() => TestBed.resetTestingModule());

  it('starts as nobody in particular, with the memories by name and "New…"', () => {
    const {pick, options, select, text, host} = mount();
    expect(options()).toEqual([P.nobody, 'Anna', 'Ben', P.new]);
    expect(select()!.value).toBe('');
    expect(pick.picked()).toBeNull();
    expect(host.changed).not.toHaveBeenCalled();
    expect(text()).not.toMatch(/can read what|memoryPick\./);
  });

  it('picks one, says who can read it, and goes back to nobody', () => {
    const {pick, choose, text, host} = mount();
    choose('a');
    expect(pick.picked()).toEqual({id: 'a', name: 'Anna'});
    expect(text()).toContain('Everyone in this project can read what Anna remembers.');
    expect(host.changed).toHaveBeenCalledTimes(1);
    choose('');
    expect(pick.picked()).toBeNull();
    expect(text()).not.toContain('Anna remembers');
  });

  it('does not say that others read along in a personal project', () => {
    const {choose, element} = mount({list: answer({shared: false})});
    choose('a');
    expect(element.querySelector('[data-testid="memory-shared"]')).toBeNull();
  });

  it('lets somebody who only reads pick one, says so, and offers no new one', () => {
    const {choose, options, text} = mount({
      list: answer({permissions: {create: false, write: false, manage: false}}),
    });
    expect(options()).toEqual([P.nobody, 'Anna', 'Ben']);
    choose('b');
    expect(text()).toContain(P.readOnly);
  });

  it('forgets the pick when the project changes, also when it changes back', () => {
    const {pick, choose, host, service, show} = mount();
    choose('a');
    host.project.set('p2');
    host.context.set('projects:p2');
    service.list.mockReturnValue(of(answer({memories: [row('z', 'Zoe')]})));
    show();
    expect(pick.picked()).toBeNull();
    expect(service.list).toHaveBeenLastCalledWith('p2');
    expect(pick.options().map((o) => o.name)).toEqual(['Zoe']);
    host.project.set('p1');
    host.context.set('projects:p1');
    show();
    expect(pick.picked()).toBeNull();
  });

  it('never shows the memories of the project that was left', () => {
    const {pick, host, service, show, select} = mount();
    const slow = new Subject<ProjectMemories>();
    service.list.mockReturnValue(slow);
    host.project.set('p2');
    host.context.set('projects:p2');
    show();
    expect(pick.list()).toBeNull();
    expect(select()!.disabled).toBe(true);
    // The answer comes for a project that is not shown any more.
    host.project.set(null);
    slow.next(answer());
    expect(pick.list()).toBeNull();
  });

  it('makes a new one, picks it, and offers it from then on', () => {
    const {pick, choose, service, show, element, host} = mount();
    choose('new');
    expect(element.querySelector('app-new-memory')).toBeTruthy();
    // Not even an empty name: the form shows "New…", and not nobody.
    expect(pick.unfinished()).toBe(true);
    pick.fresh.type('Cara');
    expect(pick.picked()).toBeNull();
    service.list.mockReturnValue(of(answer({memories: [row('a', 'Anna'), row('c', 'Cara')]})));
    pick.made({id: 'c', name: 'Cara', project_id: 'p1'});
    show();
    expect(pick.picked()).toEqual({id: 'c', name: 'Cara'});
    expect(pick.naming()).toBe(false);
    expect(pick.unfinished()).toBe(false);
    expect(pick.options().map((o) => o.name)).toEqual(['Anna', 'Cara']);
    expect(host.changed).toHaveBeenCalledTimes(1);
  });

  it('does not pick a memory that was made for a project the form left meanwhile', () => {
    const {pick, host, choose, show} = mount();
    choose('new');
    host.project.set('p2');
    host.context.set('projects:p2');
    show();
    pick.made({id: 'c', name: 'Cara', project_id: 'p1'});
    expect(pick.picked()).toBeNull();
  });

  it('keeps the one that was picked while a new one is named, until it is made', () => {
    const {pick, choose, text} = mount();
    choose('a');
    expect(text()).toContain('what Anna remembers');
    choose('new');
    expect(pick.value()).toBe('new');
    expect(text()).not.toContain('what Anna remembers');
    pick.stopNaming();
    expect(pick.value()).toBe('a');
  });

  it.each([
    [answer({memories: [], permissions: {create: false, write: false, manage: false}}), P.noneYet],
    [answer({
      memories: [], available: false, reason: 'no_vault',
      permissions: {create: false, write: true, manage: true},
    }), en.projectMemories.reasons.no_vault],
  ])('is closed with the reason where there is nobody to pick and none to make', (list, reason) => {
    const {select, text} = mount({list});
    expect(select()!.disabled).toBe(true);
    expect(text()).toContain(reason);
  });

  it('says when the memories could not be read, and reads them again', () => {
    const {service, pick, host, show, select, element, text} = mount();
    service.list.mockReturnValue(throwError(() => ({status: 500, error: null})));
    host.project.set('p2');
    show();
    expect(select()!.disabled).toBe(true);
    expect(element.querySelector('[role=alert]')).toBeTruthy();
    service.list.mockReturnValue(of(answer()));
    element.querySelector<HTMLButtonElement>('[role=alert] button')!.click();
    show();
    expect(pick.error()).toBe('');
    expect(text()).toContain('Anna');
  });

  it("starts from an automation's memory, also from one that was deleted", () => {
    const {pick, options, select, choose} = mount({initial: {id: 'x', name: 'Xenia', deleted: true}});
    expect(options()).toEqual([P.nobody, 'Xenia (deleted)', 'Anna', 'Ben', P.new]);
    expect(select()!.value).toBe('x');
    expect(pick.changed()).toBe(false);
    choose('');
    expect(pick.changed()).toBe(true);
    pick.reset();
    expect(pick.picked()?.id).toBe('x');
  });

  it('shows whose memory a running session has, not to be changed, without asking for the others', () => {
    const {element, text, service, pick, host, show} = mount({mode: 'session', initial: {id: 'a', name: 'Anna', deleted: false}});
    expect(element.querySelector('select')).toBeNull();
    expect(element.querySelector('[data-testid="memory-fixed"]')?.textContent?.trim()).toBe('Anna');
    expect(text()).toContain(P.sessionFixed);
    expect(service.list).not.toHaveBeenCalled();
    pick.choose('b');
    expect(host.changed).not.toHaveBeenCalled();
    host.initial.set({id: 'a', name: 'Anna', deleted: true});
    show();
    expect(text()).toContain('Anna (deleted)');
    expect(text()).toContain(P.sessionDeleted);
    host.initial.set(null);
    show();
    expect(text()).toContain(P.nobody);
  });

  it("sends an officer's half to the officer", () => {
    const {element, text} = mount({mode: 'officer', initial: {id: 'n', name: 'night-shift', deleted: false}});
    expect(element.querySelector('select')).toBeNull();
    expect(text()).toContain('night-shift');
    expect(text()).toContain(P.officer);
    expect(element.querySelector('a')?.getAttribute('href')).toBe('/projects/p1?tab=officers');
  });
});
