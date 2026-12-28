import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {of} from 'rxjs';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import en from '../../../assets/i18n/en.json';
import type {EligibleDatasource, WorkMemory} from '../../core/models/api.model';
import {ProjectMemoriesService} from '../../core/services/project-memories.service';
import type {MemoryPickMode} from '../memories/memory-pick.component';
import {DatasourcesGroupComponent, isMemoryConnector} from './datasources-group.component';

/**
 * The project's memories in the list of connectors: a choice of one of them,
 * beside the rows with a checkbox. The pick is sent as `memory`; the
 * connector's own ID is not, except where a running session has it.
 */
const P1 = '11111111-1111-1111-1111-111111111111';
function ds(id: string, type: string, extra: Partial<EligibleDatasource> = {}): EligibleDatasource {
  return {
    id, name: id, type, description: null, connection_url: null, cli_hint: null,
    default_branch: null, job_id: null, created_at: '', updated_at: '', default_selected: false, ...extra,
  } as EligibleDatasource;
}
const MEMORY = ds('memory', 'project_memory', {name: 'Family Memory', managed_key: `project-memory:${P1}`});
const KB = ds('kb', 'kb', {managed_key: `project-kb:${P1}`, default_selected: true});
const PG = ds('pg', 'postgresql');
const ANNA = {id: 'a', name: 'Anna'};

function mount(options: {
  rows?: EligibleDatasource[]; mode?: MemoryPickMode; memory?: WorkMemory | null; initial?: string[] | null;
  disabled?: boolean; memoryDisabled?: boolean | null;
} = {}) {
  const list = vi.fn().mockReturnValue(of({
    memories: [ANNA], available: true, reason: null, reason_text: null, shared: true,
    permissions: {create: true, write: true, manage: true},
  }));
  TestBed.configureTestingModule({
    imports: [DatasourcesGroupComponent, TranslocoTestingModule.forRoot({
      langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true,
    })],
    providers: [{provide: ProjectMemoriesService, useValue: {list}}],
  });
  TestBed.overrideComponent(DatasourcesGroupComponent, {set: {
    imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA],
  }});
  const fixture = TestBed.createComponent(DatasourcesGroupComponent);
  const component = fixture.componentInstance;
  const context = signal('projects:p1');
  const inputs: Record<string, unknown> = {
    datasources: signal(options.rows ?? [KB, MEMORY, PG]), contextKey: context, searchable: signal(true),
    memoryMode: signal(options.mode ?? 'choose'), memory: signal(options.memory ?? null),
    initialSelectedIds: signal(options.initial ?? null),
    disabled: signal(options.disabled ?? false), memoryDisabled: signal(options.memoryDisabled ?? null),
  };
  for (const [name, value] of Object.entries(inputs)) Object.defineProperty(component, name, {value});
  const settings = vi.fn();
  const memory = vi.fn();
  component.settingsChange.subscribe(settings);
  component.memoryChange.subscribe(memory);
  fixture.detectChanges();
  return {fixture, component, context, list, settings, memory, host: fixture.nativeElement as HTMLElement};
}

describe("DatasourcesGroupComponent the project's memories", () => {
  beforeAll(async () => { await ɵresolveComponentResources(() => Promise.resolve('')); });
  afterEach(() => TestBed.resetTestingModule());

  it('knows the memory connector by its managed key, not by its type alone', () => {
    expect(isMemoryConnector(MEMORY)).toBe(true);
    expect(isMemoryConnector(ds('own', 'project_memory'))).toBe(false);
    expect(isMemoryConnector(KB)).toBe(false);
  });

  it('draws it as a choice, not as a row with a checkbox, and picks nobody', () => {
    const {host, component, list} = mount();
    expect(host.querySelector('app-memory-pick')).toBeTruthy();
    expect([...host.querySelectorAll('.ds-name')].map((n) => n.textContent?.trim())).toEqual(['kb', 'pg']);
    expect(host.querySelectorAll('input[type=checkbox]')).toHaveLength(2);
    expect(component.getMemory()).toBeNull();
    expect(component.getSelectedIds()).toEqual(['kb']);
    expect(component.modifiedCount()).toBe(0);
    expect(list).toHaveBeenCalledWith(P1);
  });

  it('asks for no memories where the project has no such connector', () => {
    const {host, list} = mount({rows: [KB, PG]});
    expect(host.querySelector('app-memory-pick')).toBeNull();
    expect(list).not.toHaveBeenCalled();
  });

  it('gives the pick apart from the connectors: its own ID is not among them', () => {
    const {component, memory, settings} = mount();
    component.memoryPick.choose('a');
    expect(component.getMemory()).toEqual(ANNA);
    expect(component.getSelectedIds()).toEqual(['kb']);
    // It counts as attached (the server attaches it), and as a change.
    expect(component.selectedList().map((d) => d.id)).toEqual(['kb', 'memory']);
    expect(component.modifiedCount()).toBe(1);
    expect(memory).toHaveBeenCalledTimes(1);
    expect(settings).not.toHaveBeenCalled();
  });

  it('is left out of "select all", and is no row to toggle', () => {
    const {component} = mount();
    component.toggleAll();
    expect(component.getSelectedIds()).toEqual(['kb', 'pg']);
    expect(component.allSelected()).toBe(true);
    expect(component.getMemory()).toBeNull();
    component.toggle('memory');
    expect(component.getSelectedIds()).toEqual(['kb', 'pg']);
  });

  it('does not take the connector along from an ended session', () => {
    const {component} = mount({initial: ['kb', 'memory']});
    expect(component.getSelectedIds()).toEqual(['kb']);
    expect(component.getMemory()).toBeNull();
    expect(component.modifiedCount()).toBe(0);
  });

  it('forgets the pick with the context, and with a reset', () => {
    const {component, context} = mount();
    component.memoryPick.choose('a');
    context.set('projects:p2');
    expect(component.getMemory()).toBeNull();
    component.memoryPick.choose('a');
    component.resetAll();
    expect(component.getMemory()).toBeNull();
  });

  it('counts a memory alone as something attached', () => {
    const {component} = mount();
    component.toggle('kb');
    expect(component.nothingAttached()).toBe(true);
    component.memoryPick.choose('a');
    expect(component.nothingAttached()).toBe(false);
  });

  it('follows the search and the Attached filter', () => {
    const {component} = mount();
    component.query.set('post');
    expect(component.memoryVisible()).toBe(false);
    component.query.set('memory');
    expect(component.memoryVisible()).toBe(true);
    component.query.set('');
    component.onlyAttached.set(true);
    expect(component.memoryVisible()).toBe(false);
    component.memoryPick.choose('a');
    expect(component.memoryVisible()).toBe(true);
  });

  it('keeps the connector of a running session among the ids, so that a save does not take it away', () => {
    const {component, list} = mount({
      mode: 'session', memory: {...ANNA, deleted: false}, initial: ['kb', 'memory'],
    });
    expect(component.getSelectedIds()).toEqual(['kb', 'memory']);
    component.toggle('pg');
    expect(component.getSelectedIds()).toEqual(['kb', 'pg', 'memory']);
    expect(list).not.toHaveBeenCalled();
    TestBed.resetTestingModule();
    // One without a memory has nothing to keep.
    expect(mount({mode: 'session', initial: ['kb']}).component.getSelectedIds()).toEqual(['kb']);
  });

  it('can be picked where the other connectors are locked', () => {
    const locked = (options: Parameters<typeof mount>[0]) => {
      const row = mount(options).host.querySelector('app-memory-pick') as unknown as {disabled: boolean};
      TestBed.resetTestingModule();
      return row.disabled;
    };
    expect(locked({disabled: true})).toBe(true);
    expect(locked({disabled: true, memoryDisabled: false})).toBe(false);
    expect(locked({disabled: false, memoryDisabled: true})).toBe(true);
  });
});
