import {CUSTOM_ELEMENTS_SCHEMA, Injector, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {Subject, of, throwError} from 'rxjs';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import {ProjectMemoriesService} from '../../core/services/project-memories.service';
import {NewMemory, NewMemoryComponent} from './new-memory.component';
import en from '../../../assets/i18n/en.json';

function mount(copyOf: string | null = null) {
  const service = {create: vi.fn().mockReturnValue(of({id: 'c', name: 'Cara', project_id: 'p1'}))};
  TestBed.configureTestingModule({
    imports: [NewMemoryComponent, TranslocoTestingModule.forRoot({
      langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true,
    })],
    providers: [{provide: ProjectMemoriesService, useValue: service}],
  });
  TestBed.overrideComponent(NewMemoryComponent, {set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]}});
  const fixture = TestBed.createComponent(NewMemoryComponent);
  const component = fixture.componentInstance;
  const form = new NewMemory(fixture.componentRef.injector.get(Injector));
  Object.assign(component, {form: signal(form), projectId: signal('p1'), copyOf: signal(copyOf)});
  const made = vi.fn();
  const existing = vi.fn();
  component.made.subscribe(made);
  component.existing.subscribe(existing);
  fixture.detectChanges();
  return {fixture, form, component, service, made, existing, host: fixture.nativeElement as HTMLElement};
}

describe('a new memory', () => {
  beforeAll(async () => { await ɵresolveComponentResources(() => Promise.resolve('')); });
  afterEach(() => TestBed.resetTestingModule());

  it('is made once from its name, by Enter too, which does not send the form around it', () => {
    const {host, form, service, made, component} = mount();
    component.create();
    expect(service.create).not.toHaveBeenCalled();
    const slow = new Subject<unknown>();
    service.create.mockReturnValue(slow);
    form.type('  Cara ');
    const submitted = vi.fn();
    host.addEventListener('keydown', submitted);
    const enter = new KeyboardEvent('keydown', {key: 'Enter', bubbles: true, cancelable: true});
    host.querySelector('app-input')!.dispatchEvent(enter);
    component.create();
    expect(service.create).toHaveBeenCalledTimes(1);
    expect(service.create).toHaveBeenCalledWith('p1', 'Cara', null);
    expect(enter.defaultPrevented).toBe(true);
    expect(submitted).not.toHaveBeenCalled();
    slow.next({id: 'c', name: 'Cara', project_id: 'p1'});
    expect(made).toHaveBeenCalledWith(expect.objectContaining({id: 'c'}));
    expect(form.name()).toBe('');
  });

  it('takes the text of the one it copies', () => {
    const {form, component, service, host} = mount('a');
    form.type('Anna 2');
    component.create();
    expect(service.create).toHaveBeenCalledWith('p1', 'Anna 2', 'a');
    expect(host.textContent).toContain(en.projectMemories.new.copy);
  });

  it('offers the memory that has the name already', () => {
    const {fixture, form, component, service, host, made, existing} = mount();
    service.create.mockReturnValue(throwError(() => ({
      status: 409, error: {detail: {code: 'memory_name_taken', message: '…', memory: {id: 'a', name: 'Anna'}}},
    })));
    form.type('anna');
    component.create();
    fixture.detectChanges();
    const note = host.querySelector('[data-testid="memory-name-taken"]')!;
    expect(note.textContent).toContain('“Anna”');
    note.querySelector('app-button')!.dispatchEvent(new Event('clicked'));
    expect(existing).toHaveBeenCalledWith({id: 'a', name: 'Anna'});
    expect(made).not.toHaveBeenCalled();
    form.type('anna b');
    fixture.detectChanges();
    expect(host.querySelector('[data-testid="memory-name-taken"]')).toBeNull();
  });

  it('says why a name is refused, and keeps it to be corrected', () => {
    const {fixture, form, component, service, host} = mount();
    service.create.mockReturnValue(throwError(() => ({
      status: 422, error: {detail: {code: 'memory_name_invalid', message: 'English from the server'}},
    })));
    form.type('a/b');
    component.create();
    fixture.detectChanges();
    expect(host.querySelector('[role=alert]')?.textContent).toContain(en.errors.code.memory_name_invalid);
    expect(form.name()).toBe('a/b');
    expect(form.busy()).toBe(false);
  });
});
