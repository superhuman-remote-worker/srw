import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {of, throwError} from 'rxjs';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import en from '../../../assets/i18n/en.json';
import {AutomationsService} from '../../core/services/automations.service';
import {OfficerMemoryComponent} from './officer-memory.component';

const note = {
  source: 'memory/officers/worker/MEMORY.md', available: true, blob: 'before',
  content: '<b>From mail</b>', limits: {line_characters: 200},
};

function mount(editable = true, available = true) {
  const service = {
    readOfficerMemory: vi.fn().mockReturnValue(of({...note, available})),
    editOfficerMemory: vi.fn().mockReturnValue(of({...note, content: 'Updated', blob: 'after'})),
  };
  TestBed.configureTestingModule({
    imports: [OfficerMemoryComponent, TranslocoTestingModule.forRoot({
      langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true,
    })],
    providers: [{provide: AutomationsService, useValue: service}],
  });
  TestBed.overrideComponent(OfficerMemoryComponent, {set: {
    imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA],
  }});
  const fixture = TestBed.createComponent(OfficerMemoryComponent);
  const component = fixture.componentInstance;
  Object.assign(component, {projectId: signal('project'), name: signal('inbox'), editable: signal(editable)});
  fixture.detectChanges();
  fixture.detectChanges();
  return {service, component, fixture, host: fixture.nativeElement as HTMLElement};
}

describe('officer memory', () => {
  beforeAll(async () => { await ɵresolveComponentResources(() => Promise.resolve('')); });
  afterEach(() => TestBed.resetTestingModule());

  it('renders the source and escaped mail for a member without write access', () => {
    const {host, component, service} = mount(false);
    expect(host.querySelector('pre')?.textContent).toBe(note.content);
    expect(host.querySelector('small')?.textContent).toBe(note.source);
    expect(host.querySelector('b, app-input')).toBeNull();
    component.text.set('Should not save');
    component.save();
    expect(service.editOfficerMemory).not.toHaveBeenCalled();
  });

  it('requires an available file and a specific line to remove', () => {
    const {host, component, service} = mount(true, false);
    expect(host.querySelector('[role=status]')?.textContent).toContain(en.projectOfficers.unavailable);
    component.line.set('From mail');
    component.save(true);
    expect(service.editOfficerMemory).not.toHaveBeenCalled();
  });

  it('saves against the displayed revision, then uses the returned revision', () => {
    const {component, service} = mount();
    component.save(true);
    expect(service.editOfficerMemory).not.toHaveBeenCalled();
    component.line.set('From mail');
    component.text.set('Updated');
    component.save();
    expect(service.editOfficerMemory).toHaveBeenCalledWith(
      'project', 'inbox', {op: 'replace', line: 'From mail', text: 'Updated'}, 'before');
    expect(component.text()).toBe('');
    expect(component.line()).toBe('');
    component.line.set('Updated');
    component.save(true);
    expect(service.editOfficerMemory).toHaveBeenLastCalledWith(
      'project', 'inbox', {op: 'remove', line: 'Updated'}, 'after');
  });

  it('keeps the draft on a concurrent edit and lets the owner refresh', () => {
    const {component, service, fixture} = mount();
    service.editOfficerMemory.mockReturnValue(throwError(() => ({error: {detail: {code: 'stale'}}})));
    component.text.set('Keep this');
    component.save();
    expect(component.error()).toBe(en.projectOfficers.stale);
    service.readOfficerMemory.mockReturnValue(of({...note, blob: 'newer'}));
    component.refresh.update(component.increment);
    fixture.detectChanges();
    expect(component.note()?.blob).toBe('newer');
    expect(component.text()).toBe('Keep this');
    expect(component.busy()).toBe(false);
  });
});
