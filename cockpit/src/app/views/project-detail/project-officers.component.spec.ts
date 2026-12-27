import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {DatePipe} from '@angular/common';
import {TestBed} from '@angular/core/testing';
import {provideRouter, Router, RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {of, throwError} from 'rxjs';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import en from '../../../assets/i18n/en.json';
import {AutomationsService} from '../../core/services/automations.service';
import {ProjectOfficersComponent} from './project-officers.component';

const officer = {
  name: 'night-shift', state: 'Active', waiting_run: true,
  wake: {automation_id: 'check', enabled: true, schedule: {cron: '7-59/15 * * * *', timezone: 'UTC'},
         last_job_id: 'job-1', last_job_status: 'completed', last_outcome: 'no_wake'},
  worker: {automation_id: 'work', enabled: true, last_job_id: 'job-2', last_job_status: 'processing'},
};

function mount(manage = true, rows = [officer]) {
  const service = {
    listOfficers: vi.fn().mockReturnValue(of({
      officers: rows, permissions: {manage, run: manage, create: manage, talk: true},
    })),
    setupOfficer: vi.fn().mockReturnValue(of(officer)),
    setOfficerHold: vi.fn().mockReturnValue(of(officer)),
    talkToOfficer: vi.fn().mockReturnValue(of({thread_id: 'session-id'})),
    runNow: vi.fn().mockReturnValue(of({queued: true})),
  };
  TestBed.configureTestingModule({
    imports: [ProjectOfficersComponent, TranslocoTestingModule.forRoot({
      langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true,
    })],
    providers: [provideRouter([]), {provide: AutomationsService, useValue: service}],
  });
  TestBed.overrideComponent(ProjectOfficersComponent, {set: {
    imports: [DatePipe, RouterLink, TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA],
  }});
  const fixture = TestBed.createComponent(ProjectOfficersComponent);
  Object.assign(fixture.componentInstance, {
    projectId: signal('project-1'),
  });
  fixture.detectChanges();
  fixture.detectChanges();
  return {fixture, service, component: fixture.componentInstance, host: fixture.nativeElement as HTMLElement};
}

describe('project officers', () => {
  beforeAll(async () => { await ɵresolveComponentResources(() => Promise.resolve('')); });
  afterEach(() => TestBed.resetTestingModule());

  it('lets members read both runs without offering owner controls', () => {
    const {host} = mount(false);
    expect(host.textContent).toContain('night-shift');
    expect(host.textContent).toContain(en.projectOfficers.noWake);
    expect(host.textContent).toContain(en.projectOfficers.queued);
    expect(host.querySelector('a[href="/jobs/job-2"]')).toBeTruthy();
    expect(host.querySelector('[role=note]')).toBeNull();
    expect(host.querySelector('app-input, [data-action="hold"], [data-action="run"]')).toBeNull();
  });

  it('lets a member talk without releasing a held officer', () => {
    const {host, service} = mount(false, [{...officer, state: 'Held'}]);
    const navigate = vi.spyOn(TestBed.inject(Router), 'navigate').mockResolvedValue(true);
    host.querySelector('[data-action="talk"]')!.dispatchEvent(new Event('clicked'));
    expect(service.talkToOfficer).toHaveBeenCalledWith('project-1', 'night-shift');
    expect(navigate).toHaveBeenCalledWith(['/sessions', 'session-id']);
    expect(service.setOfficerHold).not.toHaveBeenCalled();
  });

  it('links each half to its own editor and holds only the named officer', () => {
    const {host, service} = mount();
    expect(host.querySelector('a[href="/automations?automation=check"]')).toBeTruthy();
    expect(host.querySelector('a[href="/automations?automation=work"]')).toBeTruthy();
    host.querySelector('[data-action="hold"]')!.dispatchEvent(new Event('clicked'));
    expect(service.setOfficerHold).toHaveBeenCalledWith('project-1', 'night-shift', true);
    expect(service.listOfficers).toHaveBeenCalledTimes(2);
  });

  it('does not overwrite an existing officer through the setup form', () => {
    const {component, service} = mount();
    for (const name of ['', 'bad/name', 'night-shift']) {
      component.name.set(name);
      component.setup();
    }
    expect(service.setupOfficer).not.toHaveBeenCalled();
    component.name.set('assistant');
    component.setup();
    expect(service.setupOfficer).toHaveBeenCalledWith('project-1', 'assistant');
  });

  it('shows a refusal and never starts a held worker', () => {
    const {service, host, fixture} = mount(true, [{...officer, state: 'Held'}]);
    expect(host.querySelector('[data-action="run"]')).toBeNull();
    service.setOfficerHold.mockReturnValue(throwError(() => ({error: {detail: 'Restore the project first.'}})));
    host.querySelector('[data-action="hold"]')!.dispatchEvent(new Event('clicked'));
    fixture.detectChanges();
    expect(host.textContent).toContain('Restore the project first.');
  });

  it('says when the worker leaves the project knowledge out, in its own words', () => {
    const {host} = mount(false, [{...officer, warnings: [
      {code: 'project_knowledge_not_selected', message: 'from the server', connector_name: 'Home notes'},
      {code: 'something_newer', message: 'Said by a newer server.'},
    ]} as typeof officer]);
    const notes = [...host.querySelectorAll('[role=note]')].map(note => note.textContent);
    expect(notes).toHaveLength(2);
    expect(notes[0]).toContain('“Home notes”');
    expect(notes[0]).not.toContain('from the server');
    expect(notes[1]).toContain('Said by a newer server.');
  });
});
