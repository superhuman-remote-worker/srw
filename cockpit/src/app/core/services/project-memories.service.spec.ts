import {provideHttpClient} from '@angular/common/http';
import {HttpTestingController, provideHttpClientTesting} from '@angular/common/http/testing';
import {TestBed} from '@angular/core/testing';
import {afterEach, beforeEach, describe, expect, it} from 'vitest';
import {environment} from '../environment';
import {
  PROJECT_MEMORY_SECTIONS,
  ProjectMemoriesService,
  memoryLink,
  projectMemorySections,
  takenMemory,
} from './project-memories.service';

const BASE = `${environment.apiUrl}/projects/p1/memories`;

describe('ProjectMemoriesService', () => {
  let service: ProjectMemoriesService;
  let http: HttpTestingController;

  beforeEach(() => {
    TestBed.configureTestingModule({providers: [provideHttpClient(), provideHttpClientTesting()]});
    service = TestBed.inject(ProjectMemoriesService);
    http = TestBed.inject(HttpTestingController);
  });
  afterEach(() => http.verify());

  function sent(method: string, url: string) {
    return http.expectOne((request) => request.method === method && request.urlWithParams === url);
  }

  it('lists, makes, copies, renames and deletes under the project', () => {
    service.list('p1').subscribe();
    sent('GET', BASE).flush({});
    service.create('p1', 'Anna').subscribe();
    expect(sent('POST', BASE).request.body).toEqual({name: 'Anna'});
    service.create('p1', 'Ben', 'm1').subscribe();
    expect(sent('POST', BASE).request.body).toEqual({name: 'Ben', copy_of: 'm1'});
    service.rename('p1', 'm1', 'Anna B.').subscribe();
    expect(sent('PATCH', `${BASE}/m1`).request.body).toEqual({name: 'Anna B.'});
    service.delete('p1', 'm1').subscribe();
    sent('DELETE', `${BASE}/m1`);
  });

  it("reads and changes one memory's text as the shared editor asks for it", () => {
    const source = service.source('p1', 'm1');
    void source.get();
    sent('GET', `${BASE}/m1`).flush({});
    void source.edit([{op: 'remove', line: '- x'}], 'blob1');
    expect(sent('POST', `${BASE}/m1/edits`).request.body).toEqual({
      operations: [{op: 'remove', line: '- x'}], base_blob: 'blob1',
    });
    void source.history(2);
    sent('GET', `${BASE}/m1/history?page=2`).flush({page: 2, entries: []});
    void source.version('abc1234');
    sent('GET', `${BASE}/m1/history/abc1234`).flush({});
    void source.restore(null);
    expect(sent('POST', `${BASE}/m1/restore`).request.body).toEqual({commit: null});
  });
});

describe('what the pages read of a memory', () => {
  it('knows the headings, and the first one of an older file', () => {
    expect(projectMemorySections('## How to work\n- a')).toEqual(PROJECT_MEMORY_SECTIONS);
    expect(projectMemorySections('')).toEqual(PROJECT_MEMORY_SECTIONS);
    expect(projectMemorySections('## About the officer\n- a')).toEqual([
      'About the officer', 'Handled work', 'Open work', 'References',
    ]);
    // A line that only mentions it is no heading.
    expect(projectMemorySections('- About the officer')).toEqual(PROJECT_MEMORY_SECTIONS);
  });

  it('finds the memory that has a taken name in the refusal, and only there', () => {
    const refusal = (detail: unknown) => ({error: {detail}});
    const memory = {id: 'm1', name: 'Anna'};
    expect(takenMemory(refusal({code: 'memory_name_taken', message: '…', memory}))).toEqual(memory);
    expect(takenMemory(refusal({code: 'memory_name_taken', memory: null}))).toBeNull();
    expect(takenMemory(refusal({code: 'memory_name_invalid', memory}))).toBeNull();
    expect(takenMemory(refusal('Not here'))).toBeNull();
    expect(takenMemory(null)).toBeNull();
  });

  it('links to the memory in the Memories tab of its project', () => {
    expect(memoryLink('p1', 'm1')).toEqual({
      commands: ['/projects', 'p1'], queryParams: {tab: 'memories', memory: 'm1'},
    });
  });
});
