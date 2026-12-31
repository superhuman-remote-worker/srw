import {HttpTestingController, provideHttpClientTesting} from '@angular/common/http/testing';
import {provideHttpClient} from '@angular/common/http';
import {TestBed} from '@angular/core/testing';
import {afterEach, beforeEach, expect, it, vi} from 'vitest';
import {environment} from '../environment';
import {SessionSearchService} from './session-search.service';

let service: SessionSearchService;
let http: HttpTestingController;

beforeEach(() => {
  TestBed.configureTestingModule({providers: [provideHttpClient(), provideHttpClientTesting()]});
  service = TestBed.inject(SessionSearchService);
  http = TestBed.inject(HttpTestingController);
});
afterEach(() => http.verify());

it('sends the text in the body, not in the URL', () => {
  service.sessions('secret words', 'others', 5).subscribe();
  const {request} = http.expectOne(`${environment.apiUrl}/sessions/search`);
  expect(request.method).toBe('POST');
  expect(request.urlWithParams).not.toContain('secret');
  expect(request.body).toEqual({query: 'secret words', scope: 'others', limit: 5});
});

it('asks for the jobs people and sessions started, the text in the body too', () => {
  service.jobs('secret words', 5).subscribe();
  const {request} = http.expectOne(`${environment.apiUrl}/jobs/search`);
  expect(request.method).toBe('POST');
  expect(request.urlWithParams).not.toContain('secret');
  expect(request.body).toEqual({query: 'secret words', origin: ['user', 'session'], limit: 5});
});

it('lets a failure through', () => {
  const failed = vi.fn();
  service.jobs('x', 5).subscribe({error: failed});
  http.expectOne((r) => r.url.endsWith('/jobs/search')).flush('no', {status: 500, statusText: 'x'});
  expect(failed).toHaveBeenCalledOnce();
});
