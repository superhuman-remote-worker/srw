import {provideHttpClient} from '@angular/common/http';
import {HttpTestingController, provideHttpClientTesting} from '@angular/common/http/testing';
import {TestBed} from '@angular/core/testing';
import {afterEach, beforeEach, describe, expect, it} from 'vitest';
import {Grant} from '../models/api.model';
import {AdminGrantsService, ScopeKind} from './admin-grants.service';

const row = (value: unknown): Grant => ({
  key: 'create_datasources', value_json: value, granted_by: null, updated_at: '2026-12-30T00:00:00Z',
});

describe('AdminGrantsService.load', () => {
  let service: AdminGrantsService;
  let http: HttpTestingController;

  beforeEach(() => {
    TestBed.configureTestingModule({providers: [provideHttpClient(), provideHttpClientTesting()]});
    service = TestBed.inject(AdminGrantsService);
    http = TestBed.inject(HttpTestingController);
  });

  afterEach(() => http.verify());

  const request = (kind: ScopeKind) =>
    http.expectOne((r) => r.url.endsWith('/admin/grants') && r.params.get('scope_kind') === kind);

  it('reads the Global rows beside those of a person', () => {
    service.load('user', 'u-1');
    expect(service.globalGrants()).toBeNull();
    const own = request('user');
    expect(own.request.params.get('scope_id')).toBe('u-1');
    own.flush({grants: [row(false)], catalog: {}});
    request('global').flush({grants: [row(true)], catalog: {}});
    expect(service.grants()).toEqual([row(false)]);
    expect(service.globalGrants()).toEqual([row(true)]);
  });

  it('leaves the Global rows unknown when they cannot be read', () => {
    service.load('project', 'p-1');
    request('project').flush({grants: [], catalog: {}});
    request('global').flush('', {status: 500, statusText: 'down'});
    expect(service.globalGrants()).toBeNull();
  });

  it('reads Global once when it is the chosen scope', () => {
    service.load('global', null);
    request('global').flush({grants: [row(true)], catalog: {}});
    expect(service.grants()).toEqual([row(true)]);
  });
});
