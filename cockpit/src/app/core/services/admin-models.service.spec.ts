import {TestBed} from '@angular/core/testing';
import {provideHttpClient} from '@angular/common/http';
import {HttpTestingController, provideHttpClientTesting} from '@angular/common/http/testing';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {AdminModelsService, catalogErrorDetail} from './admin-models.service';
import {ModelService} from './model.service';
import {ReadinessService} from './readiness.service';
import {CatalogModel} from '../models/api.model';
import {environment} from '../environment';

const URL = `${environment.apiUrl}/admin/providers/models`;

function rows(...ids: string[]): CatalogModel[] {
  return ids.map((id) => ({id}) as CatalogModel);
}

describe('AdminModelsService.loadModels', () => {
  let service: AdminModelsService;
  let http: HttpTestingController;

  beforeEach(() => {
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({
      providers: [
        provideHttpClient(),
        provideHttpClientTesting(),
        {provide: ReadinessService, useValue: {load: vi.fn()}},
        {provide: ModelService, useValue: {load: vi.fn()}},
      ],
    });
    service = TestBed.inject(AdminModelsService);
    http = TestBed.inject(HttpTestingController);
  });

  afterEach(() => http.verify());

  it('drops an older reload that answers after a newer one', () => {
    // Two quick toggles race two GETs; the first one's answer must not put the
    // first toggle's state back on screen.
    service.loadModels();
    service.loadModels();
    const [older, newer] = http.match(URL);
    newer.flush(rows('new'));
    older.flush(rows('old'));
    expect(service.models().map((m) => m.id)).toEqual(['new']);
    expect(service.loading()).toBe(false);
  });

  it('keeps the rows on screen when a reload fails', () => {
    service.loadModels();
    http.expectOne(URL).flush(rows('a', 'b'));
    service.loadModels();
    http.expectOne(URL).flush('boom', {status: 500, statusText: 'Server Error'});
    expect(service.models().map((m) => m.id)).toEqual(['a', 'b']);
    expect(service.loading()).toBe(false);
  });
});

describe('AdminModelsService access', () => {
  let service: AdminModelsService;
  let http: HttpTestingController;
  const modelService = {load: vi.fn(), reload: vi.fn()};

  beforeEach(() => {
    TestBed.resetTestingModule();
    modelService.reload.mockClear();
    TestBed.configureTestingModule({
      providers: [
        provideHttpClient(),
        provideHttpClientTesting(),
        {provide: ReadinessService, useValue: {load: vi.fn()}},
        {provide: ModelService, useValue: modelService},
      ],
    });
    service = TestBed.inject(AdminModelsService);
    http = TestBed.inject(HttpTestingController);
  });

  afterEach(() => http.verify());

  it('writes the flag and the whole list in one PUT, then reloads both lists', () => {
    const body = {access: 'restricted' as const, user_ids: ['u-1'], project_ids: ['p-1']};
    service.setModelAccess('row-1', body).subscribe();
    const put = http.expectOne(`${URL}/row-1/access`);
    expect(put.request.method).toBe('PUT');
    expect(put.request.body).toEqual(body);
    put.flush({model_row_id: 'row-1', model_id: 'm', access: 'restricted', users: [], projects: []});
    http.expectOne(URL).flush([]);
    expect(modelService.reload).toHaveBeenCalledTimes(1);
  });

  it('reads one row access list', () => {
    let access: unknown;
    service.getModelAccess('row-1').subscribe((a) => (access = a));
    http.expectOne(`${URL}/row-1/access`).flush({access: 'everyone', users: [], projects: []});
    expect(access).toEqual({access: 'everyone', users: [], projects: []});
  });
});

describe('catalogErrorDetail', () => {
  it("reads a coded refusal's message", () => {
    expect(
      catalogErrorDetail({error: {detail: {code: 'model.default_pinned', message: 'pinned', kinds: ['chat']}}}, 'x'),
    ).toBe('pinned');
    expect(catalogErrorDetail({error: {detail: 'plain'}}, 'x')).toBe('plain');
    expect(catalogErrorDetail({}, 'fallback')).toBe('fallback');
  });
});
