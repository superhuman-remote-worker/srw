import {TestBed} from '@angular/core/testing';
import {Subject} from 'rxjs';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';

import {ApiService} from '../../core/services/api.service';
import type {DeskItem} from './job-result-presentation';
import {JobResultContentService} from './job-result-content.service';

const item = (id: string, overrides: Partial<DeskItem> = {}): DeskItem => ({
  id,
  group: 'evidence',
  name: id,
  path: '',
  state: 'ok',
  noteKey: null,
  preview: 'image',
  downloadable: true,
  icon: 'image',
  mediaType: 'image/png',
  byteSize: 10,
  fileCount: null,
  width: null,
  height: null,
  collected: false,
  ...overrides,
});

describe('JobResultContentService', () => {
  let service: JobResultContentService;
  let requests: Map<string, Subject<Blob>>;
  let made: Blob[];
  const settle = () => new Promise((resolve) => setTimeout(resolve));

  beforeEach(() => {
    requests = new Map();
    made = [];
    const api = {
      getJobResultItem: vi.fn((_job: string, id: string) => {
        const request = new Subject<Blob>();
        requests.set(id, request);
        return request;
      }),
    };
    vi.stubGlobal('URL', Object.assign(Object.create(URL), {
      createObjectURL: vi.fn((blob: Blob) => `blob:${made.push(blob)}`),
      revokeObjectURL: vi.fn(),
    }));
    TestBed.configureTestingModule({
      providers: [JobResultContentService, {provide: ApiService, useValue: api}],
    });
    service = TestBed.inject(JobResultContentService);
    service.reset('job-1');
  });

  afterEach(() => vi.unstubAllGlobals());

  it('fetches an item once and keeps it', async () => {
    const content = service.get(item('a'));
    expect(content().state).toBe('loading');
    await settle();
    requests.get('a')!.next(new Blob(['x']));
    expect(content()).toMatchObject({state: 'ready', text: null});
    expect(service.get(item('a'))).toBe(content);
    expect(requests.size).toBe(1);
  });

  it('never types an object URL as something that could run', async () => {
    const types = {svg: 'image/svg+xml', page: 'text/html', png: 'image/png', none: null};
    for (const [id, mediaType] of Object.entries(types)) service.get(item(id, {mediaType}), true);
    await settle();
    for (const id of Object.keys(types)) requests.get(id)!.next(new Blob(['x'], {type: 'text/html'}));
    expect(made.map((blob) => blob.type)).toEqual([
      'application/octet-stream', 'application/octet-stream', 'image/png', 'application/octet-stream',
    ]);
  });

  it('lets the opened item past waiting thumbnails', async () => {
    for (const id of ['1', '2', '3', '4', '5']) service.get(item(id));
    await settle();
    expect([...requests.keys()]).toEqual(['1', '2', '3']);
    service.get(item('5'), true);
    await settle();
    expect([...requests.keys()]).toEqual(['1', '2', '3', '5']);
    requests.get('1')!.next(new Blob());
    requests.get('2')!.next(new Blob());
    expect(requests.has('4')).toBe(true);
  });

  it('drops an answer that belongs to the previous job, and frees its files', async () => {
    const first = service.get(item('a'));
    service.get(item('b'));
    await settle();
    requests.get('a')!.next(new Blob());
    service.reset('job-2');
    expect(URL.revokeObjectURL).toHaveBeenCalledWith('blob:1');
    requests.get('b')!.next(new Blob());
    expect(made.length).toBe(1);
    expect(service.get(item('a'))).not.toBe(first);
  });

  it('offers a failed file again', async () => {
    const content = service.get(item('a'), true);
    await settle();
    requests.get('a')!.error(new Error('gone'));
    expect(content().state).toBe('failed');
    service.retry(item('a'));
    expect(content().state).toBe('loading');
    requests.get('a')!.next(new Blob());
    expect(content().state).toBe('ready');
  });
});
