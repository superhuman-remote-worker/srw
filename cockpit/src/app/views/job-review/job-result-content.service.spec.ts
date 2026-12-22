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
  let requests: Map<string, Subject<{blob: Blob; charset: string | null}>>;
  let made: Blob[];
  const settle = () => new Promise((resolve) => setTimeout(resolve));
  const answer = (id: string, blob = new Blob(), charset: string | null = null) =>
    requests.get(id)!.next({blob, charset});

  beforeEach(() => {
    requests = new Map();
    made = [];
    const api = {
      getJobResultItem: vi.fn((_job: string, id: string) => {
        const request = new Subject<{blob: Blob; charset: string | null}>();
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
    answer('a', new Blob(['x']));
    expect(content()).toMatchObject({state: 'ready', text: null});
    expect(service.get(item('a'))).toBe(content);
    expect(requests.size).toBe(1);
  });

  it('never types an object URL as something that could run', async () => {
    const types = {svg: 'image/svg+xml', page: 'text/html', png: 'image/png', none: null};
    for (const [id, mediaType] of Object.entries(types)) service.get(item(id, {mediaType}), true);
    await settle();
    for (const id of Object.keys(types)) answer(id, new Blob(['x'], {type: 'text/html'}));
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
    answer('1');
    answer('2');
    expect(requests.has('4')).toBe(true);
  });

  it('drops an answer that belongs to the previous job, and frees its files', async () => {
    const first = service.get(item('a'));
    service.get(item('b'));
    await settle();
    answer('a');
    service.reset('job-2');
    expect(URL.revokeObjectURL).toHaveBeenCalledWith('blob:1');
    answer('b');
    expect(made.length).toBe(1);
    expect(service.get(item('a'))).not.toBe(first);
  });

  it('reads a text in the encoding the server found', async () => {
    const texts = {latin: 'windows-1252', unknown: 'x-no-such-encoding', none: null};
    const contents = Object.keys(texts).map((id) => service.get(item(id, {preview: 'text'}), true));
    await settle();
    // jsdom's Blob cannot give its bytes.
    const holding = (bytes: Uint8Array) => ({arrayBuffer: async () => bytes}) as unknown as Blob;
    answer('latin', holding(new Uint8Array([0x4d, 0xfc, 0x6c, 0x6c, 0x65, 0x72])), texts.latin);
    answer('unknown', holding(new TextEncoder().encode('Müller')), texts.unknown);
    answer('none', holding(new TextEncoder().encode('Müller')), texts.none);
    await vi.waitFor(() =>
      expect(contents.map((content) => content())).toEqual(
        contents.map(() => expect.objectContaining({state: 'ready', text: 'Müller'})),
      ),
    );
  });

  it('tells whoever wanted to save a file when it cannot be fetched', async () => {
    const [use, failed] = [vi.fn(), vi.fn()];
    service.whenReady(item('a', {preview: null}), use, failed);
    await settle();
    requests.get('a')!.error(new Error('too large'));
    expect(use).not.toHaveBeenCalled();
    expect(failed).toHaveBeenCalledOnce();
  });

  it('offers a failed file again', async () => {
    const content = service.get(item('a'), true);
    await settle();
    requests.get('a')!.error(new Error('gone'));
    expect(content().state).toBe('failed');
    service.retry(item('a'));
    expect(content().state).toBe('loading');
    answer('a');
    expect(content().state).toBe('ready');
  });
});
