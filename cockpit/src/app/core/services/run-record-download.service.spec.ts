import {provideHttpClient} from '@angular/common/http';
import {HttpTestingController, provideHttpClientTesting} from '@angular/common/http/testing';
import {TestBed} from '@angular/core/testing';
import {TranslocoService} from '@jsverse/transloco';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';

import {AppToastService} from '../../ui/toast';
import {ApiService} from './api.service';
import {ErrorMessageService} from './error-message.service';
import {RunRecordDownloadService, runRecordFileName} from './run-record-download.service';

/** A body that parsing and re-serialising would change (`1.0e2` → `100`,
 *  pretty-printing), with multi-byte UTF-8: the saved bytes must equal it. */
const RECORD = '{"digest":"sha256:ab","n":1.0e2,"name":"Größe ✓"}';

/** The bytes of a blob, as plain numbers (jsdom's and Node's typed arrays
 *  live in different realms and never compare equal). */
function bytesOf(blob: Blob): Promise<number[]> {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(Array.from(new Uint8Array(reader.result as ArrayBuffer)));
    reader.onerror = () => reject(reader.error);
    reader.readAsArrayBuffer(blob);
  });
}

describe('RunRecordDownloadService', () => {
  let http: HttpTestingController;
  let toast: {danger: ReturnType<typeof vi.fn>; warning: ReturnType<typeof vi.fn>};
  let saved: {href: string; download: string}[];
  let objectBlobs: Blob[];

  beforeEach(() => {
    toast = {danger: vi.fn(), warning: vi.fn()};
    saved = [];
    objectBlobs = [];
    vi.spyOn(URL, 'createObjectURL').mockImplementation((blob: Blob | MediaSource) => {
      objectBlobs.push(blob as Blob);
      return 'blob:record';
    });
    vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => undefined);
    vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function (
      this: HTMLAnchorElement,
    ) {
      saved.push({href: this.href, download: this.download});
    });
    TestBed.configureTestingModule({
      providers: [
        provideHttpClient(),
        provideHttpClientTesting(),
        {provide: AppToastService, useValue: toast},
        {provide: TranslocoService, useValue: {translate: (key: string) => key}},
        {
          provide: ErrorMessageService,
          useValue: {translate: (_e: unknown, fallback: string) => `translated:${fallback}`},
        },
      ],
    });
    http = TestBed.inject(HttpTestingController);
  });

  afterEach(() => {
    http.verify();
    vi.restoreAllMocks();
    TestBed.resetTestingModule();
  });

  it.each([
    ['job', 'job-1', '/jobs/job-1/run-record'],
    ['session', 'thread-1', '/persistent/threads/thread-1/run-record'],
  ] as const)('fetches a %s record as a blob and saves its bytes untouched', async (kind, id, path) => {
    const service = TestBed.inject(RunRecordDownloadService);
    const body = new Blob([new TextEncoder().encode(RECORD)], {type: 'application/json'});

    const done = service.download(kind, id);
    const request = http.expectOne((r) => r.url.endsWith(path));
    expect(request.request.method).toBe('GET');
    expect(request.request.responseType).toBe('blob');
    expect(service.isDownloading(kind, id)).toBe(true);
    request.flush(body, {
      headers: {'Content-Disposition': `attachment; filename="run-record-${id}.json"`},
    });

    expect(await done).toBe(true);
    expect(service.isDownloading(kind, id)).toBe(false);
    expect(saved).toEqual([{href: 'blob:record', download: `run-record-${id}.json`}]);
    expect(objectBlobs).toHaveLength(1);
    expect(await bytesOf(objectBlobs[0])).toEqual(Array.from(new TextEncoder().encode(RECORD)));
    expect(toast.danger).not.toHaveBeenCalled();
    expect(toast.warning).not.toHaveBeenCalled();
  });

  it('ignores a second click while the first fetch is running', async () => {
    const service = TestBed.inject(RunRecordDownloadService);

    const first = service.download('job', 'job-1');
    expect(await service.download('job', 'job-1')).toBe(false);
    http.expectOne((r) => r.url.endsWith('/jobs/job-1/run-record')).flush(new Blob(['{}']));

    expect(await first).toBe(true);
    expect(saved).toHaveLength(1);
  });

  it.each([
    [404, 'Not Found', 'warning', 'errors.runRecord.notAvailable'],
    [503, 'Service Unavailable', 'warning', 'errors.runRecord.auditStoreUnreachable'],
    [500, 'Internal Server Error', 'danger', 'translated:errors.runRecord.downloadFailed'],
  ] as const)('says why on a %s and saves nothing', async (status, statusText, tone, message) => {
    const service = TestBed.inject(RunRecordDownloadService);

    const done = service.download('session', 'thread-1');
    http
      .expectOne((r) => r.url.endsWith('/persistent/threads/thread-1/run-record'))
      .flush(new Blob(['{"detail":"x"}']), {status, statusText});

    expect(await done).toBe(false);
    expect(saved).toEqual([]);
    expect(toast[tone]).toHaveBeenCalledWith(message);
    expect(service.isDownloading('session', 'thread-1')).toBe(false);
  });
});

describe('runRecordFileName', () => {
  it('takes the server name, else run-record-<id>.json', () => {
    expect(runRecordFileName('attachment; filename="run-record-j1.json"', 'j1')).toBe(
      'run-record-j1.json',
    );
    expect(runRecordFileName("attachment; filename*=UTF-8''r%C3%A9cord.json", 'j1')).toBe(
      'récord.json',
    );
    expect(runRecordFileName('attachment; filename=plain.json', 'j1')).toBe('plain.json');
    expect(runRecordFileName(null, 'j1')).toBe('run-record-j1.json');
    expect(runRecordFileName('attachment', 'j1')).toBe('run-record-j1.json');
    expect(runRecordFileName('attachment; filename="../../.bashrc"', 'j1')).toBe(
      'run-record-j1.json',
    );
    expect(runRecordFileName('attachment; filename="a/b/c.json"', 'j1')).toBe('c.json');
  });
});
