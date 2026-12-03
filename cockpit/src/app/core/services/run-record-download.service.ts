import {HttpErrorResponse} from '@angular/common/http';
import {Injectable, inject, signal} from '@angular/core';
import {TranslocoService} from '@jsverse/transloco';
import {firstValueFrom} from 'rxjs';

import {AppToastService} from '../../ui/toast';
import {ApiService, RunRecordKind} from './api.service';
import {ErrorMessageService} from './error-message.service';

/**
 * The name to save a run record under: the server's `Content-Disposition`
 * filename (RFC 6266, `filename*` before `filename`), else
 * `run-record-<id>.json`. The header is unreadable cross-origin unless the
 * server exposes it, so the fallback is the server's own name.
 */
export function runRecordFileName(disposition: string | null, id: string): string {
  const fallback = `run-record-${id}.json`;
  if (!disposition) return fallback;
  let name: string | undefined;
  const extended = /filename\*\s*=\s*[^']*'[^']*'([^;\s]+)/i.exec(disposition);
  if (extended) {
    try {
      name = decodeURIComponent(extended[1]);
    } catch {
      name = undefined;
    }
  }
  if (!name) {
    const plain = /filename\s*=\s*(?:"([^"]*)"|([^;\s]+))/i.exec(disposition);
    name = plain?.[1] ?? plain?.[2];
  }
  // A name, never a path.
  const base = name?.split(/[\\/]/).pop()?.trim();
  return base && !base.startsWith('.') ? base : fallback;
}

/**
 * Saves the run record of a job or a session to the user's device: one
 * canonical JSON document of everything SRW recorded about how the work ran.
 *
 * The bytes are saved as the API sent them (a blob, never parsed and
 * re-serialised), so the file's SHA-256 matches the record's digest. The
 * job row menu and the session settings pane both call this; `isDownloading`
 * lets each disable its action while a fetch is in flight.
 */
@Injectable({providedIn: 'root'})
export class RunRecordDownloadService {
  private readonly api = inject(ApiService);
  private readonly toast = inject(AppToastService);
  private readonly transloco = inject(TranslocoService);
  private readonly errors = inject(ErrorMessageService);

  /** `kind:id` of every record being fetched. */
  private readonly pending = signal<ReadonlySet<string>>(new Set());

  isDownloading(kind: RunRecordKind, id: string): boolean {
    return this.pending().has(`${kind}:${id}`);
  }

  /** True once the file was handed to the browser; false when it was not (and why is toasted). */
  async download(kind: RunRecordKind, id: string): Promise<boolean> {
    const key = `${kind}:${id}`;
    if (this.pending().has(key)) return false;
    this.setPending(key, true);
    try {
      const response = await firstValueFrom(this.api.downloadRunRecord(kind, id));
      if (!response.body) throw new Error('The run record response had no body.');
      const url = URL.createObjectURL(response.body);
      const link = document.createElement('a');
      link.href = url;
      link.download = runRecordFileName(response.headers.get('Content-Disposition'), id);
      link.click();
      // Let the browser start reading it, then release the object URL.
      setTimeout(() => URL.revokeObjectURL(url), 60_000);
      return true;
    } catch (error) {
      this.report(error);
      return false;
    } finally {
      this.setPending(key, false);
    }
  }

  private report(error: unknown): void {
    const status = error instanceof HttpErrorResponse ? error.status : null;
    if (status === 404) {
      // Unknown work, or an orchestrator from before run records.
      this.toast.warning(this.transloco.translate('errors.runRecord.notAvailable'));
    } else if (status === 503) {
      this.toast.warning(this.transloco.translate('errors.runRecord.auditStoreUnreachable'));
    } else if (status !== null) {
      this.toast.danger(this.errors.translate(error, 'errors.runRecord.downloadFailed'));
    } else {
      this.toast.danger(this.transloco.translate('errors.runRecord.downloadFailed'));
    }
  }

  private setPending(key: string, on: boolean): void {
    const next = new Set(this.pending());
    if (on) next.add(key);
    else next.delete(key);
    this.pending.set(next);
  }
}
