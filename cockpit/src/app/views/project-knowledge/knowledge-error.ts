import {HttpErrorResponse} from '@angular/common/http';
import {TranslocoService} from '@jsverse/transloco';
import {Note} from '../../core/models/knowledge.model';

interface Refusal {
  code?: string;
  message?: string;
  note?: Note;
  path?: string;
}

export function detail(error: unknown): Refusal {
  return error instanceof HttpErrorResponse ? error.error?.detail ?? {} : {};
}

export function message(error: unknown, i18n: TranslocoService): string {
  const {code, path, message} = detail(error);
  if (code === 'invalid_header' && path) return i18n.translate('knowledge.broken', {path});
  if (code === 'version_changed') return i18n.translate('knowledge.changedAgain');
  return message || i18n.translate('knowledge.failed');
}
