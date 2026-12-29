import type {TranslocoService} from '@jsverse/transloco';

import type {IdeSessionStatus} from '../services/api.service';

/**
 * What a person has to know of the files an IDE shows, or null: it was opened
 * from the Git repository, or it is a copy in a workspace of its own, which goes
 * with every change made in it.
 */
export function ideSourceNote(result: IdeSessionStatus, transloco: TranslocoService): string | null {
  const notes: string[] = [];
  if (result.git_fallback) notes.push(transloco.translate('jobs.ide.fromGit'));
  // The IDE of the job's own workspace has no restore, and no end of its own.
  if (result.restore_type && result.expires_at) {
    // From Git it holds only what was pushed, and no folder "repos".
    const copy = result.git_fallback ? 'jobs.ide.copyFromGit' : 'jobs.ide.copy';
    notes.push(transloco.translate(copy, {time: minuteOf(result.expires_at, transloco)}));
  }
  return notes.join(' ') || null;
}

function minuteOf(time: string, transloco: TranslocoService): string {
  return new Date(time).toLocaleString(transloco.getActiveLang(), {dateStyle: 'medium', timeStyle: 'short'});
}
