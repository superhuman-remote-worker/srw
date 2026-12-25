/**
 * Files of a session's cloud folders that were not uploaded when it ended.
 *
 * End waits for them: it answers `409 cloud_uploads_pending` with their names
 * until they are uploaded, or until the person ends the session anyway
 * (`force=true`). What a forced End went on without is in its answer
 * (`lost_uploads`) and on the thread (`metadata.cloud_uploads_lost`). So is,
 * while the session runs, what a message put aside of a folder that was
 * detached.
 */
export interface CloudUploads {
  /** The folder's name under `cloud/`. */
  folder: string;
  /** How many files; null when the folder could not say. */
  count: number | null;
  /** The first of their names, inside the folder. */
  files: string[];
  /** Where the home folder still has them: the files of a folder that was
   *  detached are put aside there. A Delete takes the home folder too, and its
   *  answer may still name the place. */
  keptIn?: string;
  /** Nothing is lost: the next message to the session uploads them. */
  waits?: true;
  /** Nothing uploads them any more (only in the question of a Delete). */
  givenUp?: true;
}

type Translate = (key: string, params?: Record<string, unknown>) => string;

/** How many names a dialog or a toast lists before "and N more". */
const SHOWN_FILES = 5;

export function cloudUploadsFrom(value: unknown): CloudUploads[] {
  if (!Array.isArray(value)) return [];
  return value
    .filter((row): row is Record<string, unknown> => !!row && typeof row === 'object')
    .map((row) => ({
      folder: typeof row['folder'] === 'string' ? row['folder'] : '',
      count: typeof row['count'] === 'number' ? row['count'] : null,
      files: Array.isArray(row['files'])
        ? row['files'].filter((name): name is string => typeof name === 'string')
        : [],
      ...(typeof row['kept_in'] === 'string' && row['kept_in'] ? { keptIn: row['kept_in'] } : {}),
      ...(row['waits'] === true ? { waits: true as const } : {}),
      ...(row['given_up'] === true ? { givenUp: true as const } : {}),
    }));
}

/** The files an End or Delete still waits for, or null for another error. */
export function cloudUploadsPending(err: unknown): CloudUploads[] | null {
  const failure = err as {
    status?: unknown;
    error?: { detail?: { code?: unknown; folders?: unknown } };
  } | null;
  if (failure?.status !== 409 || failure.error?.detail?.code !== 'cloud_uploads_pending') {
    return null;
  }
  return cloudUploadsFrom(failure.error.detail.folders);
}

/** What to ask before an End or Delete that gives those files up. A folder
 *  that gave no answer may have files or not: when none gave one, the question
 *  names nothing. */
export function cloudUploadsQuestionKey(action: 'end' | 'delete', folders: CloudUploads[]): string {
  const known = folders.some(({ count, files }) => count !== null || files.length > 0);
  if (action === 'end') {
    return known ? 'sessions.confirmEndUploads' : 'sessions.confirmEndUploadsUnknown';
  }
  return known ? 'sessions.confirmDeleteUploads' : 'sessions.confirmDeleteUploadsUnknown';
}

/** What a Delete asks that was refused with `409 cloud_uploads_pending`: the
 *  question for the files that still upload, or null, and `more` for those that
 *  waiting does not save. */
export function deleteUploadsQuestion(
  err: unknown,
  translate: Translate,
): {messageKey: string | null; files: string; more: string[]} {
  const {folders, stopped} = refusalOf(detailOf(err));
  const uploading = folders.filter(({ keptIn, waits, givenUp }) => !keptIn && !waits && !givenUp);
  const asks = !!uploading.length || !folders.length;
  const more = filesOfDelete(err, translate);
  if (stopped) more.unshift(translate('sessions.confirmDeleteStopped'));
  if (!asks) more.push(translate('sessions.confirmDeleteAnyway'));
  return {
    messageKey: asks ? cloudUploadsQuestionKey('delete', uploading) : null,
    files: uploading.length ? listCloudUploads(uploading, translate) : '',
    more,
  };
}

/** The files that a refused Delete would remove and that waiting does not
 *  save, in a sentence for each kind. The refusal over a turn names them too:
 *  one `force` stops the turn and removes them. */
export function filesOfDelete(err: unknown, translate: Translate): string[] {
  return removedFiles(detailOf(err), translate);
}

/** What a Delete asks that nothing refused, because jobs of the Officer still
 *  run (`200 in_flight`), or null for another answer. It names the files, too:
 *  one `force` answers both. */
export function officerJobsQuestion(answer: unknown, translate: Translate): string[] | null {
  const said = answer as {status?: unknown; in_flight_jobs?: unknown} | null;
  if (said?.status !== 'in_flight') return null;
  const count = Array.isArray(said.in_flight_jobs) ? said.in_flight_jobs.length : 0;
  return [
    translate('officerCard.decommission.inFlightWarning', {count}),
    ...removedFiles(said, translate),
    translate('sessions.confirmDeleteAnyway'),
  ];
}

function removedFiles(said: unknown, translate: Translate): string[] {
  const {folders, stopped, resumable} = refusalOf(said);
  if (!resumable) {
    // Nothing uploads them any more, and nobody can get at them.
    const files = folders.filter(({ keptIn, waits, givenUp }) => keptIn || waits || givenUp);
    return files.length
      ? [
          translate('sessions.confirmDeleteGivenUp', { files: listCloudUploads(files, translate) }),
          translate('sessions.confirmDeleteKeepRefused'),
        ]
      : [];
  }
  const later = folders.filter(({ waits }) => waits);
  const kept = folders.filter(({ keptIn }) => keptIn);
  const givenUp = folders.filter(({ givenUp }) => givenUp);
  const texts: string[] = [];
  if (later.length) {
    texts.push(translate('sessions.uploads.later', { files: listCloudUploads(later, translate) }));
  }
  if (kept.length) {
    const places = kept.map(({ keptIn }) => keptIn).join(', ');
    texts.push(
      translate('sessions.confirmDeletePutAside', { files: listCloudUploads(kept, translate), places }),
    );
  }
  if (later.length || kept.length) {
    texts.push(translate(stopped ? 'sessions.confirmDeleteKeepStopped' : 'sessions.confirmDeleteKeep'));
  }
  if (givenUp.length) {
    texts.push(translate('sessions.confirmDeleteGivenUp', { files: listCloudUploads(givenUp, translate) }));
  }
  return texts;
}

function detailOf(err: unknown): unknown {
  return (err as {error?: {detail?: unknown}} | null)?.error?.detail;
}

function refusalOf(said: unknown): {folders: CloudUploads[]; stopped: boolean; resumable: boolean} {
  const detail = said as {folders?: unknown; stopped?: unknown; resumable?: unknown} | null | undefined;
  return {
    folders: cloudUploadsFrom(detail?.folders),
    stopped: detail?.stopped === true,
    resumable: detail?.resumable !== false,
  };
}

/** What the last End of a thread did not upload, from its metadata. */
export function cloudUploadsLost(metadata: unknown): CloudUploads[] {
  const record = (metadata as { cloud_uploads_lost?: { folders?: unknown } } | null | undefined)
    ?.cloud_uploads_lost;
  return cloudUploadsFrom(record?.folders);
}

/** What a session that runs has in its home folder: a message put the files of
 *  a detached folder aside there. `value` is the thread's record, or a
 *  `cloud_mount.files_put_aside` event; each says all of it. */
export function cloudFilesPutAside(value: unknown): CloudUploads[] {
  return cloudUploadsFrom(value).filter(({ keptIn }) => keptIn);
}

/** "docs/a.txt, docs/sub/b.txt and 3 more". */
export function listCloudUploads(folders: CloudUploads[], translate: Translate): string {
  const names: string[] = [];
  let more = 0;
  for (const { folder, count, files } of folders) {
    const shown = files.slice(0, Math.max(0, SHOWN_FILES - names.length));
    names.push(...shown.map((name) => (folder ? `${folder}/${name}` : name)));
    if (count === null && !files.length) {
      names.push(translate('sessions.uploads.unknownIn', { folder }));
    } else {
      more += Math.max(count ?? 0, files.length) - shown.length;
    }
  }
  if (!names.length) return translate('sessions.uploads.files', { count: more });
  const list = names.join(', ');
  return more > 0 ? translate('sessions.uploads.andMore', { list, count: more }) : list;
}

/** What an End or Delete went on without, for a toast, and after an End where
 *  the home folder still has it, or what uploads it. */
export function lostUploadsMessage(
  action: 'end' | 'delete',
  lost: CloudUploads[],
  translate: Translate,
): string {
  const later = lost.filter(({ waits }) => waits);
  const gone = lost.filter(({ waits }) => !waits);
  const said = gone.length
    ? [translate('sessions.uploads.lost', { files: listCloudUploads(gone, translate) })]
    : [];
  const more = gone
    .filter(({ keptIn }) => action === 'end' && keptIn)
    .map(({ folder, keptIn }) => translate('sessions.uploads.keptIn', { folder, place: keptIn }));
  if (later.length) {
    more.push(translate('sessions.uploads.later', { files: listCloudUploads(later, translate) }));
  }
  if (more.length) said.push(more.join(' '));
  return said.join('. ');
}
