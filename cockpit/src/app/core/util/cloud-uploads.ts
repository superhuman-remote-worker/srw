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

/** What a refused Delete asks: for the files that still upload, and in a
 *  question of its own for those that the home folder has. A Delete removes
 *  these too, and waiting does not save them. */
export function deleteUploadsQuestion(
  folders: CloudUploads[],
  translate: Translate,
): {messageKey: string | null; files: string; putAside: PutAsideQuestion | null} {
  const kept = folders.filter(({ keptIn }) => keptIn);
  const waiting = folders.filter(({ keptIn }) => !keptIn);
  return {
    messageKey:
      kept.length && !waiting.length ? null : cloudUploadsQuestionKey('delete', waiting),
    files: waiting.length ? listCloudUploads(waiting, translate) : '',
    putAside: kept.length
      ? {
          files: listCloudUploads(kept, translate),
          places: kept.map(({ keptIn }) => keptIn).join(', '),
        }
      : null,
  };
}

/** The parameters of `sessions.confirmDeletePutAside`. */
export interface PutAsideQuestion {
  files: string;
  places: string;
}

/** What the last End of a thread did not upload, from its metadata. */
export function cloudUploadsLost(metadata: unknown): CloudUploads[] {
  const record = (metadata as { cloud_uploads_lost?: { folders?: unknown } } | null | undefined)
    ?.cloud_uploads_lost;
  return cloudUploadsFrom(record?.folders);
}

/** What a session that runs has in its home folder: a message put the files of
 *  a detached folder aside there. `known` and what is new in `value` (the
 *  thread's record, or a `cloud_mount.files_put_aside` event), each place once. */
export function cloudFilesPutAside(value: unknown, known: CloudUploads[] = []): CloudUploads[] {
  const places = new Set(known.map(({ keptIn }) => keptIn));
  return [
    ...known,
    ...cloudUploadsFrom(value).filter(({ keptIn }) => keptIn && !places.has(keptIn)),
  ];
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
 *  the home folder still has it. */
export function lostUploadsMessage(
  action: 'end' | 'delete',
  lost: CloudUploads[],
  translate: Translate,
): string {
  const message = translate('sessions.uploads.lost', { files: listCloudUploads(lost, translate) });
  const kept = action === 'end' ? lost.filter(({ keptIn }) => keptIn) : [];
  if (!kept.length) return message;
  const places = kept.map(({ folder, keptIn }) =>
    translate('sessions.uploads.keptIn', { folder, place: keptIn }),
  );
  return `${message}. ${places.join(' ')}`;
}
