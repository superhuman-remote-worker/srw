import {describe, expect, it} from 'vitest';
import de from '../../../assets/i18n/de-DE.json';
import en from '../../../assets/i18n/en.json';
import {
  cloudUploadsFrom,
  cloudFilesPutAside,
  cloudUploadsLost,
  cloudUploadsPending,
  cloudUploadsQuestionKey,
  deleteUploadsQuestion,
  filesOfDelete,
  listCloudUploads,
  lostUploadsMessage,
  officerJobsQuestion,
} from './cloud-uploads';

const translate = (key: string, params?: Record<string, unknown>) =>
  `${key}${params ? JSON.stringify(params) : ''}`;

describe('cloud uploads at the end of a session', () => {
  it('reads the files an End still waits for', () => {
    const folders = [{folder: 'docs', count: 1, files: ['a.txt']}];
    const refusal = {status: 409, error: {detail: {code: 'cloud_uploads_pending', folders}}};
    expect(cloudUploadsPending(refusal)).toEqual(folders);
    expect(cloudUploadsPending({status: 409, error: {detail: {code: 'turn_in_flight'}}})).toBeNull();
    expect(cloudUploadsPending({status: 503, error: {detail: 'retry'}})).toBeNull();
    expect(cloudUploadsLost({cloud_uploads_lost: {folders}})).toEqual(folders);
    expect(cloudUploadsLost({cloud_uploads_lost: null})).toEqual([]);
    expect(cloudUploadsLost(undefined)).toEqual([]);
  });

  it('names files with their folder and counts the rest', () => {
    expect(listCloudUploads([{folder: 'docs', count: 2, files: ['a.txt', 's/b.txt']}], translate)).toBe(
      'docs/a.txt, docs/s/b.txt',
    );
    const many = {folder: 'docs', count: 9, files: ['1', '2', '3', '4', '5', '6']};
    expect(listCloudUploads([many], translate)).toBe(
      'sessions.uploads.andMore{"list":"docs/1, docs/2, docs/3, docs/4, docs/5","count":4}',
    );
  });

  it('names nothing in the question when no folder could say what is left', () => {
    const silent = {folder: 'docs', count: null, files: []};
    const known = {folder: 'photos', count: 2, files: ['a.jpg']};
    expect(cloudUploadsQuestionKey('end', [silent])).toBe('sessions.confirmEndUploadsUnknown');
    expect(cloudUploadsQuestionKey('delete', [silent, silent])).toBe('sessions.confirmDeleteUploadsUnknown');
    expect(cloudUploadsQuestionKey('end', [silent, known])).toBe('sessions.confirmEndUploads');
    expect(cloudUploadsQuestionKey('delete', [known])).toBe('sessions.confirmDeleteUploads');
    for (const {sessions} of [en, de]) {
      for (const question of [sessions.confirmEndUploadsUnknown, sessions.confirmDeleteUploadsUnknown]) {
        expect(question).not.toMatch(/[{\d:]/);
      }
    }
  });

  it('asks a Delete for each kind of file in a sentence of its own', () => {
    const refused = (folders: unknown[], more = {}) => ({status: 409, error: {detail: {folders, ...more}}});
    const uploads = {folder: 'docs', count: 1, files: ['a.txt']};
    const first = {folder: 'old', count: 1, files: ['b.txt'], kept_in: '~/unsent-cloud-files/old-1'};
    const second = {folder: 'old', count: 1, files: ['c.txt'], kept_in: '~/unsent-cloud-files/old-2'};
    const later = {folder: 'team', count: 1, files: ['d.txt'], waits: true};
    const givenUp = {folder: 'x', count: 1, files: ['e.txt'], given_up: true};
    const ask = (...args: Parameters<typeof refused>) => deleteUploadsQuestion(refused(...args), translate);
    const anyway = 'sessions.confirmDeleteAnyway';

    expect(ask([uploads])).toEqual({messageKey: 'sessions.confirmDeleteUploads', files: 'docs/a.txt', more: []});
    expect(ask([uploads], {stopped: true}).more).toEqual(['sessions.confirmDeleteStopped']);
    // Nothing uploads any more: only these are asked for.
    const aside = 'sessions.confirmDeletePutAside{"files":"old/b.txt","places":"~/unsent-cloud-files/old-1"}';
    expect(ask([first])).toEqual({messageKey: null, files: '', more: [aside, 'sessions.confirmDeleteKeep', anyway]});
    expect(ask([givenUp], {stopped: true})).toEqual({
      messageKey: null,
      files: '',
      more: ['sessions.confirmDeleteStopped', 'sessions.confirmDeleteGivenUp{"files":"x/e.txt"}', anyway],
    });
    const all = refused([later, first, second, givenUp, uploads], {stopped: true});
    const more = [
      'sessions.uploads.later{"files":"team/d.txt"}',
      'sessions.confirmDeletePutAside{"files":"old/b.txt, old/c.txt",' +
        '"places":"~/unsent-cloud-files/old-1, ~/unsent-cloud-files/old-2"}',
      'sessions.confirmDeleteKeepStopped',
      'sessions.confirmDeleteGivenUp{"files":"x/e.txt"}',
    ];
    expect(deleteUploadsQuestion(all, translate)).toEqual({
      messageKey: 'sessions.confirmDeleteUploads',
      files: 'docs/a.txt',
      more: ['sessions.confirmDeleteStopped', ...more],
    });
    expect(filesOfDelete(all, translate)).toEqual(more);
    expect(filesOfDelete(refused([]), translate)).toEqual([]);
    expect(filesOfDelete({status: 409, error: {detail: 'busy'}}, translate)).toEqual([]);
    // Nothing gives a session back that the cluster refused: only an administrator can help.
    const refusedSession = refused([later, first, givenUp], {resumable: false});
    const lost = [
      'sessions.confirmDeleteGivenUp{"files":"team/d.txt, old/b.txt, x/e.txt"}',
      'sessions.confirmDeleteKeepRefused',
    ];
    expect(deleteUploadsQuestion(refusedSession, translate)).toEqual({messageKey: null, files: '', more: [...lost, anyway]});
    expect(filesOfDelete(refusedSession, translate)).toEqual(lost);
    expect(filesOfDelete(refused([], {resumable: false}), translate)).toEqual([]);
    // Jobs of an Officer go on running: one yes answers for them and for the files.
    const jobs = {status: 'in_flight', in_flight_jobs: [{job_id: 'j-1'}, {job_id: 'j-2'}]};
    const running = 'officerCard.decommission.inFlightWarning{"count":2}';
    expect(officerJobsQuestion(jobs, translate)).toEqual([running, anyway]);
    expect(officerJobsQuestion({...jobs, folders: [first]}, translate)).toEqual([
      running,
      aside,
      'sessions.confirmDeleteKeep',
      anyway,
    ]);
    expect(officerJobsQuestion({status: 'deleted'}, translate)).toBeNull();
    expect(officerJobsQuestion(null, translate)).toBeNull();
    // A refusal that names no folder is still a question.
    expect(ask([])).toEqual({messageKey: 'sessions.confirmDeleteUploadsUnknown', files: '', more: []});

    for (const {sessions} of [en, de]) {
      expect(sessions.confirmDeletePutAside).toContain('{{files}}');
      expect(sessions.confirmDeletePutAside).toContain('{{places}}');
      expect(sessions.confirmDeleteGivenUp).toContain('{{files}}');
      expect(sessions.uploads.later).toContain('{{files}}');
    }
    expect(en.sessions.confirmDeleteKeepRefused).not.toContain('resume the session');
    // To delete again in a moment would lose them.
    expect(en.sessions.confirmDeleteKeep).not.toContain('again in a moment');
    expect(de.sessions.confirmDeleteKeep).not.toContain('gleich noch einmal');
  });

  it('says where the home folder still has the files after an End, and not after a Delete', () => {
    // As the server sends it for a folder that was detached before the End.
    const kept = {folder: 'docs', count: 1, files: ['a.txt'], kept_in: '~/unsent-cloud-files/docs-1'};
    const gone = {folder: 'photos', count: 1, files: ['b.jpg']};
    const lost = cloudUploadsFrom([kept, gone]);
    expect(lost).toEqual([{folder: 'docs', count: 1, files: ['a.txt'], keptIn: '~/unsent-cloud-files/docs-1'}, gone]);
    expect(cloudUploadsLost({cloud_uploads_lost: {folders: [kept]}})[0].keptIn).toBe('~/unsent-cloud-files/docs-1');
    expect(cloudUploadsFrom([{...gone, kept_in: ''}, {...gone, kept_in: 7}])).toEqual([gone, gone]);

    const message = 'sessions.uploads.lost{"files":"docs/a.txt, photos/b.jpg"}';
    expect(lostUploadsMessage('end', lost, translate)).toBe(
      `${message}. sessions.uploads.keptIn{"folder":"docs","place":"~/unsent-cloud-files/docs-1"}`,
    );
    // The home folder goes with the session, also when an earlier End had put files there.
    expect(lostUploadsMessage('delete', lost, translate)).toBe(message);
    expect(lostUploadsMessage('end', [gone], translate)).toBe('sessions.uploads.lost{"files":"photos/b.jpg"}');
    for (const {sessions} of [en, de]) {
      expect(sessions.uploads.keptIn).toContain('{{folder}}');
      expect(sessions.uploads.keptIn).toContain('{{place}}');
    }
  });

  it('says that files are uploaded later instead of calling them lost', () => {
    const [later] = cloudUploadsFrom([{folder: 'docs', count: 1, files: ['a.txt'], waits: true}]);
    const gone = {folder: 'photos', count: 1, files: ['b.jpg']};
    expect(later).toEqual({folder: 'docs', count: 1, files: ['a.txt'], waits: true});
    expect(cloudUploadsFrom([{...gone, waits: false}, {...gone, waits: 'x'}])).toEqual([gone, gone]);

    const message = 'sessions.uploads.later{"files":"docs/a.txt"}';
    expect(lostUploadsMessage('end', [later], translate)).toBe(message);
    expect(lostUploadsMessage('end', [later, gone], translate)).toBe(
      `sessions.uploads.lost{"files":"photos/b.jpg"}. ${message}`,
    );
  });

  it('names while a session runs only what its home folder has', () => {
    const kept = {folder: 'docs', count: 1, files: ['a.txt'], kept_in: '~/unsent-cloud-files/docs-1'};
    const gone = {folder: 'photos', count: 1, files: ['b.jpg']};
    const shown = {folder: 'docs', count: 1, files: ['a.txt'], keptIn: '~/unsent-cloud-files/docs-1'};
    expect(cloudFilesPutAside([kept, gone])).toEqual([shown]);
    expect(cloudFilesPutAside(undefined)).toEqual([]);
  });

  it('says what it can when a folder gave no names', () => {
    expect(listCloudUploads([{folder: 'docs', count: 3, files: []}], translate)).toBe(
      'sessions.uploads.files{"count":3}',
    );
    expect(listCloudUploads([{folder: 'docs', count: null, files: []}], translate)).toBe(
      'sessions.uploads.unknownIn{"folder":"docs"}',
    );
  });
});
