import {describe, expect, it} from 'vitest';
import de from '../../../assets/i18n/de-DE.json';
import en from '../../../assets/i18n/en.json';
import {cloudUploadsLost, cloudUploadsPending, cloudUploadsQuestionKey, listCloudUploads} from './cloud-uploads';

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

  it('says what it can when a folder gave no names', () => {
    expect(listCloudUploads([{folder: 'docs', count: 3, files: []}], translate)).toBe(
      'sessions.uploads.files{"count":3}',
    );
    expect(listCloudUploads([{folder: 'docs', count: null, files: []}], translate)).toBe(
      'sessions.uploads.unknownIn{"folder":"docs"}',
    );
  });
});
