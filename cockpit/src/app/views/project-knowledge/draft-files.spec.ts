import {HttpErrorResponse} from '@angular/common/http';
import {of, throwError} from 'rxjs';
import {describe, expect, it, vi} from 'vitest';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {DraftFiles, previewLookup} from './draft-files';
import {NoteDraft} from './note-draft';

describe('Draft files', () => {
  it('keeps safe names within the limit and avoids creating notes', () => {
    const files = new DraftFiles(new NoteDraft());
    expect(files.add(new File([], '../pea soup.pdf'), false, [])).toBe('[pea-soup.pdf](pea-soup.pdf)');
    expect(files.add(new File([], 'soup.md'), false, [])).toContain('(soup.md.txt)');
    files.add(new File([], 'a'.repeat(130) + '.png'), false, []);
    expect(files.items()[2].ref).toHaveLength(120);
  });

  it('reserves names for other attachments and handles collisions on the server', async () => {
    const draft = new NoteDraft();
    const files = new DraftFiles(draft);
    const pdf = new File([], 'list.pdf');
    draft.update({body: files.add(pdf, false, []) + files.add(pdf, false, [])});
    const upload = vi.fn().mockReturnValueOnce(throwError(() => new HttpErrorResponse({status: 412})))
      .mockReturnValue(of({}));
    await files.send({upload} as unknown as KnowledgeService, 'garden');
    expect(upload.mock.calls.map(c => c[1])).toEqual(['knowledge/list.pdf', 'knowledge/list-3.pdf', 'knowledge/list-2.pdf']);
    expect(draft.value().body).toBe('[list.pdf](list-3.pdf)[list-2.pdf](list-2.pdf)');
    draft.update({folder: 'knowledge/recipes'});
    await files.send({upload} as unknown as KnowledgeService, 'garden');
    expect(upload).toHaveBeenCalledTimes(3);
    expect(draft.value().body).toContain('](../list-3.pdf)');
  });

  it('checks the bytes after an upload lost its answer and skips an identical file', async () => {
    const draft = new NoteDraft();
    const files = new DraftFiles(draft);
    const file = new File(['peas'], 'peas.txt');
    Object.assign(file, {arrayBuffer: async () => new Uint8Array([1, 2, 3, 4]).buffer});
    draft.update({body: files.add(file, false, [])});
    const upload = vi.fn().mockReturnValue(throwError(() => new HttpErrorResponse({status: 503})));
    const get = vi.fn().mockReturnValue(of(file));
    const api = {upload, file: get} as unknown as KnowledgeService;
    await expect(files.send(api, 'garden')).rejects.toMatchObject({status: 503});
    await files.send(api, 'garden');
    expect(get).toHaveBeenCalledWith('garden', 'knowledge/peas.txt');
    expect(upload).toHaveBeenCalledOnce();
    expect(draft.value().body).toBe('[peas.txt](peas.txt)');
  });

  it('resolves beside the note or by unique name, never outside the folder', () => {
    const local = new File([], 'peas.png');
    const lookup = previewLookup({folder: 'knowledge/recipes', local: new Map([['peas.png', local]]),
      files: ['recipes/soup.png', 'pics/soup.png', 'pics/peas and mint.png', 'one/list.pdf', 'two/list.pdf']
        .map(path => ({kind: 'file', path: 'knowledge/' + path}))});
    expect(lookup('peas.png')?.local).toBe(local);
    expect(lookup('soup.png')?.path).toBe('knowledge/recipes/soup.png');
    expect(lookup('../pics/soup.png')?.path).toBe('knowledge/pics/soup.png');
    expect(lookup('peas%20and%20mint.png')?.path).toBe('knowledge/pics/peas and mint.png');
    expect(lookup('list.pdf')).toBeNull();
    expect(lookup('../../soup.png')).toBeNull();
  });
});
