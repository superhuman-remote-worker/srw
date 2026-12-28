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
      .mockReturnValue(of({version: 'f1'}));
    await files.send({upload, files: () => of([])} as unknown as KnowledgeService, 'garden');
    expect(upload.mock.calls.map(c => c[1])).toEqual(['knowledge/list.pdf', 'knowledge/list-3.pdf', 'knowledge/list-2.pdf']);
    expect(draft.value().body).toBe('[list.pdf](list-3.pdf)[list-2.pdf](list-2.pdf)');
    draft.update({folder: 'knowledge/recipes'});
    const listed = ['list-3.pdf', 'list-2.pdf'].map(name => ({path: 'knowledge/' + name, version: 'f1'}));
    await files.send({upload, files: () => of(listed)} as unknown as KnowledgeService, 'garden');
    expect(upload).toHaveBeenCalledTimes(3);
    expect(draft.value().body).toContain('](../list-3.pdf)');
  });

  it('reserves equivalent names across files, parent directories and local attachments', () => {
    const files = new DraftFiles(new NoteDraft());
    const taken = ['DIŠH.pdf', 'dišh-2.pdf/inside', 'STRASSE.pdf']
      .map(name => ({path: 'knowledge/' + name, kind: 'file' as const}));
    const add = (name: string) => files.add(new File([], name), false, taken);
    expect(add('dis\u030ch.pdf')).toContain('(dišh-3.pdf)');
    expect(add('DIŠH.PDF')).toContain('(DIŠH-4.PDF)');
    expect(add('Straße.pdf')).toContain('(Straße-2.pdf)');
  });

  it('keeps numbering after case conflicts and skips another staged name', async () => {
    const draft = new NoteDraft();
    const files = new DraftFiles(draft);
    draft.update({body: files.add(new File([], 'dish.pdf'), false, []) + files.add(new File([], 'Dish-2.pdf'), false, [])});
    const taken = throwError(() => new HttpErrorResponse({status: 409, error: {detail: {code: 'path_exists'}}}));
    const upload = vi.fn().mockReturnValueOnce(taken).mockReturnValueOnce(taken).mockReturnValue(of({version: 'f1'}));
    await files.send({upload, files: () => of([])} as unknown as KnowledgeService, 'garden');
    expect(upload.mock.calls.map(c => c[1])).toEqual(['knowledge/dish.pdf', 'knowledge/dish-3.pdf',
      'knowledge/dish-4.pdf', 'knowledge/Dish-2.pdf']);
  });

  it('skips known file and folder names while numbering after a collision', async () => {
    const draft = new NoteDraft();
    const files = new DraftFiles(draft);
    const names = [
      {path: 'knowledge/DISH-2.pdf', kind: 'file' as const}, {path: 'knowledge/Dish-3.pdf/menu', kind: 'file' as const},
    ];
    draft.update({body: files.add(new File([], 'dish.pdf'), false, names)});
    const upload = vi.fn().mockReturnValueOnce(throwError(() => new HttpErrorResponse({status: 412})))
      .mockReturnValue(of({version: 'f1'}));
    await files.send({upload, files: () => of(names)} as unknown as KnowledgeService, 'garden');
    expect(upload.mock.calls[1][1]).toBe('knowledge/dish-4.pdf');
  });

  it('checks the uploaded version before reuse and takes a new name after replacement', async () => {
    const draft = new NoteDraft();
    const files = new DraftFiles(draft);
    draft.update({body: files.add(new File(['peas'], 'dish.pdf'), false, [])});
    const upload = vi.fn().mockReturnValue(of({version: 'f1'}));
    const list = vi.fn().mockReturnValueOnce(of([])).mockReturnValue(of([{path: 'knowledge/dish.pdf', version: 'f2'}]));
    const api = {upload, files: list} as unknown as KnowledgeService;
    await files.send(api, 'garden');
    await files.send(api, 'garden');
    expect(upload.mock.calls.map(c => c[1])).toEqual(['knowledge/dish.pdf', 'knowledge/dish-2.pdf']);
    expect(draft.value().body).toBe('[dish.pdf](dish-2.pdf)');
  });

  it('checks the bytes after an upload lost its answer and skips an identical file', async () => {
    const draft = new NoteDraft();
    const files = new DraftFiles(draft);
    const file = new File(['peas'], 'peas.txt');
    Object.assign(file, {arrayBuffer: async () => new Uint8Array([1, 2, 3, 4]).buffer});
    draft.update({body: files.add(file, false, [])});
    const upload = vi.fn().mockReturnValue(throwError(() => new HttpErrorResponse({status: 503})));
    const get = vi.fn().mockReturnValue(of({body: file, version: 'f1'}));
    const api = {upload, files: () => of([]), fileWithVersion: get} as unknown as KnowledgeService;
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

describe('Links edited before save', () => {
  it.each([
    ['![[bowl.png|300]]', '![[bowl-2.png|300]]'],
    ['[[bowl.png]]', '[[bowl-2.png]]'],
    ['![bowl.png](<bowl.png>)', '![bowl.png](<bowl-2.png>)'],
    ['![Bowl](bowl.png "bowl.png")', '![Bowl](bowl-2.png "bowl.png")'],
    ['[Bowl](<bowl.png#top> "Picture")', '[Bowl](<bowl-2.png#top> "Picture")'],
  ])('uploads and renames only the parsed destinations in %s', async (link, renamed) => {
    const draft = new NoteDraft();
    const files = new DraftFiles(draft);
    files.add(new File([], 'bowl.png', {type: 'image/png'}), false, []);
    const literal = 'bowl.png `' + link + '` [Web](https://example.test/bowl.png) ';
    draft.update({body: literal + link + ' ' + link});
    const upload = vi.fn().mockReturnValueOnce(throwError(() => new HttpErrorResponse({status: 412})))
      .mockReturnValue(of({version: 'f1'}));
    const list = vi.fn().mockReturnValueOnce(of([])).mockReturnValue(of([{path: 'knowledge/bowl-2.png', version: 'f1'}]));
    const api = {upload, files: list} as unknown as KnowledgeService;
    await files.send(api, 'garden');
    expect(draft.value().body).toBe(literal + renamed + ' ' + renamed);
    await files.send(api, 'garden');
    expect(upload.mock.calls.map(c => c[1])).toEqual(['knowledge/bowl.png', 'knowledge/bowl-2.png']);
  });

  it('reserves wiki and titled targets and skips removed links, plain text and code', async () => {
    const draft = new NoteDraft();
    const files = new DraftFiles(draft);
    draft.update({body: '[[list.pdf]] [Menu](list-2.pdf "Menu")'});
    expect(files.add(new File([], 'list.pdf'), false, [])).toContain('(list-3.pdf)');
    files.add(new File([], 'peas.pdf'), false, []);
    files.add(new File([], 'salt.pdf'), false, []);
    draft.update({body: '[[list-3.pdf]] peas.pdf `[[peas.pdf]]`\n\n~~~\n[Peas](peas.pdf)\n~~~'});
    const upload = vi.fn().mockReturnValue(of({version: 'f1'}));
    await files.send({upload, files: () => of([])} as unknown as KnowledgeService, 'garden');
    expect(upload.mock.calls.map(c => c[1])).toEqual(['knowledge/list-3.pdf']);
  });
});
