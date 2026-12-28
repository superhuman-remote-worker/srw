import {HttpClient} from '@angular/common/http';
import {Injectable, inject} from '@angular/core';
import {map, throwError} from 'rxjs';
import {environment} from '../environment';
import {
  Base, DeletedNote, DeletedWrite, FileEntry, KnowledgeTarget, Note, NoteCard, NoteWrite, STATUSES, Version, WrittenNote,
} from '../models/knowledge.model';

export interface Filters {
  type?: string;
  status?: string;
  tag?: string;
}

interface SearchResult {
  hits: {note: NoteCard; snippet: string; section: string | null}[];
  notice: string | null;
  pending: number;
}

const root = environment.apiUrl + '/knowledge';
const baseUrl = (base: string) => root + '/bases/' + encodeURIComponent(base);
const noteUrl = (base: string, id: string) => baseUrl(base) + '/notes/' + encodeURIComponent(id);
const page = (cursor: string | null) => cursor ? {params: {cursor}} : {};

function fileUrl(base: string, path: string): string | null {
  const parts = path.split('/');
  if (parts[0] !== 'knowledge' || parts.length < 2 ||
      parts.some(part => !part || part === '.' || part === '..' || part.includes('\\'))) return null;
  return baseUrl(base) + '/files/' + parts.map(encodeURIComponent).join('/');
}

@Injectable({providedIn: 'root'})
export class KnowledgeService {
  private readonly http = inject(HttpClient);

  base(base: string) {
    return this.http.get<Base>(baseUrl(base));
  }

  list(base: string, filters: Filters, sort: string, cursor: string | null) {
    const params = {...filters, sort, order: sort === 'title' ? 'asc' : 'desc', ...(cursor ? {cursor} : {})};
    return this.http.get<{notes: NoteCard[]; cursor: string | null; total: number}>(
      baseUrl(base) + '/notes', {params});
  }

  search(base: string, query: string, filters: Filters) {
    return this.http.post<SearchResult>(root + '/search', {
      bases: [base], query, limit: 50, status: STATUSES, ...filters,
    });
  }

  note(base: string, id: string, commit?: string) {
    return this.http.get<Note>(noteUrl(base, id), {params: commit ? {commit} : {include: 'links'}});
  }

  targets(base: string, id: string, expected?: Partial<Pick<Note, 'path' | 'version'>>) {
    return this.http.get<Note & {targets: KnowledgeTarget[]}>(noteUrl(base, id), {params: {include: 'targets'}})
      .pipe(map(({targets, version, path}) => {
        if (expected?.version && (expected.version !== version || expected.path !== path)) return null;
        if (!Array.isArray(targets)) throw new Error('Missing knowledge targets');
        return targets;
      }));
  }

  save(base: string, id: string | null, fields: NoteWrite) {
    return id === null
      ? this.http.post<WrittenNote | DeletedWrite>(baseUrl(base) + '/notes', fields)
      : this.http.patch<WrittenNote | DeletedWrite>(noteUrl(base, id), fields);
  }

  delete(base: string, note: Note) {
    return this.http.delete(noteUrl(base, note.id), {headers: {'If-Match': '"' + note.version + '"'}});
  }

  versions(base: string, id: string, cursor: string | null = null) {
    return this.http.get<{versions: Version[]; cursor: string | null}>(
      noteUrl(base, id) + '/versions', page(cursor));
  }

  deleted(base: string, cursor: string | null = null) {
    return this.http.get<{notes: DeletedNote[]; cursor: string | null}>(baseUrl(base) + '/deleted', page(cursor));
  }

  restore(base: string, id: string, fields: {commit: string; version: string} | {path?: string} = {}) {
    return this.http.post<WrittenNote>(noteUrl(base, id) + '/restore', fields);
  }

  files(base: string) {
    return this.http.get<{files: FileEntry[]}>(baseUrl(base) + '/files').pipe(map(r => r.files));
  }

  file(base: string, path: string) {
    return this.fileWithVersion(base, path).pipe(map(file => file.body));
  }

  fileWithVersion(base: string, path: string) {
    const url = fileUrl(base, path);
    if (!url) return throwError(() => new Error('Invalid path'));
    return this.http.get(url, {responseType: 'blob', observe: 'response'}).pipe(
      map(response => ({body: response.body!, version: response.headers.get('ETag')?.replace(/^"|"$/g, '')})),
    );
  }

  upload(base: string, path: string, file: File) {
    const url = fileUrl(base, path);
    return url ? this.http.put<{path: string; version: string}>(url, file, {headers: {'If-None-Match': '*'}})
      : throwError(() => new Error('Invalid path'));
  }
}
