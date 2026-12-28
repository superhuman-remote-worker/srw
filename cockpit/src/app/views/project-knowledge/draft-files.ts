import {HttpErrorResponse} from '@angular/common/http';
import {computed, DestroyRef, signal} from '@angular/core';
import {MarkedExtension} from 'marked';
import {firstValueFrom} from 'rxjs';
import {FileEntry} from '../../core/models/knowledge.model';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {rasterImageType} from '../../ui/external-image';
import {localReferences, renameReference} from './knowledge-markdown';
import {NoteDraft} from './note-draft';

interface Attachment {
  file: File;
  name: string;
  ref: string;
  uploaded?: string;
  uncertain?: string;
}

export interface Preview {
  folder: string;
  files: FileEntry[];
  local: Map<string, File>;
}

function clean(name: string) {
  return name.normalize('NFC').replace(/[^\p{L}\p{N}._-]+/gu, '-').replace(/^[.-]+|[.-]+$/g, '') || 'file';
}

function numbered(name: string, n: number) {
  const part = name.lastIndexOf('.');
  const extension = part > 0 ? name.slice(part, part + 32) : '';
  const suffix = (n === 1 ? '' : '-' + n) + extension;
  return Array.from(part > 0 ? name.slice(0, part) : name).slice(0, 120 - suffix.length).join('') + suffix;
}

function relative(folder: string, path: string) {
  const from = folder.split('/');
  const to = path.split('/');
  while (from.length && to.length && from[0] === to[0]) { from.shift(); to.shift(); }
  return '../'.repeat(from.length) + to.map(encodeURIComponent).join('/');
}

export class DraftFiles {
  readonly items = signal<Attachment[]>([]);

  private readonly references = computed(() => localReferences(this.draft.value().body, this.extensions));

  constructor(private readonly draft: NoteDraft, private readonly extensions: MarkedExtension[] = []) {}

  add(file: File, pasted: boolean, files: FileEntry[]) {
    const {title} = this.draft.value();
    const image = rasterImageType(file.type);
    let name = clean(file.name);
    if (pasted && image) {
      const ext = image.slice(6).replace('jpeg', 'jpg');
      const date = new Date().toISOString().slice(0, 10);
      name = Array.from(clean(title || 'note')).slice(0, 98).join('') + '-' + date + '.' + ext;
    }
    // A .md upload would create a second note.
    if (name.endsWith('.md')) name += '.txt';
    const used = new Set(files.map(f => f.path));
    let index = 1;
    let ref = numbered(name, index);
    while (used.has(this.folder() + '/' + ref) || this.items().some(a => a.ref === ref) || this.references().has(ref)) {
      ref = numbered(name, ++index);
    }
    this.items.update(items => [...items, {name, file, ref}]);
    return (image ? '!' : '') + '[' + ref + '](' + ref + ')';
  }

  folder() {
    return this.draft.value().folder.replace(/\/+$/, '') || 'knowledge';
  }

  private rename(item: Attachment, ref: string) {
    const body = renameReference(this.draft.value().body, item.ref, ref, this.extensions);
    if (body === this.draft.value().body && ref !== item.ref) throw new Error('Could not rename the file link');
    this.draft.update({body});
    item.ref = ref;
    this.items.update(items => [...items]);
  }

  async send(api: KnowledgeService, project: string, owner?: DestroyRef) {
    const folder = this.folder();
    for (const item of this.items()) {
      if (!this.references().has(item.ref)) continue;
      if (item.uploaded) {
        this.rename(item, relative(folder, item.uploaded));
        continue;
      }
      let index = 1;
      while (!item.uploaded && !owner?.destroyed) {
        const path = folder + '/' + item.ref;
        if (item.uncertain === path) {
          try {
            const found = await firstValueFrom(api.file(project, path));
            if (found.size === item.file.size) {
              const stored = new Uint8Array(await found.arrayBuffer());
              const bytes = new Uint8Array(await item.file.arrayBuffer());
              if (bytes.every((b, i) => b === stored[i])) {
                item.uploaded = path;
                break;
              }
            }
          } catch (error) {
            if (!(error instanceof HttpErrorResponse && error.status === 404)) throw error;
          }
          item.uncertain = undefined;
        }
        try {
          if (owner?.destroyed) return;
          await firstValueFrom(api.upload(project, path, item.file));
          item.uploaded = path;
        } catch (error) {
          if (!(error instanceof HttpErrorResponse)) throw error;
          if (!error.status || error.status === 503) item.uncertain = path;
          if (error.status !== 412 && error.error?.detail?.code !== 'path_exists') throw error;
          if (error.status === 409 && index > 1) throw error;
          let ref: string;
          do { ref = numbered(item.name, ++index); }
          while (this.items().some(a => a.ref === ref) || this.references().has(ref));
          this.rename(item, ref);
        }
      }
    }
  }
}

function key(path: string) {
  return path.normalize('NFC').toLowerCase();
}

/** Resolve only paths within knowledge and unambiguous file names. */
export function previewLookup(preview: Preview) {
  const paths = new Map<string, FileEntry>();
  const names = new Map<string, FileEntry | null>();
  for (const file of preview.files) {
    paths.set(key(file.path), file);
    const name = key(file.path.split('/').pop()!);
    names.set(name, names.has(name) ? null : file);
  }
  return (ref: string) => {
    const local = preview.local.get(ref);
    if (local) return {kind: 'file' as const, path: preview.folder + '/' + ref, id: null, local};
    let text: string;
    try { text = decodeURIComponent(ref); } catch { return null; }
    const parts = text.startsWith('/') ? [] : preview.folder.split('/');
    for (const part of text.split('/')) {
      if (!part || part === '.') continue;
      if (part === '..') {
        if (parts.length <= 1) return null;
        parts.pop();
      } else parts.push(part);
    }
    const exact = key(parts.join('/'));
    if (parts[0] !== 'knowledge') return null;
    const name = key(parts.at(-1) ?? '');
    const file = paths.get(exact) ?? paths.get(exact + '.md') ??
      paths.get(key(text)) ?? names.get(name) ?? names.get(name + '.md');
    if (!file || file.error) return null;
    return {kind: file.kind, path: file.path, id: file.note_id ?? null};
  };
}
