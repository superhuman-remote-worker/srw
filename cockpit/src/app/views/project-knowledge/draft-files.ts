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
  uploaded?: {path: string; version: string};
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
  if (path.slice(0, path.lastIndexOf('/')) === folder) return path.slice(folder.length + 1);
  const from = folder.split('/');
  const to = path.split('/');
  while (from.length && to.length && from[0] === to[0]) { from.shift(); to.shift(); }
  return '../'.repeat(from.length) + to.map(encodeURIComponent).join('/');
}

export class DraftFiles {
  readonly items = signal<Attachment[]>([]);

  private insertion?: {before: string; after: string; start: number; end: number; native: boolean};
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
    if (key(name).endsWith('.md')) name += '.txt';
    const {used} = this.reserved(files);
    let index = 1;
    let ref = numbered(name, index);
    while (used.has(key(ref))) ref = numbered(name, ++index);
    this.items.update(items => [...items, {name, file, ref}]);
    return (image ? '!' : '') + '[' + ref + '](' + ref + ')';
  }

  rememberInsertion(selection: {before: string; start: number; end: number}, after: string, native: boolean) {
    if (selection.before !== after) this.insertion = {...selection, after, native};
  }

  undoInsertion(field: HTMLTextAreaElement) {
    const undo = this.insertion;
    if (!undo || undo.native || field.value !== undo.after) return false;
    field.value = undo.before;
    field.setSelectionRange(undo.start, undo.end);
    this.draft.update({body: undo.before});
    this.insertion = undefined;
    return true;
  }

  clear() {
    this.insertion = undefined;
    this.items.set([]);
  }

  folder() {
    return this.draft.value().folder.replace(/\/+$/, '') || 'knowledge';
  }

  private rename(item: Attachment, ref: string) {
    if (item.ref === ref) return;
    const body = renameReference(this.draft.value().body, item.ref, ref, this.extensions);
    if (body === this.draft.value().body) throw new Error('Could not rename the file link');
    // Replacing a destination through the textarea value clears its native undo stack.
    const undo = this.insertion;
    if (undo && undo.after === this.draft.value().body) {
      undo.before = renameReference(undo.before, item.ref, ref, this.extensions);
      undo.after = body;
      undo.native = false;
    }
    this.draft.update({body});
    item.ref = ref;
    this.items.update(items => [...items]);
  }

  private reserved(files: FileEntry[]) {
    const taken = new Set<string>();
    const prefix = key(this.folder()) + '/';
    for (const file of files) {
      const path = key(file.path);
      if (path.startsWith(prefix)) taken.add(path.slice(prefix.length).split('/', 1)[0]);
    }
    const used = new Set(taken);
    for (const item of this.items()) used.add(key(item.ref));
    for (const ref of this.references()) used.add(key(ref));
    return {taken, used};
  }

  async send(api: KnowledgeService, project: string, owner?: DestroyRef) {
    const linked = this.items().filter(item => this.references().has(item.ref));
    if (!linked.length) return;
    const note = this.draft.original();
    if (note) {
      const current = await firstValueFrom(api.note(project, note.id));
      this.draft.update({folder: current.path.slice(0, current.path.lastIndexOf('/'))});
    }
    const files = await firstValueFrom(api.files(project));
    const {taken, used} = this.reserved(files);
    for (const item of linked) {
      if (owner?.destroyed) return;
      if (item.uncertain && await this.checkUpload(api, project, item)) continue;
      if (item.uploaded) {
        const {path, version} = item.uploaded;
        if (version && files.some(file => file.path === path && file.version === version)) {
          this.rename(item, relative(this.folder(), path));
          continue;
        }
      }
      if (item.uploaded || taken.has(key(item.ref))) {
        this.number(item, used);
        item.uploaded = undefined;
      }
      for (let attempt = 0; !owner?.destroyed; attempt++) {
        const path = this.folder() + '/' + item.ref;
        try {
          const saved = await firstValueFrom(api.upload(project, path, item.file));
          item.uploaded = {path, version: saved.version};
          break;
        } catch (error) {
          if (!(error instanceof HttpErrorResponse)) throw error;
          if (!error.status || error.status === 503) item.uncertain = path;
          const collision = error.status === 412 || (error.status === 409 && error.error?.detail?.code === 'path_exists');
          if (!collision || attempt >= 99) throw error;
          this.number(item, used);
        }
      }
    }
  }

  private number(item: Attachment, used: Set<string>) {
    let index = 2;
    let ref = numbered(item.name, index);
    while (used.has(key(ref))) ref = numbered(item.name, ++index);
    used.add(key(ref));
    this.rename(item, ref);
  }

  private async checkUpload(api: KnowledgeService, project: string, item: Attachment) {
    const path = item.uncertain!;
    try {
      const {body, version} = await firstValueFrom(api.fileWithVersion(project, path));
      if (body.size === item.file.size && version) {
        const stored = new Uint8Array(await body.arrayBuffer());
        const bytes = new Uint8Array(await item.file.arrayBuffer());
        if (bytes.every((b, i) => b === stored[i])) {
          item.uploaded = {path, version};
          item.uncertain = undefined;
          this.rename(item, relative(this.folder(), path));
          return true;
        }
      }
    } catch (error) {
      if (!(error instanceof HttpErrorResponse && error.status === 404)) throw error;
    }
    item.uncertain = undefined;
    return false;
  }
}

// Fold per code point to expand sharp s and avoid context-sensitive final sigma.
// Dotless i has no default case fold.
function key(path: string) {
  return Array.from(path.normalize('NFC'), c => c === 'ı' ? c : c.toLowerCase().toUpperCase().toLowerCase()).join('');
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
