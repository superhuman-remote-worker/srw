import {computed, signal} from '@angular/core';
import {HttpErrorResponse} from '@angular/common/http';
import {Note, NoteWrite} from '../../core/models/knowledge.model';
import {newRequestId} from '../../core/util/request-id';
import {detail} from './knowledge-error';

export function visibleText(body: string) {
  return body.replace(/\r\n?/g, '\n');
}

function fields(n: Note | null) {
  return {
    title: n?.title ?? '', type: n?.type ?? 'learning', status: n?.status ?? 'active',
    tags: n?.tags.join(', ') ?? '', body: visibleText(n?.body ?? ''), description: n?.description ?? '',
    folder: n ? n.path.slice(0, n.path.lastIndexOf('/')) : 'knowledge',
  };
}

export class NoteDraft {
  readonly original = signal<Note | null>(null);
  readonly value = signal(fields(null));
  readonly conflict = signal<Note | null>(null);
  readonly retry = signal<NoteWrite | null>(null);
  readonly comparing = signal(false);
  readonly dirty = computed(() => Object.keys(this.changes()).length > 0);
  readonly changes = computed(() => {
    const n = this.original();
    const before = fields(n);
    const v = this.value();
    const patch: NoteWrite = {};
    if (v.title !== before.title) patch.title = v.title.trim();
    if (v.description !== before.description) patch.description = v.description.trim() || null;
    if (v.status !== before.status) patch.status = v.status;
    if (v.type !== before.type) patch.type = v.type;
    if (v.tags !== before.tags) {
      const tags = v.tags.split(',').map(t => t.trim()).filter(Boolean);
      if (n) {
        const original = new Set(n.tags.map(tag => tag.trim().toLowerCase()));
        const wanted = new Set(tags.map(tag => tag.toLowerCase()));
        const add = [...wanted].filter(tag => !original.has(tag));
        const remove = [...original].filter(tag => !wanted.has(tag));
        if (add.length) patch.tags_add = add;
        if (remove.length) patch.tags_remove = remove;
      } else if (tags.length) patch.tags = tags;
    }
    const body = visibleText(v.body);
    if (body !== before.body) {
      const ending = n?.body.match(/\r\n?|\n/)?.[0] ?? '\n';
      patch.body = body.replaceAll('\n', ending);
      if (n) patch.version = n.version;
    }
    if (!n && v.folder !== before.folder) patch.folder = v.folder;
    return patch;
  });

  reset(note: Note | null) {
    this.original.set(note);
    this.value.set(fields(note));
    this.conflict.set(null);
    this.retry.set(null);
    this.comparing.set(false);
  }

  update(values: Partial<ReturnType<typeof fields>>) {
    this.value.update(v => ({...v, ...values}));
  }

  request(): NoteWrite {
    const n = this.original();
    const {title, type, status} = this.value();
    const defaults = n ? {} : {title: title.trim(), type, status};
    const body = {...defaults, ...this.changes(), idempotency_key: newRequestId()};
    const current = this.conflict();
    if (current && body.body !== undefined) body.version = current.version;
    return body;
  }

  refused(err: HttpErrorResponse, sent: NoteWrite): boolean {
    const now = detail(err).note;
    this.retry.set(null);
    if (err.status === 412 && now?.version && typeof now.body === 'string') {
      this.conflict.set(now);
      this.comparing.set(false);
      return true;
    }
    if (err.status === 0 || err.status === 503) {
      this.retry.set(sent);
      return true;
    }
    return false;
  }
}
