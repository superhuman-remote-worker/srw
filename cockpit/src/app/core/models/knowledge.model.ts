export interface KnowledgeTarget {
  ref: string;
  embed: boolean;
  markdown: boolean;
  kind: 'note' | 'file' | null;
  path: string | null;
  id: string | null;
  version: string | null;
  size: number | null;
}

export const NOTE_TYPES = [
  'goal', 'plan', 'decision', 'learning', 'code', 'source', 'question', 'state',
  'retrospective', 'feature', 'issue', 'idea', 'charter', 'report', 'datasource',
];
export const STATUSES = ['active', 'resolved', 'superseded', 'archived'];

interface Access {
  can_edit: boolean;
  can_delete: boolean;
}

export interface Base {
  id: string;
  access: Access;
  notes: number;
  types: Record<string, number>;
  tags: Record<string, number>;
  index: {
    pending?: number;
    skipped: {path: string; reason: string}[];
    files?: {
      total: number;
      pictures: number;
      ready: number;
      pending: number;
      failed: number;
      embedding: 'on' | 'off';
      model: string | null;
      outside: boolean | null;
    } | null;
  };
  limits?: {note_bytes: number; file_bytes?: number};
}

interface Link {
  id: string;
  title: string;
}

export interface NoteCard extends Link {
  path: string;
  type: string;
  status: string;
  tags: string[];
  modified_at: string | null;
  preview?: string;
  section?: string | null;
}

export interface Note extends NoteCard {
  kb_id: string;
  body: string;
  version: string;
  access: Access;
  description: string | null;
  properties: Record<string, unknown> | null;
  index?: {text: 'ready' | 'pending'};
  links: {in?: number; out?: number; open?: number; incoming?: Link[]; outgoing?: Link[]; unresolved?: string[]} | null;
}

export type NoteWrite = Partial<Pick<Note, 'title' | 'body' | 'description' | 'type' | 'status'
  | 'tags' | 'version' | 'path'>> & {folder?: string; tags_add?: string[]; tags_remove?: string[]; update_links?: boolean; idempotency_key?: string};

export interface DeletedWrite {
  id: string;
  path: string;
  repeated: true;
  deleted: true;
}

export interface WrittenNote extends Note {
  deleted?: false;
  links_updated: {id: string | null; path: string; version: string}[];
}

export interface Version {
  commit: string;
  at: string;
  change: 'created' | 'changed' | 'moved' | 'restored' | 'deleted';
  version: string | null;
  by: {name: string | null; id: string | null} | null;
  via: string | null;
  job_id: string | null;
  session_id: string | null;
  path: string;
  error: string | null;
}

export type DeletedNote = Pick<Note, 'id' | 'path' | 'type' | 'title'> & {deleted_at: string};

export interface FileEntry {
  index?: {embedding: 'ready' | 'pending' | 'failed' | 'off'; error: string | null};
  path: string;
  version?: string;
  kind: 'note' | 'file';
  size?: number | null;
  media_type?: string;
  modified_at?: string | null;
  links?: {in: number; incoming: (Link & {label: string | null})[]};
  note_id?: string | null;
  error?: string | null;
}

export interface FileHit extends FileEntry {
  kind: 'file';
  kb_id: string;
  score: number;
  media_type: string;
  modified_at: string | null;
  size: number | null;
}
