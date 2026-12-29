import {HttpClient} from '@angular/common/http';
import {inject, Injectable} from '@angular/core';
import {Observable, firstValueFrom} from 'rxjs';
import {environment} from '../environment';
import type {
  MemoryEditOutcome,
  MemoryHistoryEntry,
  MemoryNote,
  MemoryOperation,
  MemorySource,
  MemoryUnavailableReason,
} from './personal-memory.service';

/** One of a project's memories in a list: who it is and who has it, not its
 *  text. */
export interface ProjectMemoryListItem {
  id: string;
  project_id: string;
  name: string;
  used: {lines: number; characters: number};
  created_at: string;
  updated_at: string;
  last_writer: string | null;
  /** The officers and automations whose jobs have it, by name. */
  officers: string[];
  automations: string[];
}

export interface ProjectMemoryPermissions {
  /** Make one, or copy one. */
  create: boolean;
  /** Change its text. */
  write: boolean;
  /** Rename and delete it. */
  manage: boolean;
}

/** `GET /api/projects/{id}/memories`. */
export interface ProjectMemories {
  memories: ProjectMemoryListItem[];
  /** Whether the project can keep a memory at all; else why not. */
  available: boolean;
  reason: MemoryUnavailableReason | null;
  reason_text: string | null;
  /** Whether people other than the caller can read them: false in the
   *  caller's personal project. */
  shared: boolean;
  permissions: ProjectMemoryPermissions;
}

/** One memory with its text. Who has it comes with a read only, not with the
 *  answer to a change. */
export interface ProjectMemory extends MemoryNote {
  id: string;
  project_id: string;
  name: string;
  /** Its file in the project's knowledge repository. */
  source: string;
  writable: boolean;
  officers?: string[];
  automations?: string[];
}

/** The four headings of a project's memory, in the file's order. */
export const PROJECT_MEMORY_SECTIONS = [
  'How to work',
  'Handled work',
  'Open work',
  'References',
] as const;
export const DEFAULT_PROJECT_MEMORY_SECTION = 'Handled work';
/** The first heading of a file from before the memories had names. */
const OLD_FIRST_SECTION = 'About the officer';

/** The headings a new line can go under in this text: an older file keeps the
 *  first heading it started with. */
export function projectMemorySections(content: string): readonly string[] {
  return new RegExp(`^#{1,6}\\s+${OLD_FIRST_SECTION}\\s*#*\\s*$`, 'im').test(content)
    ? [OLD_FIRST_SECTION, ...PROJECT_MEMORY_SECTIONS.slice(1)]
    : PROJECT_MEMORY_SECTIONS;
}

/** The longest name the server takes. */
export const MEMORY_NAME_LENGTH = 100;

/** Another memory has the name: the server's answer names it. */
export function takenMemory(err: unknown): {id: string; name: string} | null {
  const detail = (err as {error?: {detail?: {code?: unknown; memory?: {id?: unknown; name?: unknown} | null}}} | null)
    ?.error?.detail;
  const memory = detail?.code === 'memory_name_taken' ? detail.memory : null;
  return typeof memory?.id === 'string' && typeof memory.name === 'string'
    ? {id: memory.id, name: memory.name} : null;
}

/** Where a memory is read and changed: its project's Memories tab. */
export function memoryLink(projectId: string, memoryId: string): {commands: string[]; queryParams: Record<string, string>} {
  return {commands: ['/projects', projectId], queryParams: {tab: 'memories', memory: memoryId}};
}

/**
 * A project's named memories (`/api/projects/{id}/memories…`). Holds no
 * state. Errors reach the caller: a failed read must never look like a
 * project without memories, or like an empty one.
 */
@Injectable({providedIn: 'root'})
export class ProjectMemoriesService {
  private readonly http = inject(HttpClient);

  list(projectId: string): Observable<ProjectMemories> {
    return this.http.get<ProjectMemories>(this.url(projectId));
  }

  /** A new one, empty or, with `copyOf` (an ID), with that one's text. */
  create(projectId: string, name: string, copyOf?: string | null): Observable<ProjectMemory> {
    return this.http.post<ProjectMemory>(this.url(projectId), {name, ...(copyOf ? {copy_of: copyOf} : {})});
  }

  /** Another name for the same memory: work that has it keeps it. */
  rename(projectId: string, memoryId: string, name: string): Observable<{id: string; project_id: string; name: string}> {
    return this.http.patch<{id: string; project_id: string; name: string}>(this.url(projectId, memoryId), {name});
  }

  delete(projectId: string, memoryId: string): Observable<void> {
    return this.http.delete<void>(this.url(projectId, memoryId));
  }

  /** One memory's text, for the editor that a person's own note uses too. */
  source(projectId: string, memoryId: string): MemorySource<ProjectMemory> {
    const url = this.url(projectId, memoryId);
    const http = this.http;
    return {
      get: () => firstValueFrom(http.get<ProjectMemory>(url)),
      edit: (operations: MemoryOperation[], baseBlob: string | null) =>
        firstValueFrom(http.post<ProjectMemory & MemoryEditOutcome>(`${url}/edits`, {operations, base_blob: baseBlob})),
      history: (page = 1) =>
        firstValueFrom(http.get<{page: number; entries: MemoryHistoryEntry[]}>(`${url}/history`, {params: {page}})),
      version: (commit: string) =>
        firstValueFrom(
          http.get<{commit: string; content: string}>(`${url}/history/${encodeURIComponent(commit)}`),
        ),
      restore: (commit: string | null) => firstValueFrom(http.post<ProjectMemory>(`${url}/restore`, {commit})),
    };
  }

  private url(projectId: string, memoryId?: string): string {
    const base = `${environment.apiUrl}/projects/${encodeURIComponent(projectId)}/memories`;
    return memoryId ? `${base}/${encodeURIComponent(memoryId)}` : base;
  }
}
