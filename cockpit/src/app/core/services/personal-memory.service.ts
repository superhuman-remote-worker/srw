import {Injectable, inject} from '@angular/core';
import {HttpClient} from '@angular/common/http';
import {firstValueFrom} from 'rxjs';
import {environment} from '../environment';

/** Why a user has no memory now (the orchestrator's reason codes). */
export type MemoryUnavailableReason =
  | 'switched_off'
  | 'no_personal_project'
  | 'other_members'
  | 'shared_default_project'
  | 'no_vault'
  | 'legacy_vault'
  | 'foreign_vault'
  | 'file_missing'
  | 'file_unreadable'
  | 'deleted';

/** The text of one memory, a person's own or a project's, with its size and
 *  limits. */
export interface MemoryNote {
  available: boolean;
  reason: MemoryUnavailableReason | null;
  reason_text: string | null;
  content: string;
  blob: string | null;
  used: {lines: number; characters: number};
  limits: {lines: number; characters: number; line_characters: number};
  over_limits: boolean;
  updated_at: string | null;
  last_writer: string | null;
  vault_url: string | null;
}

/** `GET /api/me/memory`: the caller's own note. */
export interface PersonalMemoryNote extends MemoryNote {
  paused: boolean;
}

/** What an edit adds to its answer: the result text and its lines. */
export interface MemoryEditOutcome {
  result: string;
  added: string[];
  removed: string[];
}

/** The answer to an edit: the note, plus the result text and its lines. */
export type PersonalMemoryEditResult = PersonalMemoryNote & MemoryEditOutcome;

/** One line change, as the agent's memory tools send it. */
export type MemoryOperation =
  | {op: 'add'; text: string; section?: string}
  | {op: 'replace'; line: string; text: string}
  | {op: 'remove'; line: string};

/** One commit of the note's file. `outside` is a commit SRW did not write. */
export interface MemoryHistoryEntry {
  commit: string;
  at: string | null;
  writer: 'agent' | 'review' | 'user' | 'system' | null;
  action: string | null;
  session_id: string | null;
  /** The job that wrote it; only in a project's memory. */
  job_id?: string | null;
  seq: number | null;
  outside: boolean;
}

/** Where a memory's text comes from and goes to: what the editor needs of a
 *  person's own note and of a project's memory alike. */
export interface MemorySource<T extends MemoryNote = MemoryNote> {
  get(): Promise<T>;
  edit(operations: MemoryOperation[], baseBlob: string | null): Promise<T & MemoryEditOutcome>;
  history(page?: number): Promise<{page: number; entries: MemoryHistoryEntry[]}>;
  version(commit: string): Promise<{commit: string; content: string}>;
  restore(commit: string | null): Promise<T>;
}

/** A memory review of one session ("Save to memory"), personal_memory.md §4.6. */
export interface MemoryReviewRequest {
  request_id: string;
  session_id: string | null;
  state: 'pending' | 'done' | 'dead';
  requested_by?: string | null;
  /** When done: reviewed, nothing_new, not_available or session_gone. */
  result?: string | null;
  added?: number;
  removed?: number;
  created?: boolean;
}

/** Why a review was refused (the 409's detail.code). */
export const MEMORY_REVIEW_REFUSALS = [
  'not_yours',
  'not_a_session',
  'no_grant',
  'switched_off',
  'paused',
  'not_available',
] as const;

/** The four sections a line goes under, in the note's order. */
export const MEMORY_SECTIONS = [
  'About the user',
  'How they want things done',
  'What is at stake now',
  'Where things are',
] as const;

/**
 * Thin HTTP wrapper over `/api/me/memory*` (personal memory, the user's own
 * note) and the project switch. Holds no state: the Memory page owns what it
 * shows. Every method is Promise-returning; errors propagate so a failed read
 * never renders as an empty note.
 */
@Injectable({providedIn: 'root'})
export class PersonalMemoryService implements MemorySource<PersonalMemoryNote> {
  private readonly http = inject(HttpClient);
  private readonly baseUrl = environment.apiUrl;

  get(): Promise<PersonalMemoryNote> {
    return firstValueFrom(this.http.get<PersonalMemoryNote>(`${this.baseUrl}/me/memory`));
  }

  /** Line operations as one commit. `baseBlob` is the version the page shows:
   *  the server answers 409 with the current note when it moved. */
  edit(operations: MemoryOperation[], baseBlob: string | null): Promise<PersonalMemoryEditResult> {
    return firstValueFrom(
      this.http.post<PersonalMemoryEditResult>(`${this.baseUrl}/me/memory/edits`, {
        operations,
        base_blob: baseBlob,
      }),
    );
  }

  history(page = 1): Promise<{page: number; entries: MemoryHistoryEntry[]}> {
    return firstValueFrom(
      this.http.get<{page: number; entries: MemoryHistoryEntry[]}>(
        `${this.baseUrl}/me/memory/history`,
        {params: {page}},
      ),
    );
  }

  version(commit: string): Promise<{commit: string; content: string}> {
    return firstValueFrom(
      this.http.get<{commit: string; content: string}>(
        `${this.baseUrl}/me/memory/history/${encodeURIComponent(commit)}`,
      ),
    );
  }

  /** With a commit, that version becomes the note; without, the copy SRW
   *  keeps is written back to the vault. */
  restore(commit: string | null): Promise<PersonalMemoryNote> {
    return firstValueFrom(
      this.http.post<PersonalMemoryNote>(`${this.baseUrl}/me/memory/restore`, {commit}),
    );
  }

  pause(paused: boolean): Promise<{paused: boolean}> {
    return firstValueFrom(
      this.http.post<{paused: boolean}>(`${this.baseUrl}/me/memory/pause`, {paused}),
    );
  }

  deleteAll(): Promise<PersonalMemoryNote> {
    return firstValueFrom(this.http.delete<PersonalMemoryNote>(`${this.baseUrl}/me/memory`));
  }

  /** Queue a review of a session for its own user; a pending one is returned. */
  requestReview(threadId: string): Promise<MemoryReviewRequest> {
    return firstValueFrom(
      this.http.post<MemoryReviewRequest>(
        `${this.baseUrl}/persistent/threads/${encodeURIComponent(threadId)}/memory-review`,
        {},
      ),
    );
  }

  reviewStatus(threadId: string, requestId: string): Promise<MemoryReviewRequest> {
    return firstValueFrom(
      this.http.get<MemoryReviewRequest>(
        `${this.baseUrl}/persistent/threads/${encodeURIComponent(threadId)}/memory-review/${encodeURIComponent(requestId)}`,
      ),
    );
  }

  /** The project's switch; a project owner only. */
  setProjectSwitch(projectId: string, enabled: boolean): Promise<{enabled: boolean}> {
    return firstValueFrom(
      this.http.put<{enabled: boolean}>(
        `${this.baseUrl}/projects/${encodeURIComponent(projectId)}/personal-memory`,
        {enabled},
      ),
    );
  }
}
