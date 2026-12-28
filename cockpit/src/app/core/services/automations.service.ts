import {Injectable, inject, signal} from '@angular/core';
import {HttpClient, HttpParams} from '@angular/common/http';
import {Observable, catchError, of, tap} from 'rxjs';
import {WorkspaceBinding} from '../models/workspace-template.model';
import {NetworkTier, WorkMemory} from '../models/api.model';
import {environment} from '../environment';
import type {LiveTalkTransport} from '../audio/live-talk-client';

/**
 * An automation row as returned by `GET /api/automations` and friends.
 *
 * Live triggers bind a primary connector; scheduled triggers carry cron fields.
 */
export interface Automation {
  id: string;
  owner_id: string;
  project_id: string | null;

  name: string;
  description: string | null;
  /** `manual` has no schedule: it runs when someone (Run now), another
   *  system (the API) or an officer's loop starts it. */
  trigger_type: 'cron' | 'live' | 'manual';
  trigger_connector_id?: string | null;
  job_shape?: AutomationJobShape | null;

  cron_expr: string | null;
  timezone: string;
  catchup_window_seconds: number;
  event_filter: Record<string, unknown> | null;

  enabled: boolean;

  expert: string;
  expert_id: string | null;
  prompt: string;
  config_override: Record<string, unknown>;
  autonomy: 'full' | 'review' | 'partial' | 'guided' | 'dependent';
  priority: number;

  max_chain_depth: number;
  max_fires_per_day: number;
  fires_today_count: number;
  fires_today_date: string | null;

  next_run_at: string | null;
  last_scheduled_at: string | null;
  last_dispatched_at: string | null;
  last_fired_at: string | null;
  last_job_id: string | null;
  last_status: string | null;

  run_count: number;
  created_at: string;
  updated_at: string;

  /** Set on the two automations of a project's officer: its name and which
   *  half this row is. Absent or null for an ordinary automation. */
  officer?: string | null;
  officer_role?: 'wake' | 'worker' | null;

  /** Whose memory its jobs have; null = nobody in particular. The two halves
   *  of an officer have the officer's. */
  memory?: WorkMemory | null;

  /** Whether a page can call this automation, computed by the server for a
   *  live one. Absent (an older server) = it cannot. */
  live_start?: LiveStartAccess | null;
  /** The voice a live automation has while its shape names none, as it is
   *  stored. Only when one automation is read or written, not in a list. */
  voice_if_none?: VoiceIfNone | null;
  /** Why its next talk could not be held: texts too long for the model that
   *  speaks. Only when one automation is read or written, and only with one. */
  voice_warnings?: string[];
}

/** Either a name and a model, or the problem: why the expert's voice cannot speak.
 *  `default` is the installation's primary voice (Admin → Defaults). */
export interface VoiceIfNone {
  from: 'expert' | 'default' | 'line';
  name: string | null;
  model: string | null;
  problem: string | null;
}

export interface LiveStartAccess {
  /** A page can start a talk on the line as this Cockpit does. */
  available: boolean;
  /** The line's voice is GPT-Live: the start needs the page's WebRTC offer. */
  offer_required: boolean;
}

/** Answer of `POST /api/automations/{id}/live-sessions`. */
export interface LiveSessionStart {
  job_id: string;
  session_id: string;
  transport: LiveTalkTransport;
}

export interface AutomationJobShape {
  primary_connector?: string;
  execution?: {connectors: Record<string, {ref: {uid: string}}>};
  /** Omitted = default; null = no workspace. */
  workspace?: WorkspaceBinding;
  /** The network of the jobs this automation fires; absent = the project's
   *  default at each fire. Read only: it is set through the request's
   *  top-level `network_tier`, and a request's `job_shape` may not carry it. */
  network_tier?: NetworkTier;
  /** Who speaks in the talks of a live automation: a stored voice by its id,
   *  or one written here. Absent = the expert's own voice, else the line's. */
  voice?: string | {inline: unknown};
  /** What that voice should know. */
  voice_prompt?: string;
}

/** Request shape for `POST /api/automations`. */
export interface CreateAutomationRequest {
  name: string;
  description?: string | null;
  trigger_type?: 'cron' | 'live' | 'manual';
  primary_connector?: string;
  job_shape?: AutomationJobShape;
  cron_expr?: string;
  timezone?: string;
  catchup_window_seconds?: number;
  expert: string;
  expert_id?: string | null;
  prompt: string;
  config_override?: Record<string, unknown> | null;
  autonomy?: 'full' | 'review' | 'partial' | 'guided' | 'dependent';
  priority?: number;
  enabled?: boolean;
  max_chain_depth?: number;
  max_fires_per_day?: number;
  project_id?: string | null;
  /** The network of the jobs it fires, for every trigger type; omitted (or
   *  null) = the project's default at each fire. Checked when saved and again
   *  at each fire; a network the caller may not choose is a 422. */
  network_tier?: NetworkTier | null;
  /** The memory its jobs have: one of the project's, by ID. Omitted = nobody
   *  in particular; on a PATCH null takes it away and omitted keeps it. An
   *  officer's two automations refuse it. */
  memory?: string | null;
}

/** Patchable subset for `PATCH /api/automations/{id}`. Server recomputes
 *  next_run_at when cron_expr / timezone / enabled changes. The trigger and
 *  the project are fixed at create. An explicit `network_tier: null` removes
 *  the automation's own network; omitted keeps the stored one. */
export type UpdateAutomationRequest = Partial<Omit<CreateAutomationRequest, 'trigger_type' | 'project_id'>>;

/** Minimal job shape returned by the runs list — full job detail lives in
 *  the existing job-detail view we link to. */
export interface AutomationRun {
  outcome?: string | null;
  origin?: string;
  id: string;
  status: string;
  description: string;
  priority: number;
  created_at: string;
  updated_at: string;
  config_name: string;
  project_id: string | null;
  parent_job_id: string | null;
}

export interface OfficerHalf {
  automation_id: string;
  enabled: boolean;
  schedule?: {cron: string; timezone: string} | null;
  next_run_at?: string | null;
  last_status?: string | null;
  last_job_id?: string | null;
  last_job_status?: string | null;
  last_job_created_at?: string | null;
  last_outcome?: string | null;
}

export interface ProjectOfficers {
  officers: ProjectOfficer[];
  permissions: {create: boolean; manage: boolean; run: boolean; talk: boolean};
}

export interface ProjectOfficer {
  name: string;
  state: 'Held' | 'Active';
  waiting_run: boolean;
  /** The name of the memory both halves have, and its ID; null = none. */
  memory?: string | null;
  memory_id?: string | null;
  wake: OfficerHalf | null;
  worker: OfficerHalf | null;
  /** What the owner should know about the officer's settings. */
  warnings?: OfficerWarning[];
}

export interface OfficerWarning {
  code: 'project_knowledge_not_selected' | (string & {});
  /** English, for a code this client has no words for. */
  message: string;
  connector_name?: string;
}

@Injectable({providedIn: 'root'})
export class AutomationsService {
  private readonly http = inject(HttpClient);
  private readonly baseUrl = environment.apiUrl;

  /** Current visible automations for the active view (caller-scoped by
   *  default; project-scoped when `loadByProject` is called). */
  readonly automations = signal<Automation[]>([]);
  readonly isLoading = signal(false);

  /** Load the caller's own automations. */
  loadMine(): void {
    this.isLoading.set(true);
    this.http
      .get<Automation[]>(`${this.baseUrl}/automations`)
      .pipe(catchError(() => of([] as Automation[])))
      .subscribe((rows) => {
        this.automations.set(rows);
        this.isLoading.set(false);
      });
  }

  /** Load all automations on a project the caller can see. */
  loadByProject(projectId: string): void {
    this.isLoading.set(true);
    const params = new HttpParams().set('project_id', projectId);
    this.http
      .get<Automation[]>(`${this.baseUrl}/automations`, {params})
      .pipe(catchError(() => of([] as Automation[])))
      .subscribe((rows) => {
        this.automations.set(rows);
        this.isLoading.set(false);
      });
  }

  /** Fetch one automation by id without touching the list signal. */
  get(id: string): Observable<Automation> {
    return this.http.get<Automation>(`${this.baseUrl}/automations/${id}`);
  }

  /** Create a new automation; list signal is not auto-refreshed —
   *  call `loadMine()` / `loadByProject()` from the caller. */
  create(body: CreateAutomationRequest): Observable<Automation> {
    return this.http.post<Automation>(`${this.baseUrl}/automations`, body);
  }

  update(id: string, body: UpdateAutomationRequest): Observable<Automation> {
    return this.http
      .patch<Automation>(`${this.baseUrl}/automations/${id}`, body)
      .pipe(tap((row) => this._mergeIntoSignal(row)));
  }

  delete(id: string): Observable<void> {
    return this.http
      .delete<void>(`${this.baseUrl}/automations/${id}`)
      .pipe(
        tap(() =>
          this.automations.update((rows) => rows.filter((r) => r.id !== id)),
        ),
      );
  }

  listOfficers(projectId: string): Observable<ProjectOfficers> {
    return this.http.get<ProjectOfficers>(`${this.baseUrl}/projects/${projectId}/officers`, {
      params: {include_permissions: true},
    });
  }

  /** A new officer. It gets a memory of its own, named like it; with `memory`
   *  (a name or an ID) it goes on with one the project has. */
  setupOfficer(projectId: string, name: string, memory?: string): Observable<ProjectOfficer> {
    return this.http.put<ProjectOfficer>(`${this.baseUrl}/projects/${projectId}/officers/${encodeURIComponent(name)}`,
      memory ? {memory} : {}, {headers: {'If-None-Match': '*'}});
  }

  /** Remove both halves. The memory stays for somebody else to go on with,
   *  unless `memory` says to delete it too. */
  removeOfficer(projectId: string, name: string, memory: 'keep' | 'delete'): Observable<void> {
    return this.http.delete<void>(
      `${this.baseUrl}/projects/${projectId}/officers/${encodeURIComponent(name)}`, {params: {memory}});
  }

  setOfficerHold(projectId: string, name: string, held: boolean): Observable<ProjectOfficer> {
    const path = `${this.baseUrl}/projects/${projectId}/officers/${encodeURIComponent(name)}`;
    return this.http.post<ProjectOfficer>(`${path}/${held ? 'hold' : 'release'}`, {});
  }

  talkToOfficer(projectId: string, name: string): Observable<{thread_id: string}> {
    const path = `${this.baseUrl}/projects/${projectId}/officers/${encodeURIComponent(name)}`;
    return this.http.post<{thread_id: string}>(`${path}/talk`, {});
  }

  /** Runs of a busy officer wait in line. The response then has queued and no job. */
  runNow(id: string): Observable<{automation_id: string; job?: {id: string}; queued?: boolean}> {
    return this.http.post<{automation_id: string; job?: {id: string}; queued?: boolean}>(
      `${this.baseUrl}/automations/${id}/run-now`,
      {},
    );
  }

  /**
   * Start a talk with a live automation from this page. The answer's ticket
   * works once and for seconds, so the microphone is opened first. The same
   * `key` again answers with the same talk. `offer` is this page's WebRTC offer,
   * for a line whose voice is reached directly (`live_start.offer_required`).
   */
  startLiveSession(id: string, body: {place?: string; offer?: string}, key: string): Observable<LiveSessionStart> {
    return this.http.post<LiveSessionStart>(`${this.baseUrl}/automations/${id}/live-sessions`, body, {
      headers: {'Idempotency-Key': key},
    });
  }

  pause(id: string): Observable<Automation> {
    return this.http
      .post<Automation>(`${this.baseUrl}/automations/${id}/pause`, {})
      .pipe(tap((row) => this._mergeIntoSignal(row)));
  }

  resume(id: string): Observable<Automation> {
    return this.http
      .post<Automation>(`${this.baseUrl}/automations/${id}/resume`, {})
      .pipe(tap((row) => this._mergeIntoSignal(row)));
  }

  listRuns(id: string, limit = 50): Observable<AutomationRun[]> {
    const params = new HttpParams().set('limit', limit);
    return this.http.get<AutomationRun[]>(
      `${this.baseUrl}/automations/${id}/runs`,
      {params},
    );
  }

  private _mergeIntoSignal(row: Automation): void {
    this.automations.update((rows) => {
      const idx = rows.findIndex((r) => r.id === row.id);
      if (idx === -1) return rows;
      const next = rows.slice();
      next[idx] = row;
      return next;
    });
  }
}
