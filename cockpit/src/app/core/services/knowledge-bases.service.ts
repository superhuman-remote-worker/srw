import {Injectable, inject} from '@angular/core';
import {HttpClient} from '@angular/common/http';
import {Observable, map} from 'rxjs';
import {environment} from '../environment';

/** One knowledge base of `GET /api/knowledge/bases`. */
export interface KnowledgeBase {
  id: string;
  name: string;
  /** A project's own, or a connected one, which can only be read. */
  kind: 'project' | 'connected';
  role: 'viewer' | 'editor' | 'owner';
  /** False for one that an admin reaches without being a member. */
  member: boolean;
  archived: boolean;
  access: {can_edit: boolean; can_delete: boolean};
  notes: number;
  state: string;
}

@Injectable({providedIn: 'root'})
export class KnowledgeBasesService {
  private readonly http = inject(HttpClient);

  /** The knowledge bases the current user can reach. */
  list(): Observable<KnowledgeBase[]> {
    return this.http
      .get<{bases: KnowledgeBase[]}>(`${environment.apiUrl}/knowledge/bases`)
      .pipe(map((answer) => answer.bases));
  }
}
