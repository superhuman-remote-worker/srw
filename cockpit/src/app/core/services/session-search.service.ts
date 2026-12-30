import {HttpClient} from '@angular/common/http';
import {Injectable, inject} from '@angular/core';
import type {Observable} from 'rxjs';
import {environment} from '../environment';
import type {JobListPage} from '../models/audit.model';
import type {SessionSearchAnswer, SessionSearchScope} from '../models/session-search.model';

/** The most characters a search may have (shared.search_words.MAX_SEARCH_CHARS). */
export const MAX_SEARCH_CHARS = 200;

/** The requests behind the search dialog. A failure reaches the caller, which shows it. */
@Injectable({providedIn: 'root'})
export class SessionSearchService {
  private readonly http = inject(HttpClient);

  /** The text goes in the body, never in the URL, where proxies log it. */
  sessions(query: string, scope: SessionSearchScope, limit: number): Observable<SessionSearchAnswer> {
    return this.http.post<SessionSearchAnswer>(`${environment.apiUrl}/sessions/search`, {query, scope, limit});
  }

  /** Jobs a person or a session started; not the ones the system runs by itself. */
  jobs(query: string, limit: number): Observable<JobListPage> {
    return this.http.get<JobListPage>(`${environment.apiUrl}/jobs`, {
      params: {search: query, origin: ['user', 'session'], limit, include_total: false},
    });
  }
}
