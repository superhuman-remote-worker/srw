import {HttpClient} from '@angular/common/http';
import {inject, Injectable} from '@angular/core';
import {TranslocoService} from '@jsverse/transloco';
import {map, Observable, tap} from 'rxjs';
import {AppToastService} from '../../ui/toast';
import {environment} from '../environment';
import {JobCreateRequest} from '../models/api.model';
import {ScheduledJob, StartTime} from '../models/scheduled-job.model';
import {newRequestId} from '../util/request-id';
import {startClock, wallClockInWords} from '../util/zoned-time';

/** Jobs that start once at a set time. Errors reach the caller, which shows them. */
@Injectable({providedIn: 'root'})
export class ScheduledJobsService {
  private readonly http = inject(HttpClient);
  private readonly toast = inject(AppToastService);
  private readonly transloco = inject(TranslocoService);
  private readonly url = `${environment.apiUrl}/scheduled-jobs`;

  /** Says when it will start, like ApiService says "Job created". */
  plan(request: JobCreateRequest, start: StartTime): Observable<ScheduledJob> {
    return this.http
      .post<ScheduledJob>(this.url, {request, ...start, idempotency_key: newRequestId()})
      .pipe(
        tap((planned) => {
          const time = wallClockInWords(startClock(planned), this.transloco.getActiveLang());
          this.toast.success(this.transloco.translate('jobs.startLater.planned', {time}));
        }),
      );
  }

  /** What is still to come and what could not start, the next one first. */
  upcoming(): Observable<ScheduledJob[]> {
    return this.http
      .get<{scheduled_jobs: ScheduledJob[]}>(this.url, {params: {limit: 200}})
      .pipe(map((answer) => answer.scheduled_jobs));
  }

  change(id: string, change: Partial<StartTime> & {description?: string}): Observable<ScheduledJob> {
    return this.http.patch<ScheduledJob>(`${this.url}/${id}`, change);
  }

  /** Cancel a planned one, or clear away one that could not start. */
  cancel(id: string): Observable<ScheduledJob> {
    return this.http.delete<ScheduledJob>(`${this.url}/${id}`);
  }
}
