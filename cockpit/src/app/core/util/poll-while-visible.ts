import {EMPTY, Observable, catchError, exhaustMap, filter, interval} from 'rxjs';

export function pollWhileVisible<T>(read: () => Observable<T>) {
  return interval(30_000).pipe(
    filter(() => document.visibilityState === 'visible'),
    exhaustMap(() => read().pipe(catchError(() => EMPTY))),
  );
}
