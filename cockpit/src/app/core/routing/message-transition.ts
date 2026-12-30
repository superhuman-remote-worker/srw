import type {ActivatedRouteSnapshot, ViewTransitionInfo} from '@angular/router';
import {MESSAGE_PARAM} from '../services/search-target.service';

/**
 * Every navigation fades the whole page. Going to a message of the session that
 * is already open, and taking the message out of the address afterwards, change
 * only the query: a fade there would flash the text the reader came for.
 */
export function skipFadeWithinSession({transition, from, to}: ViewTransitionInfo): void {
  const aboutMessage = from.queryParamMap.has(MESSAGE_PARAM) || to.queryParamMap.has(MESSAGE_PARAM);
  if (aboutMessage && pathOf(from) === pathOf(to)) transition.skipTransition();
}

function pathOf(route: ActivatedRouteSnapshot | null): string {
  const parts: string[] = [];
  for (let at = route; at; at = at.firstChild) parts.push(...at.url.map((segment) => segment.path));
  return parts.join('/');
}
