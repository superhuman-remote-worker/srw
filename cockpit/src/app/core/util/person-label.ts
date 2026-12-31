import {inject} from '@angular/core';
import {TranslocoService} from '@jsverse/transloco';
import {UserService} from '../services/user.service';

/** Whose a row is: a name and the colour of the dot beside it. */
export interface PersonLabel {
  name: string;
  color: string | null;
}

/**
 * Names the person a session or job belongs to, or null for the viewer's own
 * and for one with no owner on record. An admin who views all users' data gets
 * other people's rows. Call it in an injection context.
 */
export function injectOtherPerson(): (userId: string | null | undefined) => PersonLabel | null {
  const users = inject(UserService);
  const transloco = inject(TranslocoService);
  return (userId) => {
    if (!userId || userId === users.currentUserId()) return null;
    const user = users.users().find((u) => u.id === userId);
    return {
      name: user?.display_name || user?.email || transloco.translate('sessions.ownerUnknown'),
      color: user?.avatar_color || null,
    };
  };
}
