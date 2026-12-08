import {ChangeDetectorRef, DestroyRef, Pipe, PipeTransform, inject} from '@angular/core';
import {TranslocoService} from '@jsverse/transloco';
import {UserService} from '../services/user.service';
import {PERSONAL_PROJECT_LABEL_KEY, projectDisplayName} from '../util/project-display-name';

/** Shows a project's name (core/util/project-display-name.ts). */
export type ProjectNamer = {
  (name: string, projectId: string | null | undefined): string;
  (name: string | null | undefined, projectId: string | null | undefined): string | null | undefined;
};

/**
 * The rule as a function, for TypeScript that builds a label (an option list, a
 * filter chip's words, a confirmation): "Personal project" for the caller's own
 * personal project under its generated name, else the stored name. Call it in
 * an injection context; the function reads the user and the language each time
 * it is called. Never for an edit field's value or for data sent anywhere.
 */
export function injectProjectName(): ProjectNamer {
  const user = inject(UserService);
  const transloco = inject(TranslocoService);
  return ((name: string | null | undefined, projectId: string | null | undefined) => {
    const ownDefault = user.currentUser()?.default_project_id;
    if (!name || !ownDefault) return name;
    const label = transloco.translate(PERSONAL_PROJECT_LABEL_KEY);
    // Before the language file is in, translate() answers the key itself.
    return projectDisplayName(name, projectId, ownDefault, label === PERSONAL_PROJECT_LABEL_KEY ? '' : label);
  }) as ProjectNamer;
}

/**
 * `{{ project.name | projectName: project.id }}`: `injectProjectName` in a
 * template.
 *
 * Impure, as `transloco` is: it follows the signed-in user and the language,
 * and marks its view for check when the language changes.
 */
@Pipe({name: 'projectName', standalone: true, pure: false})
export class ProjectNamePipe implements PipeTransform {
  private readonly name = injectProjectName();

  constructor() {
    const view = inject(ChangeDetectorRef);
    const changes = inject(TranslocoService).langChanges$.subscribe(() => view.markForCheck());
    inject(DestroyRef).onDestroy(() => changes.unsubscribe());
  }

  transform(name: string, projectId: string | null | undefined): string;
  transform(name: string | null | undefined, projectId: string | null | undefined): string | null | undefined;
  transform(name: string | null | undefined, projectId: string | null | undefined): string | null | undefined {
    return this.name(name, projectId);
  }
}
