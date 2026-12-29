import {Signal, computed, inject, signal} from '@angular/core';
import {TranslocoService} from '@jsverse/transloco';
import {catchError, of} from 'rxjs';
import {Project} from '../../core/models/api.model';
import {ACCOUNT_ME, CATALOG_SHARED, ResourceScope} from '../../core/models/workspace-template.model';
import {injectProjectName} from '../../core/pipes/project-name.pipe';
import {ApiService} from '../../core/services/api.service';
import {UserService} from '../../core/services/user.service';

export interface ScopeOption {
  key: string;
  scope: ResourceScope;
  label: string;
}

export interface ScopeOptions {
  options: Signal<ScopeOption[]>;
  label: (scope: ResourceScope) => string;
}

/**
 * The "Save to" choice of what a person makes under Customize (a workspace
 * template, a voice): their own, one project they may write to, or everybody,
 * which only an admin may choose. A stored one keeps its scope, so `stored`
 * leaves that one option.
 */
export function injectScopeOptions(stored: () => ResourceScope | undefined): ScopeOptions {
  const transloco = inject(TranslocoService);
  const users = inject(UserService);
  const projectNameOf = injectProjectName();
  const projects = signal<Project[]>([]);
  inject(ApiService)
    .getProjects(users.currentUserId() ?? undefined, ['active'])
    .pipe(catchError(() => of([] as Project[])))
    .subscribe((rows) => projects.set(rows));

  const label = ({kind, name}: ResourceScope): string => {
    if (kind === 'Catalog') return transloco.translate('workspaces.scope.shared');
    if (kind === 'Account') return transloco.translate(`workspaces.scope.${name === ACCOUNT_ME.name || name === users.currentUserId() ? 'mine' : 'someone'}`);
    const project = projects().find((p) => p.id === name);
    return transloco.translate('workspaces.scope.project', {name: projectNameOf(project?.name, project?.id) ?? name});
  };
  const option = (scope: ResourceScope): ScopeOption => ({key: `${scope.kind}/${scope.name}`, scope, label: label(scope)});

  const options = computed<ScopeOption[]>(() => {
    const kept = stored();
    if (kept) return [option(kept)];
    const user = users.currentUser();
    const writable = projects().filter((p) => user?.is_admin || p.user_role === 'owner' || p.user_role === 'editor');
    return [
      option(ACCOUNT_ME),
      ...writable.map((p) => option({kind: 'Project', name: p.id})),
      ...(user?.is_admin ? [option(CATALOG_SHARED)] : []),
    ];
  });
  return {options, label};
}
