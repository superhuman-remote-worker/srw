import {Injector, runInInjectionContext, signal} from '@angular/core';
import {TranslocoService} from '@jsverse/transloco';
import {of, throwError} from 'rxjs';
import {describe, expect, it, vi} from 'vitest';
import {ResourceScope} from '../../core/models/workspace-template.model';
import {ApiService} from '../../core/services/api.service';
import {UserService} from '../../core/services/user.service';
import {injectScopeOptions} from './scope-options';

const PROJECTS = [
  {id: 'p-own', name: 'Hotel', user_role: 'owner'},
  {id: 'p-edit', name: 'Workshop', user_role: 'editor'},
  {id: 'p-look', name: 'Archive', user_role: 'viewer'},
];

function create(opts: {admin?: boolean; stored?: ResourceScope; projects?: unknown} = {}) {
  const injector = Injector.create({providers: [
    {provide: ApiService, useValue: {getProjects: vi.fn().mockReturnValue(opts.projects ?? of(PROJECTS))}},
    {provide: UserService, useValue: {currentUser: signal({id: 'u-1', is_admin: !!opts.admin}), currentUserId: signal('u-1')}},
    {provide: TranslocoService, useValue: {translate: (key: string, args?: {name?: string}) => key + (args?.name ? `:${args.name}` : '')}},
  ]});
  return runInInjectionContext(injector, () => injectScopeOptions(() => opts.stored));
}

describe('injectScopeOptions', () => {
  it('offers a person their own and the projects they may write to', () => {
    expect(create().options()).toEqual([
      {key: 'Account/me', scope: {kind: 'Account', name: 'me'}, label: 'workspaces.scope.mine'},
      {key: 'Project/p-own', scope: {kind: 'Project', name: 'p-own'}, label: 'workspaces.scope.project:Hotel'},
      {key: 'Project/p-edit', scope: {kind: 'Project', name: 'p-edit'}, label: 'workspaces.scope.project:Workshop'},
    ]);
  });

  it('lets only an admin share with everybody, and an admin write to every project', () => {
    expect(create({admin: true}).options().map((o) => o.key))
      .toEqual(['Account/me', 'Project/p-own', 'Project/p-edit', 'Project/p-look', 'Catalog/shared']);
  });

  it('leaves what is stored where it is', () => {
    const {options} = create({admin: true, stored: {kind: 'Project', name: 'p-look'}});
    expect(options()).toEqual([
      {key: 'Project/p-look', scope: {kind: 'Project', name: 'p-look'}, label: 'workspaces.scope.project:Archive'},
    ]);
  });

  it('still offers their own when the projects cannot be read', () => {
    expect(create({projects: throwError(() => new Error('down'))}).options().map((o) => o.key)).toEqual(['Account/me']);
  });
});
