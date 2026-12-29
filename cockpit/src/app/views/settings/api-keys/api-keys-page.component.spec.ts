import {signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {of, throwError} from 'rxjs';
import {beforeEach, describe, expect, it, vi} from 'vitest';
import {ApiKeysService} from '../../../core/services/api-keys.service';
import {KnowledgeBase, KnowledgeBasesService} from '../../../core/services/knowledge-bases.service';
import {UserService} from '../../../core/services/user.service';
import {ApiKeysPageComponent, limitedScopes} from './api-keys-page.component';

function base(id: string, more: Partial<KnowledgeBase> = {}): KnowledgeBase {
  return {
    id,
    name: id.toUpperCase(),
    kind: 'project',
    role: 'editor',
    member: true,
    archived: false,
    access: {can_edit: true, can_delete: true},
    notes: 1,
    state: 'ready',
    ...more,
  };
}

const home = base('home');
const seen = base('seen', {role: 'viewer'});
const handbook = base('handbook', {kind: 'connected', role: 'owner'});
const foreign = base('foreign', {member: false, role: 'owner'});

describe('limitedScopes', () => {
  it('replaces the general scopes and leaves the others', () => {
    expect(limitedScopes(['jobs:read', 'knowledge:read'], [home, seen])).toEqual([
      'jobs:read',
      'knowledge:read:home',
      'knowledge:read:seen',
    ]);
  });

  it('asks for writing only where the user may write, and never for both', () => {
    expect(limitedScopes(['knowledge:read', 'knowledge:write'], [home, seen, handbook])).toEqual([
      'knowledge:read:handbook',
      'knowledge:read:seen',
      'knowledge:write:home',
    ]);
  });
});

describe('ApiKeysPageComponent', () => {
  const createKey = vi.fn();
  const list = vi.fn();

  function page(): ApiKeysPageComponent {
    TestBed.configureTestingModule({
      providers: [
        {
          provide: ApiKeysService,
          useValue: {keys: signal([]), isLoading: signal(false), loadKeys: vi.fn(), createKey},
        },
        {provide: KnowledgeBasesService, useValue: {list}},
        {provide: UserService, useValue: {currentUser: signal({is_admin: true})}},
      ],
    });
    return TestBed.runInInjectionContext(() => new ApiKeysPageComponent());
  }

  beforeEach(() => {
    TestBed.resetTestingModule();
    createKey.mockReset().mockReturnValue(of({id: 'k', token: 'ak_x'}));
    list.mockReset().mockReturnValue(of([home, seen, foreign]));
  });

  it('offers the choice of knowledge bases only with a knowledge scope', () => {
    const p = page();
    expect(p.asksForKnowledge()).toBe(false);
    p.toggleScope('knowledge:read', true);
    expect(p.asksForKnowledge()).toBe(true);
    // An admin sees every base, but a token has no admin reach.
    expect(p.ownBases()).toEqual([home, seen]);
  });

  it('needs a chosen knowledge base before a limited token can be made', () => {
    const p = page();
    p.formName.set('planner');
    p.toggleScope('jobs:read', false);
    p.toggleScope('chat:read', false);
    p.toggleScope('knowledge:write', true);
    p.setReach('chosen');
    expect(p.canCreate()).toBe(false);
    p.toggleBase('home', true);
    expect(p.canCreate()).toBe(true);
    p.create();
    expect(createKey.mock.calls[0][0].scopes).toEqual(['knowledge:write:home']);
    // The next token starts without the limit.
    expect(p.formReach()).toBe('all');
    expect(p.formBases().size).toBe(0);
  });

  it('forgets the choice when the knowledge scopes are taken back', () => {
    const p = page();
    p.formName.set('jobs only');
    p.toggleScope('knowledge:read', true);
    p.setReach('chosen');
    p.toggleScope('knowledge:read', false);
    p.create();
    expect(createKey.mock.calls[0][0].scopes).toEqual(['chat:read', 'jobs:read']);
  });

  it('names the knowledge base of a limited token', () => {
    const p = page();
    expect(p.scopeLabel('knowledge:read:home')).toBe('knowledge:read · HOME');
    expect(p.scopeLabel('knowledge:read:0123456789')).toBe('knowledge:read · 01234567');
    expect(p.scopeLabel('knowledge:read')).toBe('knowledge:read');
  });

  it('says when the knowledge bases could not be loaded', () => {
    list.mockReturnValue(throwError(() => new Error('down')));
    expect(page().basesFailed()).toBe(true);
  });
});
