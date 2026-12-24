import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import {Component, EventEmitter, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {provideRouter} from '@angular/router';
import {TranslocoTestingModule} from '@jsverse/transloco';
import {DraftTargetComponent} from './draft-target.component';
import en from '../../../../assets/i18n/en.json';
import {CloudRootService} from '../../../core/services/cloud-root.service';
import {PersistentChatService} from '../../../core/services/persistent-chat.service';
import {UserService} from '../../../core/services/user.service';
import type {WorkspaceChoice} from '../../../core/models/workspace-template.model';
import {AppButtonComponent} from '../../../ui/button';
import {AppDialogComponent} from '../../../ui/dialog';
import {AppSelectComponent} from '../../../ui/select';
import {WorkspacePickerComponent} from '../../agent-settings/workspace-picker.component';

// Vitest's JIT transform keeps no model()/input() metadata: the shared controls
// are substituted, the line's own template is the real one.
@Component({
  selector: 'app-select', standalone: true, inputs: ['value', 'ariaLabel', 'size'], outputs: ['changed'],
  template: '<select [attr.aria-label]="ariaLabel" (change)="changed.emit($any($event.target).value)"><ng-content /></select>',
})
class SelectStub {
  value = '';
  ariaLabel = '';
  size = '';
  changed = new EventEmitter<string>();
}
@Component({
  selector: 'app-dialog', standalone: true, inputs: ['open', 'title', 'closeLabel', 'closeOnEsc'], outputs: ['closed'],
  template: '@if (open) {<section role="dialog"><ng-content /></section>}',
})
class DialogStub {
  open = false;
  title = '';
  closeLabel = '';
  closeOnEsc = true;
  closed = new EventEmitter<string>();
}
@Component({selector: 'app-button', standalone: true, inputs: ['variant'], outputs: ['clicked'], template: '<ng-content />'})
class ButtonStub {
  variant = '';
  clicked = new EventEmitter<void>();
}
@Component({
  selector: 'app-workspace-picker', standalone: true, template: '',
  inputs: ['role', 'labelKey', 'projectId', 'preview', 'choice', 'showNetwork', 'networkPreview', 'networkTier'],
  outputs: ['choiceChange', 'networkTierChange'],
})
class PickerStub {
  choiceChange = new EventEmitter<WorkspaceChoice>();
  networkTierChange = new EventEmitter<string | null>();
}

const PERSONAL = {id: 'p-mine', name: "Ada's Project"};
const HOTEL = {id: 'p-hotel', name: 'Hotel Lindenhafen'};

describe('DraftTargetComponent', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  function setup(over: Record<string, unknown> = {}, cloud: Record<string, unknown> | null = {supported: true, state: 'not_connected'}) {
    const chat = {
      draftProjects: signal([PERSONAL, HOTEL]),
      draftProjectId: signal<string | null>('p-hotel'),
      draftDefaultsLoading: signal(false),
      draftWorkspaceChoice: signal<WorkspaceChoice>({kind: 'default'}),
      draftWorkspacePreview: signal<unknown>({
        backend: 'sandbox', source: 'default', binding: null, sources: {tier: 'expert_shell', template: 'builtin'},
      }),
      draftNetworkPreview: signal(null),
      draftNetworkTier: signal(null),
      outbox: signal<unknown[]>([]),
      setDraftProject: vi.fn(),
      setDraftWorkspaceChoice: vi.fn(),
      setDraftNetworkTier: vi.fn(),
      ...over,
    };
    const cloudRoot = {status: signal(cloud), load: vi.fn()};
    TestBed.overrideComponent(DraftTargetComponent, {set: {styleUrl: undefined, styleUrls: []}});
    TestBed.overrideComponent(DraftTargetComponent, {
      remove: {imports: [AppSelectComponent, AppDialogComponent, AppButtonComponent, WorkspacePickerComponent]},
      add: {imports: [SelectStub, DialogStub, ButtonStub, PickerStub]},
    });
    TestBed.configureTestingModule({
      imports: [DraftTargetComponent, TranslocoTestingModule.forRoot({
        langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true,
      })],
      providers: [
        provideRouter([]),
        {provide: PersistentChatService, useValue: chat},
        {provide: CloudRootService, useValue: cloudRoot},
        {provide: UserService, useValue: {currentUser: signal({id: 'u1', default_project_id: 'p-mine'})}},
      ],
    });
    const fixture = TestBed.createComponent(DraftTargetComponent);
    fixture.detectChanges();
    const el = fixture.nativeElement as HTMLElement;
    const text = (id: string) => el.querySelector(`[data-testid="${id}"]`)?.textContent?.replace(/\s+/g, ' ').trim();
    return {fixture, el, chat, cloudRoot, text};
  }

  it('names the project and the workspace, and why the workspace is a Container', () => {
    const {el, text} = setup();
    expect([...el.querySelectorAll('option')].map((o) => o.textContent?.trim())).toEqual(['Personal project', 'Hotel Lindenhafen']);
    expect(text('draft-workspace')).toContain('Workspace: Container (because this Expert uses a shell)');
  });

  it('says no more than the workspace when it is a plain default', () => {
    const {text} = setup({draftWorkspacePreview: signal({
      backend: 'virtual', source: 'default', binding: null, sources: {tier: 'installation', template: null},
    })});
    expect(text('draft-workspace')).toMatch(/Workspace: Virtual$/);
  });

  it.each<[WorkspaceChoice, string]>([
    [{kind: 'none'}, 'No workspace'],
    [{kind: 'ref', ref: {name: 'big', scope: {kind: 'Catalog', name: 'shared'}}, backend: 'sandbox', label: 'Big box'}, 'Big box'],
    [{kind: 'inline', spec: {backend: 'sandbox'}} as WorkspaceChoice, 'Custom (this run only)'],
  ])('names a chosen workspace: %j', (choice, expected) => {
    const {text} = setup({draftWorkspaceChoice: signal(choice)});
    expect(text('draft-workspace')).toBe(`dnsWorkspace: ${expected}`);
  });

  it('changes the project where it is shown', () => {
    const {el, chat} = setup();
    const select = el.querySelector('select')!;
    select.value = 'p-mine';
    select.dispatchEvent(new Event('change'));
    expect(chat.setDraftProject).toHaveBeenCalledExactlyOnceWith('p-mine');
  });

  it('opens the workspace choice from the line', () => {
    const {fixture, el} = setup();
    expect(el.querySelector('[role="dialog"]')).toBeNull();
    el.querySelector<HTMLButtonElement>('[data-testid="draft-workspace"]')!.click();
    fixture.detectChanges();
    expect(el.querySelector('[role="dialog"]')).not.toBeNull();
  });

  it('claims no workspace before the first answer, and leaves it to the recovery card after a refused start', () => {
    const first = setup({draftWorkspacePreview: signal(null)});
    expect(first.text('draft-workspace')).toBeUndefined();
    TestBed.resetTestingModule();
    const recovering = setup({outbox: signal([{}])});
    expect(recovering.text('draft-workspace')).toBeUndefined();
    expect(recovering.text('draft-project')).toContain('Hotel Lindenhafen');
    expect(recovering.text('draft-connect-cloud')).toBeUndefined();
  });

  it('offers to connect the cloud, and says which sessions it is for in another project', () => {
    const other = setup();
    expect(other.cloudRoot.load).toHaveBeenCalledOnce();
    const link = other.el.querySelector<HTMLAnchorElement>('[data-testid="draft-connect-cloud"]')!;
    expect(link.getAttribute('href')).toBe('/datasources');
    // The short words are a phone's, drawn in place of the full ones.
    expect(link.querySelector('.target__full')?.textContent?.trim()).toBe('Connect your cloud to use it in sessions of your personal project');
    expect(link.querySelector('[aria-hidden="true"]')?.textContent?.trim()).toBe('Connect cloud');
    TestBed.resetTestingModule();
    const own = setup({draftProjectId: signal('p-mine')});
    expect(own.el.querySelector('.target__full')?.textContent?.trim()).toBe('Connect your cloud to use it in sessions');
  });

  it.each([
    [null],
    [{supported: false, state: 'unsupported'}],
    [{supported: true, state: 'connecting'}],
    [{supported: true, state: 'connected'}],
    [{supported: true, state: 'failed'}],
    [{supported: true, state: 'revoked'}],
  ])('offers nothing otherwise: %j', (status) => {
    expect(setup({}, status).text('draft-connect-cloud')).toBeUndefined();
  });
});
