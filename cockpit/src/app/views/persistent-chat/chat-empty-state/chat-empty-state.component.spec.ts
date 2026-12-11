import {afterEach, beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import {Component, ElementRef, EventEmitter, Input, Output, signal, ɵresolveComponentResources} from '@angular/core';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import {By} from '@angular/platform-browser';
import {provideRouter} from '@angular/router';
import {HttpClient, HttpErrorResponse, type HttpParams} from '@angular/common/http';
import {TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {type Observable, of, throwError} from 'rxjs';
import {ChatEmptyStateComponent} from './chat-empty-state.component';
import en from '../../../../assets/i18n/en.json';
import legionFixture from '../../../core/models/fixtures/legion.json';
import type {LegionRead} from '../../../core/models/legion.model';
import type {UserSettings} from '../../../core/models/api.model';
import {LegionService} from '../../../core/services/legion.service';
import {SettingsService} from '../../../core/services/settings.service';
import {ViewModeService} from '../../../core/services/view-mode.service';
import {LEGION_VIEW_MIRROR_KEY, type PreferencesLoad} from '../../../core/util/legion-switch';
import {AppSelectComponent} from '../../../ui/select';
import {AppButtonComponent} from '../../../ui/button';
import {WorkspacePickerComponent} from '../../agent-settings/workspace-picker.component';
import {LegionComponent} from '../../legion/legion.component';

const READ = legionFixture as unknown as LegionRead;

// Vitest's JIT transform does not retain model()/viewChild() metadata. Keep
// the production recovery template, substituting only the shared UI controls.
@Component({
  selector: 'app-select', standalone: true,
  inputs: ['value', 'ariaLabel', 'size'], outputs: ['changed'],
  template: '<select [value]="value" [attr.aria-label]="ariaLabel" (change)="changed.emit($any($event.target).value)"><ng-content /></select>',
})
class SelectStub {
  value = '';
  ariaLabel = '';
  size = '';
  changed = new EventEmitter<string>();
}

@Component({
  selector: 'app-button', standalone: true,
  inputs: ['disabled', 'size'], outputs: ['clicked'],
  template: '<button [disabled]="disabled" (click)="clicked.emit()"><ng-content /></button>',
})
class ButtonStub {
  disabled = false;
  size = '';
  clicked = new EventEmitter<void>();
}

// The real picker loads data; this render spec only needs it to exist.
@Component({selector: 'app-workspace-picker', standalone: true, template: ''})
class WorkspacePickerStub {
  @Input() role = 'session';
  @Input() projectId: string | null = null;
  @Input() preview: unknown = null;
  @Input() choice: unknown = null;
  @Output() choiceChange = new EventEmitter<unknown>();
  @Input() showNetwork = false;
  @Input() networkPreview: unknown = null;
  @Input() networkTier: unknown = null;
  @Output() networkTierChange = new EventEmitter<unknown>();
}

// The legion draws itself (legion.component.spec.ts); a parent's binding to a
// child's signal input is dropped in this pipeline, so the landing hands its
// read and room to a stand-in that keeps them.
@Component({selector: 'app-legion', standalone: true, template: '<div class="legion-stub"></div>'})
class LegionStub {
  @Input() read: LegionRead | null = null;
  @Input() roomPx: number | null = null;
  @Output() shownChange = new EventEmitter<boolean>();
}

describe('ChatEmptyStateComponent', () => {
  afterEach(() => TestBed.resetTestingModule());

  function create() {
    TestBed.configureTestingModule({
      providers: [
        {provide: LegionService, useValue: {
          read: signal(null), showStarterPrompts: signal(false), start: vi.fn(), stop: vi.fn(),
        }},
        {provide: ElementRef, useValue: new ElementRef(document.createElement('div'))},
      ],
    });
    return TestBed.runInInjectionContext(() => new ChatEmptyStateComponent());
  }

  it('re-emits a picked suggestion to the parent', () => {
    const component = create();
    const seen: unknown[] = [];
    component.suggestionPicked.subscribe((s) => seen.push(s));

    component.pick({icon: 'route', text: 'Review the manifest'});

    expect(seen).toEqual([{icon: 'route', text: 'Review the manifest'}]);
  });

  it('re-emits the connector toggle as a boolean', () => {
    const component = create();
    const seen: boolean[] = [];
    component.connectorsToggled.subscribe((v) => seen.push(v));

    component.onConnectorsToggle({target: {checked: true}} as unknown as Event);

    expect(seen).toEqual([true]);
  });
});

/** How the user's switch and the server answer, for one landing. */
interface Situation {
  /** The device's mirror of the switch (`cockpit:legionView`); null: none. */
  mirror?: string | null;
  load?: PreferencesLoad;
  prefs?: UserSettings;
  /** The read's answer; the committed fixture by default. */
  answer?: () => Observable<unknown>;
}

// Rendering assertions need the real template compiled (variant switches
// markup, not just data), so TestBed rather than the injection context
// above — same split as cloud-review-banner.component.spec.ts, this
// component's sibling extracted for the same CSS-budget reason. The landing's
// LegionService is the real one, fed by stand-ins for HTTP and the switch.
describe('ChatEmptyStateComponent variants', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(() => localStorage.removeItem(LEGION_VIEW_MIRROR_KEY));

  afterEach(() => {
    TestBed.resetTestingModule();
    localStorage.removeItem(LEGION_VIEW_MIRROR_KEY);
    vi.unstubAllGlobals();
  });

  function setup(inputs: Record<string, unknown>, situation: Situation = {}) {
    if (situation.mirror != null) localStorage.setItem(LEGION_VIEW_MIRROR_KEY, situation.mirror);
    const http = {
      get: vi.fn((_url: string, _options?: {params?: HttpParams}) => (situation.answer ?? (() => of(READ)))()),
    };
    const settings = {
      preferences: signal<UserSettings>(situation.prefs ?? {}),
      preferencesLoad: signal<PreferencesLoad>(situation.load ?? 'answered'),
    };
    TestBed.overrideComponent(ChatEmptyStateComponent, {
      remove: {imports: [AppSelectComponent, AppButtonComponent, WorkspacePickerComponent, LegionComponent]},
      add: {imports: [SelectStub, ButtonStub, WorkspacePickerStub, LegionStub]},
    });
    TestBed.overrideComponent(ChatEmptyStateComponent, {
      set: {styleUrl: undefined, styleUrls: []},
    });
    TestBed.configureTestingModule({
      imports: [
        ChatEmptyStateComponent,
        TranslocoTestingModule.forRoot({
          langs: {en},
          translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
        }),
      ],
      providers: [
        provideRouter([]),
        {provide: HttpClient, useValue: http},
        {provide: SettingsService, useValue: settings},
        {provide: ViewModeService, useValue: {effectiveMode: signal('all')}},
      ],
    });
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setActiveLang('en');
    const fixture = TestBed.createComponent(ChatEmptyStateComponent);
    // Assigned rather than setInput() — this vitest pipeline drops
    // signal-input metadata (see job-tool-card-panel.spec.ts).
    const inst = fixture.componentInstance as unknown as Record<string, unknown>;
    for (const [k, v] of Object.entries(inputs)) inst[k] = () => v;
    return {fixture, http, settings, root: fixture.nativeElement as HTMLElement};
  }

  /** Render, run the effects (the landing starts its read in one), render again. */
  async function settle(fixture: ComponentFixture<ChatEmptyStateComponent>): Promise<void> {
    fixture.detectChanges();
    TestBed.tick();
    // The workspace picker sits in an @defer block; let it resolve and render.
    await fixture.whenStable();
    fixture.detectChanges();
  }

  async function mount(inputs: Record<string, unknown>, situation: Situation = {}) {
    const mounted = setup(inputs, situation);
    await settle(mounted.fixture);
    return mounted;
  }

  async function render(inputs: Record<string, unknown>, situation: Situation = {}): Promise<HTMLElement> {
    return (await mount(inputs, situation)).root;
  }

  const text = (root: HTMLElement) => (root.textContent ?? '').replace(/\s+/g, ' ').trim();
  const legionOf = (fixture: ComponentFixture<ChatEmptyStateComponent>) =>
    fixture.debugElement.query(By.directive(LegionStub))?.componentInstance as LegionStub | undefined;
  const prompts = [{icon: 'route', text: 'Review the manifest'}];
  const switchedOff: Situation = {prefs: {legion_view: false}};

  // ---- The legion in the middle (WP3) -------------------------------------

  it('draws the legion on the draft landing from one landing read, in place of the starter prompts', async () => {
    const {fixture, http, root} = await mount({variant: 'draft', suggestions: prompts});

    expect(http.get).toHaveBeenCalledTimes(1);
    const [url, options] = http.get.mock.calls[0];
    expect(url).toMatch(/\/me\/legion$/);
    expect(options?.params?.get('frames')).toBe('9');
    expect(options?.params?.get('dots')).toBe('9');
    expect(legionOf(fixture)?.read).toEqual(READ);
    expect(root.querySelector('.suggestion-grid')).toBeNull();
    expect(text(root)).not.toContain('Review the manifest');
  });

  it('shows the legion on "ready" and drops "…pick a starting point below"', async () => {
    const {fixture, root} = await mount({variant: 'ready', suggestions: prompts});

    expect(legionOf(fixture)?.read).toEqual(READ);
    expect(root.querySelector('.empty-subtitle')).toBeNull();
    expect(text(root)).not.toContain('pick a starting point below');
    expect(text(root)).toContain(en.chat.empty.title);
  });

  it('keeps the workspace-creation message on "ready" while the legion shows', async () => {
    const {fixture, root} = await mount({variant: 'ready', suggestions: [], workspaceCreation: {
      stage: 'readiness', state: 'attention', reason_code: 'invalid_image',
      readiness_deadline_at: null, exit_code: null,
    }});
    expect(legionOf(fixture)).toBeTruthy();
    expect(text(root)).toContain('Workspace needs attention');
  });

  it('takes board J\'s geometry while the legion shows, and gives it back when the fold puts the legion away', async () => {
    const {fixture, root} = await mount({variant: 'draft', suggestions: []});
    const inner = () => root.querySelector('.empty-inner')!;
    expect(inner().classList).toContain('empty-inner--legion');

    legionOf(fixture)!.shownChange.emit(false);
    fixture.detectChanges();
    expect(inner().classList).not.toContain('empty-inner--legion');

    legionOf(fixture)!.shownChange.emit(true);
    fixture.detectChanges();
    expect(inner().classList).toContain('empty-inner--legion');
  });

  // ---- The switch and the old server: the starter prompts (WP6, § The switch)

  it('shows the starter prompts and never reads when the account switched the legion off', async () => {
    const {fixture, http, root} = await mount({variant: 'draft', suggestions: prompts}, switchedOff);

    expect(http.get).not.toHaveBeenCalled();
    expect(legionOf(fixture)).toBeUndefined();
    expect(root.querySelector('.suggestion-chip')?.textContent).toContain('Review the manifest');
    expect(root.querySelector('.empty-inner')!.classList).not.toContain('empty-inner--legion');
  });

  it('decides from the device mirror before the account answers: off shows the prompts at once', async () => {
    const {http, root} = await mount({variant: 'draft', suggestions: prompts}, {mirror: 'false', load: 'pending'});

    expect(http.get).not.toHaveBeenCalled();
    expect(root.querySelector('.suggestion-chip')).not.toBeNull();
  });

  it('decides from the device mirror before the account answers: on reads at once', async () => {
    const {fixture, http} = await mount({variant: 'draft', suggestions: prompts}, {mirror: 'true', load: 'pending'});

    expect(http.get).toHaveBeenCalledTimes(1);
    expect(legionOf(fixture)?.read).toEqual(READ);
  });

  it('waits on a first visit until the preferences load, reading nothing and showing neither', async () => {
    const {fixture, http, settings, root} = await mount({variant: 'draft', suggestions: prompts}, {load: 'pending'});

    expect(http.get).not.toHaveBeenCalled();
    expect(legionOf(fixture)).toBeUndefined();
    expect(root.querySelector('.suggestion-grid')).toBeNull();
    // Today's geometry while it waits: nothing has moved yet.
    expect(root.querySelector('.empty-inner')!.classList).not.toContain('empty-inner--legion');

    settings.preferencesLoad.set('answered');
    await settle(fixture);

    expect(http.get).toHaveBeenCalledTimes(1);
    expect(legionOf(fixture)?.read).toEqual(READ);
  });

  it('brings the starter prompts back when the server is too old to know the read (404)', async () => {
    const {fixture, http, root} = await mount({variant: 'draft', suggestions: prompts}, {
      answer: () => throwError(() => new HttpErrorResponse({status: 404, url: '/api/me/legion'})),
    });

    expect(http.get).toHaveBeenCalledTimes(1);
    expect(legionOf(fixture)).toBeUndefined();
    expect(root.querySelector('.suggestion-chip')?.textContent).toContain('Review the manifest');
  });

  it('says nothing about a failed first read: neither the legion nor the prompts, the title stays', async () => {
    const {fixture, root} = await mount({variant: 'ready', suggestions: prompts}, {
      answer: () => throwError(() => new HttpErrorResponse({status: 503})),
    });

    expect(legionOf(fixture)).toBeUndefined();
    expect(root.querySelector('.suggestion-grid')).toBeNull();
    // Beside the vexillum, only the title: no error text, no subtitle.
    const lines = [...root.querySelector('.empty-inner')!.children]
      .filter((el) => !el.classList.contains('empty-mark'))
      .map((el) => text(el as HTMLElement));
    expect(lines).toEqual([en.chat.empty.title]);
  });

  it('stays as it was before the legion above a refused start\'s recovery card: prompts, today\'s geometry, no read', async () => {
    const {fixture, http, root} = await mount({variant: 'draft', suggestions: prompts, recovering: true});

    expect(http.get).not.toHaveBeenCalled();
    expect(legionOf(fixture)).toBeUndefined();
    expect(root.querySelector('.suggestion-chip')?.textContent).toContain('Review the manifest');
    expect(root.querySelector('.empty-inner')!.classList).not.toContain('empty-inner--legion');
  });

  it('keeps the "ready" subtitle over the starter prompts, where it is true', async () => {
    const root = await render({variant: 'ready', suggestions: prompts}, switchedOff);
    expect(text(root)).toContain('The agent is connected and listening');
    expect(root.querySelector('.suggestion-chip')?.textContent).toContain('Review the manifest');
  });

  // ---- Opening, and the room the fold may use ------------------------------

  it('tells the parent the landing opened, for the composer focus', async () => {
    const {fixture} = setup({variant: 'draft', suggestions: []});
    const opened = vi.fn();
    fixture.componentInstance.landingOpened.subscribe(opened);
    await settle(fixture);
    expect(opened).toHaveBeenCalledTimes(1);
  });

  it('measures the room on the scroller and the landing, minus what always stays', async () => {
    const observers: Array<{callback: () => void; observed: Element[]}> = [];
    vi.stubGlobal('ResizeObserver', class {
      readonly observed: Element[] = [];
      constructor(readonly callback: () => void) {
        observers.push(this);
      }
      observe(element: Element): void {
        this.observed.push(element);
      }
      disconnect(): void {}
    });
    const scroller = document.createElement('div');
    scroller.style.padding = '16px';
    Object.defineProperty(scroller, 'clientHeight', {value: 723});

    const {fixture, root} = await mount({variant: 'draft', suggestions: [], scroller});

    const landing = root.querySelector<HTMLElement>('.empty-inner')!;
    expect(observers).toHaveLength(1);
    expect(observers[0].observed).toEqual([scroller, landing]);

    // The landing is 600 px tall, 300 of them the legion: 300 always stay.
    landing.getBoundingClientRect = () => ({height: 600}) as DOMRect;
    root.querySelector<HTMLElement>('app-legion')!.getBoundingClientRect = () => ({height: 300}) as DOMRect;
    observers[0].callback();
    fixture.detectChanges();

    expect(legionOf(fixture)?.roomPx).toBe(723 - 32 - 300);
  });

  // ---- The draft's own controls: gone (WP5) --------------------------------

  it('renders neither the connectors control nor the advanced link for "ready"', async () => {
    const root = await render({variant: 'ready', suggestions: []}, switchedOff);
    expect(root.querySelector('.draft-connectors')).toBeNull();
    expect(root.querySelector('.draft-advanced')).toBeNull();
    // The other half of "two i18n keys": ready's own copy, not draft's.
    expect(text(root)).toContain('The agent is connected and listening');
  });

  it('does not claim the agent is listening while typed creation needs attention', async () => {
    const root = await render({variant: 'ready', suggestions: [], workspaceCreation: {
      stage: 'readiness', state: 'attention', reason_code: 'invalid_image',
      readiness_deadline_at: null, exit_code: null,
    }}, switchedOff);
    expect(text(root)).toContain('Workspace needs attention');
    expect(text(root)).not.toContain('agent is connected and listening');
  });

  it('passes the exit code to the typed creation subtitle', async () => {
    const root = await render({variant: 'ready', suggestions: [], workspaceCreation: {
      stage: 'readiness', state: 'attention', reason_code: 'container_exited',
      readiness_deadline_at: null, exit_code: 3,
    }});
    expect(text(root)).toContain('its container exited with code 3 before it was ready');
  });

  it('renders neither the connectors control, the advanced link nor a subtitle for "draft"', async () => {
    // Its hint is the composer's placeholder, its options the header's
    // Settings button, a failed load the line with Retry above the input.
    for (const situation of [{}, switchedOff]) {
      const root = await render({
        variant: 'draft',
        suggestions: prompts,
        connectorsEnabled: true,
        connectorsError: true,
        datasourceCount: 2,
      }, situation);
      expect(root.querySelector('.draft-connectors')).toBeNull();
      expect(root.querySelector('.draft-advanced')).toBeNull();
      expect(root.querySelector('a')).toBeNull();
      expect(root.querySelector('.empty-subtitle')).toBeNull();
      expect(text(root)).not.toContain('Just start typing');
      expect(text(root)).not.toContain('Default connectors');
      expect(text(root)).toContain(en.chat.draft.title);
      TestBed.resetTestingModule();
    }
  });

  it('keeps a recovering draft to its title and the starter prompts: the card below has the controls', async () => {
    const root = await render({variant: 'draft', suggestions: prompts, recovering: true, connectorsError: true});
    expect(root.querySelector('.draft-connectors')).toBeNull();
    expect(root.querySelector('.empty-subtitle')).toBeNull();
    expect(root.querySelector('.suggestion-chip')?.textContent).toContain('Review the manifest');
  });

  // ---- recovery: unchanged --------------------------------------------------

  it('renders recovery controls without navigating away from retained messages', async () => {
    const {fixture, http, root} = await mount({
      variant: 'recovery', suggestions: [], connectorsEnabled: true,
      datasourceCount: 1,
    });
    expect(root.querySelector('[data-testid="draft-recovery"]')).not.toBeNull();
    expect(root.querySelector('input[type="checkbox"]')).not.toBeNull();
    expect(root.querySelector('app-workspace-picker')).not.toBeNull();
    expect(root.querySelector('.draft-retry button')?.textContent).toContain('Retry sending');
    expect(text(root)).toContain('Your messages have not been sent');
    expect(root.querySelector('.draft-advanced')).toBeNull();
    expect(root.querySelector('.empty-mark')).toBeNull();
    // Its own failure content, never the legion.
    expect(http.get).not.toHaveBeenCalled();
    expect(legionOf(fixture)).toBeUndefined();
  });

  it('does not tell the parent a recovery opened: the composer focus is the landing\'s', async () => {
    const {fixture} = setup({variant: 'recovery', suggestions: []});
    const opened = vi.fn();
    fixture.componentInstance.landingOpened.subscribe(opened);
    await settle(fixture);
    expect(opened).not.toHaveBeenCalled();
  });

  it("offers the draft's network beside its workspace, and passes a choice up", async () => {
    const network = {effective: {tier: 'internet-only', source: 'project'}, installation: 'internet-only', choices: []};
    const {fixture} = await mount({
      variant: 'recovery', suggestions: [], networkTier: 'no-internet', networkPreview: network,
    });
    const picker = fixture.debugElement.query(By.directive(WorkspacePickerStub)).componentInstance as WorkspacePickerStub;
    expect(picker.showNetwork).toBe(true);
    expect(picker.networkTier).toBe('no-internet');
    expect(picker.networkPreview).toBe(network);
    const seen: unknown[] = [];
    fixture.componentInstance.networkTierChanged.subscribe((tier) => seen.push(tier));
    picker.networkTierChange.emit(null);
    expect(seen).toEqual([null]);
  });

  it('keeps correction controls available when the new preview is refused', async () => {
    const root = await render({
      variant: 'recovery', suggestions: [], connectorsError: true,
    });
    expect(root.querySelector('app-workspace-picker')).not.toBeNull();
    expect(root.querySelector<HTMLInputElement>('input[type="checkbox"]')?.disabled).toBe(false);
    expect(root.querySelector<HTMLButtonElement>('.draft-retry button')?.disabled).toBe(true);
    expect(root.querySelector('.draft-connectors-error button')).not.toBeNull();
  });
});
