/**
 * Settings → Persistent Agent: the "Workspace backend" field is gone (Slice
 * A2b §6, "Settings page") — the default now lives on the personal project,
 * and this page only links to it.
 */
import { CUSTOM_ELEMENTS_SCHEMA, Pipe, signal, ɵresolveComponentResources } from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { beforeAll, describe, expect, it, vi } from 'vitest';
import { of, throwError } from 'rxjs';
import { SettingsComponent, type SettingsSection } from './settings.component';
import { SettingsService } from '../../core/services/settings.service';
import { UserService } from '../../core/services/user.service';
import { McpTokenService } from '../../core/services/mcp-token.service';
import { ModelService } from '../../core/services/model.service';
import { ApiService } from '../../core/services/api.service';
import { ViewModeService } from '../../core/services/view-mode.service';
import { CapabilitiesService } from '../../core/services/capabilities.service';
import { I18nService } from '../../core/services/i18n.service';
import { TranslocoService } from '@jsverse/transloco';
import { ActivatedRoute, Router } from '@angular/router';
import { User } from '../../core/models/api.model';
import { AppToastService } from '../../ui/toast';

function makeSettingsService() {
  return {
    preferences: signal({}),
    timezone: signal('Europe/Berlin'),
    resolvedDefaults: signal({}),
    unavailablePreferences: signal({}),
    loadPreferences: vi.fn(),
    updatePreferences: vi.fn(() => of({ status: 'ok' })),
    setLegionView: vi.fn((_on: boolean) => of({ status: 'updated' })),
    getSubscriptionsStatus: vi.fn(() => of({ reachable: false, connected: false, proxy_url: '', error: null, accounts: [], model_count: 0, providers: [] })),
    getSubscriptionAccounts: vi.fn(() => of({ accounts: [] })),
    getSubscriptionUsage: vi.fn(() => of({ available: false, reason: 'unsupported_provider' })),
    disconnectSubscriptionAccount: vi.fn(() => of({ status: 'deleted' })),
    startSubscriptionLogin: vi.fn(),
    pollSubscriptionLogin: vi.fn(),
    submitSubscriptionCallback: vi.fn(),
    cancelSubscriptionLogin: vi.fn(),
    getMainCloud: vi.fn(() => of(null)),
  };
}

@Pipe({ name: 'transloco', standalone: true })
class TestTranslocoPipe {
  transform(key: string): string {
    return key;
  }
}

function setup(
  service: ReturnType<typeof makeSettingsService>,
  renderTemplate = false,
  section: SettingsSection = 'defaults',
  user: Partial<User> | null = { id: 'u1', is_admin: true },
) {
  TestBed.resetTestingModule();
  TestBed.configureTestingModule({
    imports: [SettingsComponent],
    providers: [
      { provide: SettingsService, useValue: service },
      {
        provide: UserService,
        useValue: {
          currentUser: signal(user),
          currentUserId: signal(user?.id ?? null),
          isAdmin: signal(!!user?.is_admin),
        },
      },
      { provide: McpTokenService, useValue: { tokens: signal([]), loadTokens: vi.fn() } },
      {
        provide: ModelService,
        useValue: {
          models: signal([]),
          auxiliaryModels: signal([]), embeddingModels: signal([]), ttsModels: signal([]),
          visionModels: signal([]), whisperModels: signal([]),
          groups: signal([]),
          load: vi.fn(),
          loading: signal(false),
          loaded: signal(true),
        },
      },
      {
        provide: ApiService,
        useValue: {
          getMyCapabilities: () => of(null),
          getProjects: () => of([]),
          getExperts: () => of([]),
          getExpertDefaults: () => of({ defaults: { worker: { personal: null, effective: null }, session: { personal: null, effective: null } } }),
          getTtsLibrarySetting: () => of({ enabled: false }),
          listTtsVoices: () => of([]),
        },
      },
      { provide: ViewModeService, useValue: { viewMode: signal('desktop'), setMode: vi.fn() } },
      {
        provide: CapabilitiesService,
        useValue: {
          grants: signal(null),
          loadFailed: signal(false),
          load: vi.fn(),
          permissionRestricted: signal(false),
          allowsPermissionMode: () => true,
        },
      },
      { provide: I18nService, useValue: { activeLang: signal('en'), setLanguage: vi.fn() } },
      {
        provide: TranslocoService,
        useValue: { translate: (key: string) => key, getActiveLang: () => 'en' },
      },
      { provide: Router, useValue: { navigate: vi.fn(), navigateByUrl: vi.fn() } },
      { provide: ActivatedRoute, useValue: { snapshot: { data: { section } } } },
    ],
  });
  TestBed.overrideComponent(SettingsComponent, {
    set: renderTemplate
      ? { imports: [TestTranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA] }
      : { imports: [], schemas: [CUSTOM_ELEMENTS_SCHEMA], template: '' },
  });
  const fixture = TestBed.createComponent(SettingsComponent);
  fixture.detectChanges();
  return fixture;
}

describe('SettingsComponent — persistent agent workspace field', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  it('no longer saves a workspace backend', () => {
    const service = makeSettingsService();
    service.preferences.set({
      persistent_agent: {
        model: 'claude-sonnet-4-6',
        permission_mode: 'read_only',
        idle_timeout_minutes: 30,
      },
    } as never);
    const fixture = setup(service);
    const component = fixture.componentInstance;

    component.savePersistentAgent();

    expect(service.updatePreferences).toHaveBeenCalledTimes(1);
    const sent = service.updatePreferences.mock.calls.at(-1)![0] as {
      persistent_agent: Record<string, unknown>;
    };
    expect(sent.persistent_agent).not.toHaveProperty('workspace_backend');
  });

  it('loads a preference saved as `supervised` as read_only and saves it back canonical', () => {
    const service = makeSettingsService();
    service.preferences.set({
      persistent_agent: { permission_mode: 'supervised' },
    } as never);
    service.resolvedDefaults.set({
      persistent_agent: { permission_mode: 'supervised' },
    } as never);
    const component = setup(service).componentInstance;

    expect(component.paPermissionMode()).toBe('read_only');
    expect(component.resolvedPaPermissionMode()).toBe('read_only');

    component.savePersistentAgent();
    const sent = service.updatePreferences.mock.calls.at(-1)![0] as {
      persistent_agent: Record<string, unknown>;
    };
    expect(sent.persistent_agent['permission_mode']).toBe('read_only');
  });

  it('replaces the field with a link to the personal project when one exists', () => {
    const fixture = setup(makeSettingsService(), true, 'defaults', {
      id: 'u1',
      is_admin: true,
      default_project_id: 'proj-1',
    } as never);
    const el = fixture.nativeElement as HTMLElement;

    const hint = [...el.querySelectorAll('p.field-hint')].find((p) =>
      p.textContent!.includes('settings.persistent.workspaceMoved'),
    );
    expect(hint).toBeTruthy();
    const link = hint!.querySelector('a');
    expect(link?.textContent?.trim()).toBe('settings.persistent.workspaceMovedLink');

    // The field it replaced is gone.
    expect(el.textContent).not.toContain('settings.persistent.workspaceBackend');
  });

  it('shows the text without a link when the user has no personal project', () => {
    const fixture = setup(makeSettingsService(), true, 'defaults', {
      id: 'u1',
      is_admin: true,
      default_project_id: null,
    } as never);
    const el = fixture.nativeElement as HTMLElement;

    const hint = [...el.querySelectorAll('p.field-hint')].find((p) =>
      p.textContent!.includes('settings.persistent.workspaceMoved'),
    );
    expect(hint).toBeTruthy();
    expect(hint!.querySelector('a')).toBeNull();
  });
});

describe('SettingsComponent — unavailable model preferences', () => {
  // unavailable_model_handling.md §7: a stored default naming a disabled model
  // used to render as a blank select, and a failed or unsaved change was
  // invisible (main-dev, 2026-10-08).
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  function staleService() {
    const service = makeSettingsService();
    service.preferences.set({ default_model: 'MiniMax-M3' } as never);
    service.unavailablePreferences.set({ default_model: 'disabled' } as never);
    return service;
  }

  it('keeps the stored model visible and explains it', () => {
    const fixture = setup(staleService());
    const component = fixture.componentInstance;

    expect(component.storedUnavailable('default_model')).toBe('MiniMax-M3');
    expect(component.storedUnavailable('default_auxiliary_model')).toBeNull();
    expect(component.unavailableHint('default_model', component.prefModel())).toBe(
      'settings.preferences.modelUnavailable',
    );
    // Once another model is picked the warning describes nothing on screen.
    component.prefModel.set('gpt-6-astra');
    expect(component.unavailableHint('default_model', component.prefModel())).toBe('');
  });

  it('renders the stored model as an unavailable option instead of a blank select', () => {
    const fixture = setup(staleService(), true);
    const option = (fixture.nativeElement as HTMLElement).querySelector(
      '[data-testid="pref-model-unavailable-option"]',
    );
    expect(option?.textContent).toContain('MiniMax-M3');
    expect(option?.textContent).toContain('settings.preferences.unavailable');
  });

  it('shows a helper model the user may not use as "— not available to you"', () => {
    const service = makeSettingsService();
    service.preferences.set({ default_vision_model: 'gpt-vision-restricted' } as never);
    service.unavailablePreferences.set({ default_vision_model: 'not_allowed' } as never);
    const fixture = setup(service, true);
    const component = fixture.componentInstance;

    expect(component.storedUnavailable('default_vision_model')).toBe('gpt-vision-restricted');
    expect(component.storedUnavailableLabel('default_vision_model', 'gpt-vision-restricted')).toBe(
      'common.modelNotAvailable',
    );
    expect(component.unavailableHint('default_vision_model', component.prefVisionModel() ?? 'gpt-vision-restricted'))
      .toBe('settings.preferences.modelNotAllowed');
    const option = (fixture.nativeElement as HTMLElement).querySelector(
      '[data-testid="pref-vision-unavailable-option"]',
    );
    expect(option).not.toBeNull();
  });

  it('a stored helper pick missing from the list shows too, even unflagged', () => {
    const service = makeSettingsService();
    service.preferences.set({ default_whisper_model: 'whisper-gone' } as never);
    const fixture = setup(service);
    const component = fixture.componentInstance;

    expect(component.storedUnavailable('default_whisper_model')).toBe('whisper-gone');
    expect(component.storedUnavailableLabel('default_whisper_model', 'whisper-gone')).toBe(
      'common.modelNotAvailable',
    );
    // Not flagged by the server: no warning under the field.
    expect(component.unavailableHint('default_whisper_model', 'whisper-gone')).toBe('');
  });

  it('marks an unsaved pick', () => {
    const fixture = setup(staleService());
    const component = fixture.componentInstance;

    expect(component.prefsDirty()).toBe(false);
    component.prefModel.set('gpt-6-astra');
    expect(component.prefsDirty()).toBe(true);
  });

  it("shows the server's refusal when a save fails", () => {
    const service = staleService();
    service.updatePreferences.mockReturnValue(
      throwError(() => ({
        error: {
          detail: {
            code: 'model.unavailable',
            message: 'The model `MiniMax-M3` (main model) is no longer available.',
          },
        },
      })) as never,
    );
    const fixture = setup(service);
    const toast = TestBed.inject(AppToastService);
    const danger = vi.spyOn(toast, 'danger');

    fixture.componentInstance.savePreferences();

    expect(danger).toHaveBeenCalledWith(
      'The model `MiniMax-M3` (main model) is no longer available.',
    );
    expect(fixture.componentInstance.savingPrefs()).toBe(false);
  });
});

describe('SettingsComponent — settings nothing reads', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  it('offers the embedding model and no provider: the model brings its endpoint', () => {
    const service = makeSettingsService();
    // Still stored from the control that is gone.
    service.preferences.set({ default_embedding_model: 'embed', embedding_provider: 'openrouter' });
    const fixture = setup(service, true);
    const labels = [...(fixture.nativeElement as HTMLElement).querySelectorAll('app-form-field')]
      .map((field) => (field as unknown as { label: string }).label);
    expect(labels).toContain('settings.preferences.embeddingModel');
    expect(labels).not.toContain('settings.preferences.embeddingProvider');
    expect(fixture.componentInstance.prefsDirty()).toBe(false);

    fixture.componentInstance.savePreferences();
    const saved = (service.updatePreferences.mock.calls as unknown as Record<string, unknown>[][])[0][0];
    expect(saved['default_embedding_model']).toBe('embed');
    expect(saved).not.toHaveProperty('embedding_provider');
  });

  it('saves only the notification channels a person can switch', () => {
    const service = makeSettingsService();
    const fixture = setup(service);
    fixture.componentInstance.saveCommunication();
    const [{ communication }] = (
      service.updatePreferences.mock.calls as unknown as { communication: { channels: object } }[][]
    )[0];
    expect(Object.keys(communication.channels)).toEqual([
      'email', 'ntfy', 'slack_webhook', 'discord_webhook',
    ]);
  });
});

describe('SettingsComponent — the legion switch', () => {
  // legion_view_on_the_new_chat_landing.md § The switch: its own section in
  // Settings → General, on the account, on unless the account says false.
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  function legionSwitch(fixture: ReturnType<typeof setup>) {
    const section = (fixture.nativeElement as HTMLElement).querySelector(
      '[data-testid="settings-legion-view"]',
    );
    const toggle = section?.querySelector('app-switch') as
      | (HTMLElement & { checked?: boolean })
      | null
      | undefined;
    return { section, toggle };
  }

  it('renders its own section in General, on when the account says nothing', () => {
    const fixture = setup(makeSettingsService(), true, 'general');
    const { section, toggle } = legionSwitch(fixture);

    expect(section?.querySelector('h2')?.textContent).toContain('settings.legionView.title');
    expect(section?.textContent).toContain('settings.legionView.desc');
    expect(toggle?.textContent).toContain('settings.legionView.label');
    expect(toggle?.checked).toBe(true);
    // Not part of the device-local "Chat display" section.
    expect(section?.textContent).not.toContain('settings.chatDisplay');
  });

  it('shows the account value and follows it', () => {
    const service = makeSettingsService();
    service.preferences.set({ legion_view: false } as never);
    const fixture = setup(service, true, 'general');
    expect(legionSwitch(fixture).toggle?.checked).toBe(false);

    service.preferences.set({ legion_view: true } as never);
    fixture.detectChanges();
    expect(legionSwitch(fixture).toggle?.checked).toBe(true);
  });

  it('is not on the other settings pages', () => {
    const fixture = setup(makeSettingsService(), true, 'defaults');
    expect(legionSwitch(fixture).section).toBeNull();
  });

  it('saves a flip through the service', () => {
    const service = makeSettingsService();
    const fixture = setup(service);

    fixture.componentInstance.onLegionViewChange(false);

    expect(service.setLegionView).toHaveBeenCalledWith(false);
    expect(service.updatePreferences).not.toHaveBeenCalled();
  });

  it("shows the server's refusal when the save fails", () => {
    const service = makeSettingsService();
    service.setLegionView.mockReturnValue(
      throwError(() => ({ error: { detail: 'Not now' } })) as never,
    );
    const fixture = setup(service);
    const danger = vi.spyOn(TestBed.inject(AppToastService), 'danger');

    fixture.componentInstance.onLegionViewChange(false);

    expect(danger).toHaveBeenCalledWith('Not now');
  });
});
