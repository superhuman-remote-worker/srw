import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import {ProjectNamePipe} from '../../core/pipes/project-name.pipe';
import {readFileSync} from 'node:fs';
import {TestBed} from '@angular/core/testing';
import {DatePipe} from '@angular/common';
import {CUSTOM_ELEMENTS_SCHEMA, ɵresolveComponentResources, Injector, Input, Output, ViewChild, runInInjectionContext, signal} from '@angular/core';
import {ActivatedRoute, Router, RouterLink, convertToParamMap, provideRouter} from '@angular/router';
import {Subject, of, throwError} from 'rxjs';
import {Automation} from '../../core/services/automations.service';
import en from '../../../assets/i18n/en.json';
import {TranslocoPipe, TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';

import {
  AutomationsPageComponent,
  derivePresetCron,
  inferPresetFromCron,
  connectorBindings,
  mayEditAutomation,
} from './automations-page.component';
import {ApiService} from '../../core/services/api.service';
import {CapabilitiesService} from '../../core/services/capabilities.service';
import {LiveTalkService} from '../../core/services/live-talk.service';
import {AutomationsService} from '../../core/services/automations.service';
import {UserService} from '../../core/services/user.service';
import {WorkspacePickerComponent} from '../agent-settings/workspace-picker.component';
import {ViewModeService} from '../../core/services/view-mode.service';
import {ViewportService} from '../../core/services/viewport.service';
import type {ProjectMemberRole} from '../../core/models/api.model';

const VOICES = [
  {id: 'v-warm', name: 'warm-1', display_name: 'Warm and slow', engine: {model: 'gpt-live-1.1'}},
  {id: 'v-brisk', name: 'brisk-1', display_name: 'Brisk', engine: {model: 'cascade-gpu'}},
];

const capabilitiesMock = {canCreateDatasources: signal(true)};
beforeEach(() => capabilitiesMock.canCreateDatasources.set(true));

/**
 * Construct the component in a minimal injection context with mocked
 * services. We deliberately skip TestBed.createComponent so the spec
 * doesn't pay the cost of compiling the page template — the rendering
 * path is exercised by Playwright in the dev-cluster verification.
 */
function createComponent(queryParams: Record<string, string> = {}) {
  const automationsList = signal<unknown[]>([]);
  const isLoading = signal(false);
  const automationsServiceMock = {
    automations: automationsList,
    isLoading,
    loadMine: vi.fn(),
    loadByProject: vi.fn(),
    create: vi.fn().mockReturnValue(of({})),
    update: vi.fn().mockReturnValue(of({})),
    delete: vi.fn().mockReturnValue(of(undefined)),
    pause: vi.fn().mockReturnValue(of({})),
    resume: vi.fn().mockReturnValue(of({})),
    runNow: vi.fn().mockReturnValue(of({})),
    listRuns: vi.fn().mockReturnValue(of([])),
    get: vi.fn().mockReturnValue(throwError(() => ({status: 404}))),
  };

  const apiServiceMock = {
    getExperts: vi.fn().mockReturnValue(
      of([{id: 'scholar', display_name: 'Scholar'}]),
    ),
    getEligibleDatasources: vi.fn().mockReturnValue(of([])),
    getDatasources: vi.fn().mockReturnValue(of([])),
    getProject: vi.fn().mockReturnValue(of(null)),
    getProjects: vi.fn().mockReturnValue(of([])),
    previewToolGroups: vi.fn().mockReturnValue(of(null)),
    listVoices: vi.fn().mockReturnValue(of(VOICES)),
    getExpertDetail: vi.fn().mockReturnValue(of(null)),
  };

  const userServiceMock = {
    currentUser: signal<{id: string; is_admin: boolean} | null>({id: 'user-1', is_admin: false}),
    currentUserId: signal<string | null>('user-1'),
  };
  // An admin's "All data" / "Only my data"; a non-admin is always 'me'.
  const viewModeMock = {effectiveMode: signal<'me' | 'all'>('all')};

  const liveTalkMock = {active: signal(false), call: vi.fn()};
  const viewportMock = {isMobile: signal(false)};
  const routerMock = {navigate: vi.fn()};
  const routeMock = {
    snapshot: {queryParamMap: convertToParamMap(queryParams)},
  };

  const translocoMock = {
    translate: (key: string, params?: {name?: string}) => key === 'automations.errors.liveConnectorTaken'
      ? en.automations.errors.liveConnectorTaken.replace('{{name}}', params?.name ?? '') : key,
    langChanges$: of('en'),
    getActiveLang: () => 'en',
  };

  const injector = Injector.create({
    providers: [
      {provide: AutomationsService, useValue: automationsServiceMock},
      {provide: ApiService, useValue: apiServiceMock},
      {provide: CapabilitiesService, useValue: capabilitiesMock},
      {provide: Router, useValue: routerMock},
      {provide: ActivatedRoute, useValue: routeMock},
      {provide: TranslocoService, useValue: translocoMock},
      {provide: UserService, useValue: userServiceMock},
      {provide: ViewModeService, useValue: viewModeMock},
      {provide: LiveTalkService, useValue: liveTalkMock},
      {provide: ViewportService, useValue: viewportMock},
    ],
  });

  const component = runInInjectionContext(
    injector,
    () => new AutomationsPageComponent(),
  );

  return {component, automationsServiceMock, apiServiceMock, routerMock, userServiceMock, viewModeMock, liveTalkMock, viewportMock};
}

describe('derivePresetCron', () => {
  it('builds every_day with hour/minute', () => {
    expect(derivePresetCron('every_day', '09:00', '')).toBe('0 9 * * *');
    expect(derivePresetCron('every_day', '07:30', '')).toBe('30 7 * * *');
  });

  it('builds every_weekday with 1-5 DOW', () => {
    expect(derivePresetCron('every_weekday', '09:00', '')).toBe('0 9 * * 1-5');
  });

  it('builds every_monday', () => {
    expect(derivePresetCron('every_monday', '09:00', '')).toBe('0 9 * * 1');
  });

  it('builds every_month_first', () => {
    expect(derivePresetCron('every_month_first', '12:00', '')).toBe(
      '0 12 1 * *',
    );
  });

  it('builds every_hour using the minute slot only', () => {
    expect(derivePresetCron('every_hour', '00:15', '')).toBe('15 * * * *');
  });

  it('passes a custom expression through trimmed', () => {
    expect(derivePresetCron('custom', '09:00', '  */5 * * * *  ')).toBe(
      '*/5 * * * *',
    );
  });

  it('returns empty string when the time is unparseable', () => {
    expect(derivePresetCron('every_day', 'bogus', '')).toBe('');
  });
});

describe('inferPresetFromCron', () => {
  it('round-trips every_day', () => {
    expect(inferPresetFromCron('0 9 * * *')).toEqual({
      preset: 'every_day',
      time: '09:00',
    });
  });

  it('round-trips every_weekday', () => {
    expect(inferPresetFromCron('0 9 * * 1-5')).toEqual({
      preset: 'every_weekday',
      time: '09:00',
    });
  });

  it('round-trips every_monday', () => {
    expect(inferPresetFromCron('0 9 * * 1')).toEqual({
      preset: 'every_monday',
      time: '09:00',
    });
  });

  it('round-trips every_month_first', () => {
    expect(inferPresetFromCron('0 12 1 * *')).toEqual({
      preset: 'every_month_first',
      time: '12:00',
    });
  });

  it('recognizes every_hour and keeps the minute', () => {
    expect(inferPresetFromCron('15 * * * *')).toEqual({
      preset: 'every_hour',
      time: '00:15',
    });
  });

  it('falls back to custom for unrecognized shapes', () => {
    // dow=0 (Sunday) doesn't match any of the preset DOW patterns.
    expect(inferPresetFromCron('0 9 * * 0').preset).toBe('custom');
  });

  it('falls back to custom when the field count is wrong', () => {
    expect(inferPresetFromCron('weird').preset).toBe('custom');
  });
});

describe('AutomationsPageComponent', () => {
  afterEach(() => {
    vi.clearAllMocks();
  });

  describe('ngOnInit project-filter wiring', () => {
    it('loads my automations when there is no ?project= param', () => {
      const {component, automationsServiceMock, apiServiceMock} = createComponent();
      component.ngOnInit();
      expect(automationsServiceMock.loadMine).toHaveBeenCalledTimes(1);
      expect(automationsServiceMock.loadByProject).not.toHaveBeenCalled();
      expect(apiServiceMock.getExperts).toHaveBeenCalledWith();
      expect(component.projectFilter()).toBeNull();
    });

    it('loads by project + sets the filter signal when ?project=<id> is present', () => {
      const {component, automationsServiceMock, apiServiceMock} =
        createComponent({project: 'p1'});
      component.ngOnInit();
      expect(automationsServiceMock.loadByProject).toHaveBeenCalledWith('p1');
      expect(automationsServiceMock.loadMine).not.toHaveBeenCalled();
      expect(component.projectFilter()).toBe('p1');
      expect(apiServiceMock.getProject).toHaveBeenCalledWith('p1');
    });

    it('populates projectFilterName when getProject resolves a value', () => {
      const {component, apiServiceMock} = createComponent({project: 'p1'});
      apiServiceMock.getProject.mockReturnValueOnce(
        of({id: 'p1', name: 'My Project'}),
      );
      component.ngOnInit();
      expect(component.projectFilterName()).toBe('My Project');
    });
  });

  describe('clearProjectFilter', () => {
    it('drops the filter, calls loadMine, and replaces the URL', () => {
      const {component, automationsServiceMock, routerMock} = createComponent({
        project: 'p1',
      });
      component.ngOnInit();
      automationsServiceMock.loadMine.mockClear();

      component.clearProjectFilter();

      expect(component.projectFilter()).toBeNull();
      expect(component.projectFilterName()).toBeNull();
      expect(automationsServiceMock.loadMine).toHaveBeenCalledTimes(1);
      expect(routerMock.navigate).toHaveBeenCalledWith(['/automations'], {
        queryParams: {},
        replaceUrl: true,
      });
    });
  });

  describe('openNewEditor', () => {
    it('prefills projectId from the active filter', () => {
      const {component} = createComponent({project: 'p1'});
      component.ngOnInit();
      // ngOnInit opens the editor once for the cross-link entry path;
      // close it so the New-automation-button path is exercised in isolation.
      component.closeEditor();
      component.openNewEditor();
      const editor = component.editor();
      expect(editor).not.toBeNull();
      expect(editor!.projectId).toBe('p1');
      expect(editor!.mode).toBe('create');
    });

    it('leaves projectId null when no filter is active', () => {
      const {component} = createComponent();
      component.ngOnInit();
      component.openNewEditor();
      const editor = component.editor();
      expect(editor).not.toBeNull();
      expect(editor!.projectId).toBeNull();
    });
  });

  describe('projectFilterDisplayName', () => {
    it('returns the loaded project name when available', () => {
      const {component, apiServiceMock} = createComponent({project: 'p1'});
      apiServiceMock.getProject.mockReturnValueOnce(
        of({id: 'p1', name: 'My Project'}),
      );
      component.ngOnInit();
      expect(component.projectFilterDisplayName()).toBe('My Project');
    });

    it('falls back to the localized key when getProject returns null', () => {
      const {component} = createComponent({project: 'p1'});
      component.ngOnInit();
      // Mock transloco.translate returns the key — that's what we assert.
      expect(component.projectFilterDisplayName()).toBe(
        'automations.list.projectFilter.fallbackName',
      );
    });
  });

  describe('expert persistence contract', () => {
    it('submits DB experts through expert_id with worker_base', () => {
      const {component, automationsServiceMock, apiServiceMock} = createComponent();
      apiServiceMock.getExperts.mockReturnValueOnce(
        of([
          {
            id: 'dddddddd-dddd-dddd-dddd-dddddddddddd',
            name: 'my-worker',
            display_name: 'My Worker',
            storage_kind: 'db',
          },
        ]),
      );
      component.ngOnInit();
      component.openNewEditor();
      component.updateEditor('name', 'Daily review');
      component.updateEditor('prompt', 'Review the project.');

      component.saveEditor();

      expect(automationsServiceMock.create).toHaveBeenCalledWith(
        expect.objectContaining({
          expert: 'worker_base',
          expert_id: 'dddddddd-dddd-dddd-dddd-dddddddddddd',
        }),
      );
    });

    it('submits bundled experts by config name and clears expert_id', () => {
      const {component, automationsServiceMock, apiServiceMock} = createComponent();
      apiServiceMock.getExperts.mockReturnValueOnce(
        of([
          {
            id: 'scholar',
            name: 'scholar',
            display_name: 'Scholar',
            storage_kind: 'bundled',
          },
        ]),
      );
      component.ngOnInit();
      component.openNewEditor();
      component.updateEditor('name', 'Daily review');
      component.updateEditor('prompt', 'Review the project.');

      component.saveEditor();

      expect(automationsServiceMock.create).toHaveBeenCalledWith(
        expect.objectContaining({
          expert: 'scholar',
          expert_id: null,
        }),
      );
    });
  });
});


describe('automation config_override', () => {
  const stored = (configOverride: unknown, triggerType: 'cron' | 'live' = 'cron') => ({
    id: 'a-7', trigger_type: triggerType, cron_expr: '0 9 * * *', timezone: 'UTC', name: 'Daily',
    expert: 'scholar', prompt: 'Review', enabled: true, autonomy: 'review', priority: 5, max_fires_per_day: 100,
    catchup_window_seconds: 3600, project_id: null, config_override: configOverride,
  }) as unknown as Automation;

  function create() {
    const result = createComponent();
    result.component.ngOnInit();
    return result;
  }

  it('a new automation sends no config_override and no phases', () => {
    const {component, automationsServiceMock} = create();
    component.openNewEditor();
    component.updateEditor('name', 'Daily review');
    component.updateEditor('prompt', 'Review the project.');

    component.saveEditor();

    const body = automationsServiceMock.create.mock.calls[0][0];
    expect(body).not.toHaveProperty('config_override');
    expect(body).not.toHaveProperty('phases');
  });

  it('a save keeps config_override.phases: the PATCH leaves the stored override alone', () => {
    const {component, automationsServiceMock} = create();
    component.openEditor(stored({phases: true, tools: {web: true}, llm: {model: 'm1'}}));
    component.updateEditor('prompt', 'Review it again');
    component.updateEditor('autonomy', 'full');

    component.saveEditor();

    expect(automationsServiceMock.update.mock.calls[0][0]).toBe('a-7');
    const body = automationsServiceMock.update.mock.calls[0][1];
    // A PATCH replaces a config_override it is given, so leaving it out is
    // what keeps phases and every other stored key.
    expect(body).not.toHaveProperty('config_override');
    expect(body).not.toHaveProperty('phases');
    expect(body).toMatchObject({prompt: 'Review it again', autonomy: 'full'});
  });

  it('keeps phases: false, and an override that arrived as JSON text', () => {
    const {component, automationsServiceMock} = create();
    component.openEditor(stored({phases: false}));
    component.saveEditor();
    component.openEditor(stored('{"phases": true, "autonomy": "full"}'));
    component.saveEditor();

    expect(automationsServiceMock.update).toHaveBeenCalledTimes(2);
    for (const [, body] of automationsServiceMock.update.mock.calls) {
      expect(body).not.toHaveProperty('config_override');
    }
  });

  it('a live automation\'s save keeps its stored override too', () => {
    const {component, automationsServiceMock, apiServiceMock} = createComponent();
    apiServiceMock.getEligibleDatasources.mockReturnValue(of([{id: 'phone-1', name: 'Empfang', type: 'gpt_live_sip'}]));
    component.ngOnInit();
    component.openEditor({
      ...stored({phases: true}, 'live'),
      trigger_connector_id: 'phone-1',
      job_shape: {execution: {connectors: {empfang: {ref: {uid: 'phone-1'}}}}, primary_connector: 'empfang'},
    } as unknown as Automation);

    component.saveEditor();

    expect(automationsServiceMock.update).toHaveBeenCalledOnce();
    expect(automationsServiceMock.update.mock.calls[0][1]).not.toHaveProperty('config_override');
  });
});


describe('live automations', () => {
  const line = {id: 'phone-1', name: 'Empfang', type: 'gpt_live_sip'};
  const extra = {id: 'kb-1', name: 'Empfang', type: 'kb'};
  function setup() {
    const result = createComponent();
    result.apiServiceMock.getEligibleDatasources.mockReturnValue(of([line, extra]));
    result.component.ngOnInit();
    result.component.openNewEditor();
    result.component.updateEditor('triggerType', 'live');
    result.component.updateEditor('name', 'Incoming clinic enquiry');
    result.component.updateEditor('prompt', 'Help the caller');
    result.component.updateEditor('preset', 'custom');
    result.component.updateEditor('customCron', '');
    result.component.setConnectorIds(['phone-1', 'kb-1']);
    return result;
  }

  it.each(['default', 'none', 'inline'] as const)('creates a live trigger without cron and with %s workspace', (kind) => {
    const {component, automationsServiceMock} = setup();
    component.updateEditor('workspaceChoice', kind === 'inline' ? {kind, spec: {backend: 'virtual'}} : {kind});
    component.saveEditor();
    const body = automationsServiceMock.create.mock.calls[0][0];
    expect(body).toMatchObject({trigger_type: 'live', primary_connector: 'empfang', job_shape: {
      execution: {connectors: {empfang: {ref: {uid: 'phone-1'}}, 'empfang-2': {ref: {uid: 'kb-1'}}}},
    }});
    expect(body).not.toHaveProperty('cron_expr');
    expect(body).not.toHaveProperty('timezone');
    expect(body).not.toHaveProperty('catchup_window_seconds');
    if (kind === 'default') expect(body.job_shape).not.toHaveProperty('workspace');
    if (kind === 'none') expect(body.job_shape.workspace).toBeNull();
    if (kind === 'inline') expect(body.job_shape.workspace).toEqual({template: {inline: {backend: 'virtual'}}});
  });

  it('requires a selected live primary connector and defaults to the first', () => {
    const {component, automationsServiceMock} = setup();
    expect(component.editor()?.primaryConnectorId).toBe('phone-1');
    component.setConnectorIds(['kb-1']);
    component.saveEditor();
    expect(automationsServiceMock.create).not.toHaveBeenCalled();
    expect(component.errorMessage()).toBe('automations.editor.liveConnectorRequired');
  });

  it('shows the conflict holder on create, patch and resume', () => {
    const {component, automationsServiceMock} = setup();
    const refusal = throwError(() => ({status: 409, error: {detail: {
      code: 'live_connector_taken', automation_name: 'Clinic reception', automation_id: 'holder',
    }}}));
    automationsServiceMock.create.mockReturnValue(refusal);
    component.saveEditor();
    expect(component.errorMessage()).toBe('Already used by automation Clinic reception');
    const row = {...component.editor(), id: 'automation-1', enabled: false, trigger_type: 'live'} as unknown as Automation;
    automationsServiceMock.resume.mockReturnValue(refusal);
    component.toggleEnabled(row);
    expect(component.errorMessage()).toBe('Already used by automation Clinic reception');
    component.updateEditor('mode', 'edit');
    component.updateEditor('id', row.id);
    automationsServiceMock.update.mockReturnValue(refusal);
    component.saveEditor();
    expect(component.errorMessage()).toBe('Already used by automation Clinic reception');
  });

  it('preserves aliases and workspace refs on patch without changing the trigger', () => {
    const {component, automationsServiceMock} = setup();
    component.openEditor({id: 'a-1', trigger_type: 'live', trigger_connector_id: 'phone-1', name: 'Live',
      expert: 'scholar', prompt: 'Help', enabled: true, autonomy: 'review', priority: 5, max_fires_per_day: 100,
      catchup_window_seconds: 0, project_id: null, job_shape: {
        primary_connector: 'original', execution: {connectors: {original: {ref: {uid: 'phone-1'}}}},
        workspace: {template: {ref: {name: 'clinic', scope: {kind: 'Account', name: 'me'}}}},
      }} as Automation);
    component.updateEditor('triggerType', 'cron');
    expect(component.editor()?.triggerType).toBe('live');
    component.saveEditor();
    const body = automationsServiceMock.update.mock.calls[0][1];
    expect(body).not.toHaveProperty('trigger_type');
    expect(body.primary_connector).toBe('original');
    expect(body.job_shape.workspace).toEqual({template: {ref: {name: 'clinic', scope: {kind: 'Account', name: 'me'}}}});
  });

  it('sends back the parts of the job shape it does not know, when only the name changes', () => {
    const {component, automationsServiceMock} = setup();
    const jobShape = {
      primary_connector: 'original', execution: {connectors: {original: {ref: {uid: 'phone-1'}}}},
      voice: 'front-desk-voice', voice_prompt: 'Breakfast ends at half past ten.', of_a_later_version: {kept: [1, 2]},
    };
    component.openEditor({id: 'a-1', trigger_type: 'live', trigger_connector_id: 'phone-1', name: 'Front desk',
      expert: 'scholar', prompt: 'Help', enabled: true, autonomy: 'review', priority: 5, max_fires_per_day: 100,
      catchup_window_seconds: 0, project_id: null, job_shape: jobShape} as unknown as Automation);
    component.updateEditor('name', 'Front desk, evenings');
    component.saveEditor();
    const [id, body] = automationsServiceMock.update.mock.calls[0];
    expect([id, body.name]).toEqual(['a-1', 'Front desk, evenings']);
    // The alias of the line goes along as a field of its own, as before.
    const {primary_connector, ...kept} = jobShape;
    expect(body.job_shape).toEqual(kept);
    expect(body.primary_connector).toBe(primary_connector);
  });

  describe('the voice of a live automation', () => {
    const stored = (shape: object = {}) => ({id: 'a-1', trigger_type: 'live', trigger_connector_id: 'phone-1', name: 'Front desk',
      expert: 'scholar', prompt: 'Help', enabled: true, autonomy: 'review', priority: 5, max_fires_per_day: 100,
      catchup_window_seconds: 0, project_id: null, job_shape: {
        primary_connector: 'original', execution: {connectors: {original: {ref: {uid: 'phone-1'}}}}, ...shape,
      }}) as unknown as Automation;
    const sent = (service: ReturnType<typeof setup>['automationsServiceMock']) => service.update.mock.calls[0][1].job_shape;

    it('is stored with what it should know', () => {
      const {component, automationsServiceMock} = setup();
      component.updateEditor('voice', 'v-warm');
      component.updateEditor('voicePrompt', '  Breakfast ends at half past ten. ');
      component.saveEditor();
      expect(automationsServiceMock.create.mock.calls[0][0].job_shape)
        .toMatchObject({voice: 'v-warm', voice_prompt: 'Breakfast ends at half past ten.'});
    });

    it('is not sent when none was chosen, and never with a schedule', () => {
      const {component, automationsServiceMock} = setup();
      component.saveEditor();
      const shape = automationsServiceMock.create.mock.calls[0][0].job_shape;
      expect(shape).not.toHaveProperty('voice');
      expect(shape).not.toHaveProperty('voice_prompt');
      component.openNewEditor();
      for (const [field, value] of [['name', 'Nightly'], ['prompt', 'Tidy up'], ['voice', 'v-warm'], ['voicePrompt', 'x']] as const) {
        component.updateEditor(field, value);
      }
      // A schedule that chooses its connectors has a shape too.
      component.setConnectorIds(['kb-1']);
      component.saveEditor();
      expect(automationsServiceMock.create.mock.calls[1][0].job_shape)
        .toEqual({execution: {connectors: {empfang: {ref: {uid: 'kb-1'}}}}});
    });

    it('is shown, changed and taken away again', () => {
      const {component, automationsServiceMock} = setup();
      component.openEditor(stored({voice: 'v-warm', voice_prompt: 'Pool: 9 to 5.'}));
      expect(component.editor()).toMatchObject({voice: 'v-warm', voicePrompt: 'Pool: 9 to 5.'});
      component.updateEditor('voice', '');
      component.updateEditor('voicePrompt', ' ');
      component.saveEditor();
      expect(sent(automationsServiceMock)).toEqual({execution: {connectors: {original: {ref: {uid: 'phone-1'}}}}});
    });

    it('stays as it was written when it stands in the automation itself, until another is chosen', () => {
      const inline = {inline: {runtime: {adapter: 'srw/v1', config: {config: {driver: 'live', live: {engine: {model: 'cascade-gpu'}}}}}}};
      const kept = setup();
      kept.component.openEditor(stored({voice: inline}));
      expect(kept.component.voiceOptions()[0]).toEqual({value: 'inline', label: 'automations.editor.voiceInline'});
      kept.component.saveEditor();
      expect(sent(kept.automationsServiceMock).voice).toEqual(inline);
      const changed = setup();
      changed.component.openEditor(stored({voice: inline}));
      changed.component.updateEditor('voice', 'v-brisk');
      changed.component.saveEditor();
      expect(sent(changed.automationsServiceMock).voice).toBe('v-brisk');
    });

    it('is chosen among the voices of the person, and one that is not among them is named so', () => {
      const {component, apiServiceMock} = setup();
      expect(component.voiceOptions()).toEqual([{value: 'v-warm', label: 'Warm and slow'}, {value: 'v-brisk', label: 'Brisk'}]);
      component.openEditor(stored({voice: 'v-gone'}));
      expect(component.voiceOptions()[0]).toEqual({value: 'v-gone', label: 'automations.editor.voiceUnavailable'});
      expect(apiServiceMock.listVoices).toHaveBeenCalledTimes(1);
    });

    it('asks for the voices only for a live automation', () => {
      const {component, apiServiceMock} = createComponent();
      component.ngOnInit();
      component.openNewEditor();
      expect(apiServiceMock.listVoices).not.toHaveBeenCalled();
      component.updateEditor('triggerType', 'live');
      expect(apiServiceMock.listVoices).toHaveBeenCalledTimes(1);
    });

    it('does not call unreadable voices none, and reads them again with the next editor', () => {
      const {component, apiServiceMock} = createComponent();
      component.ngOnInit();
      apiServiceMock.listVoices.mockReturnValue(throwError(() => new Error('down')));
      component.openEditor(stored({voice: 'v-warm'}));
      expect(component.voices()).toBe('failed');
      expect(component.voiceOptions()).toEqual([{value: 'v-warm', label: 'v-warm'}]);
      apiServiceMock.listVoices.mockReturnValue(of(VOICES));
      component.openEditor(stored({voice: 'v-warm'}));
      expect(component.voiceOptions()).toHaveLength(2);
    });

    describe('when none is chosen', () => {
      function open(voiceIfNone: unknown) {
        const result = setup();
        result.automationsServiceMock.get.mockReturnValue(of({...stored(), voice_if_none: voiceIfNone}));
        result.component.openEditor(stored());
        return result.component;
      }

      it.each([
        [{from: 'line', name: 'marin', model: 'gpt-live-1.1', problem: null}, 'marin · gpt-live-1.1'],
        [{from: 'line', name: 'cascade-gpu', model: 'cascade-gpu', problem: null}, 'cascade-gpu'],
        [{from: 'expert', name: null, model: null, problem: 'Its model is off'}, null],
        [null, null],
        [undefined, null],
      ])('names the voice that would speak, as the server says it: %j', (answer, name) => {
        expect(open(answer).voiceIfNone()?.name ?? null).toBe(name);
      });

      it('no longer names it once the expert or the line is another one', () => {
        const answer = {from: 'line', name: 'marin', model: 'gpt-live-1.1', problem: null};
        const expert = open(answer);
        expert.updateEditor('voicePrompt', 'x');
        expect(expert.voiceIfNone()).not.toBeNull();
        expert.updateEditor('expert', 'critic');
        expect(expert.voiceIfNone()).toBeNull();
        const line = open(answer);
        line.updateEditor('primaryConnectorId', 'phone-2');
        expect(line.voiceIfNone()).toBeNull();
      });

      it('does not carry an answer into the editor of another automation', () => {
        const {component, automationsServiceMock} = setup();
        const slow = new Subject<unknown>();
        automationsServiceMock.get.mockReturnValue(slow);
        component.openEditor(stored());
        // The same expert and the same line, and the server says nothing about this one.
        automationsServiceMock.get.mockReturnValue(of({...stored(), id: 'a-2', voice_if_none: null}));
        component.openEditor({...stored(), id: 'a-2'});
        slow.next({...stored(), voice_if_none: {from: 'line', name: 'marin', model: 'gpt-live-1.1', problem: null}});
        expect(component.voiceIfNone()).toBeNull();
      });
    });

    it.each([
      ['voice', "This line runs at OpenAI. The voice 'brisk' runs in the voice gateway."],
      ['voice_prompt', 'The texts for the voice are 12 characters too long.'],
    ] as const)('shows a refusal of the %s at its field until it is changed', (field, message) => {
      const {component, automationsServiceMock} = setup();
      automationsServiceMock.create.mockReturnValue(throwError(() => ({status: 422, error: {detail: {code: 'voice_refused', field, message}}})));
      component.saveEditor();
      expect(component.voiceErrors()).toEqual({[field]: message});
      expect(component.errorMessage()).toBeNull();
      expect(component.editor()).not.toBeNull();
      component.updateEditor('name', 'Another name');
      expect(component.voiceErrors()).toEqual({[field]: message});
      component.updateEditor(field === 'voice' ? 'voice' : 'voicePrompt', 'x');
      expect(component.voiceErrors()).toEqual({});
    });
  });

  describe('texts too long for the model that speaks', () => {
    const WARNING = "The model 'gemma-4-12b-it' reads 12,288 tokens at once; these texts leave no room for a talk.";
    const row = (voice_warnings?: string[]) => ({
      id: 'a-1', trigger_type: 'live', trigger_connector_id: 'phone-1', name: 'Live', expert: 'scholar', prompt: 'Help',
      job_shape: {voice: 'v-warm', voice_prompt: 'A long price list.', execution: {connectors: {empfang: {ref: {kind: 'Connector', uid: 'phone-1'}}}}},
      config_override: {}, catchup_window_seconds: 0,
      voice_if_none: null, ...(voice_warnings && {voice_warnings}),
    }) as unknown as Automation;

    it('says so when the automation is opened, until something it was said of changes', () => {
      for (const [field, value] of [['voicePrompt', 'Shorter.'], ['voice', ''], ['expert', 'critic'], ['primaryConnectorId', 'phone-2']] as const) {
        const {component, automationsServiceMock} = setup();
        automationsServiceMock.get.mockReturnValue(of(row([WARNING])));
        component.openEditor({...row(), voice_if_none: undefined});
        component.updateEditor('name', 'Another name');
        expect(component.voiceWarnings()).toEqual([WARNING]);
        component.updateEditor(field, value);
        expect(component.voiceWarnings()).toEqual([]);
      }
    });

    it('keeps the form open after a save that got one, on what was stored', () => {
      const {component, automationsServiceMock} = setup();
      component.openEditor(row());
      automationsServiceMock.update.mockReturnValue(of(row([WARNING])));
      component.saveEditor();
      expect(component.editor()).toMatchObject({mode: 'edit', id: 'a-1'});
      expect(component.voiceWarnings()).toEqual([WARNING]);
      expect(component.savedWithWarnings()).toBe(true);
      component.updateEditor('voicePrompt', 'Shorter.');
      expect(component.savedWithWarnings()).toBe(false);
      automationsServiceMock.update.mockReturnValue(of(row()));
      component.saveEditor();
      expect(component.editor()).toBeNull();
    });

    it('does not say "saved" of one that was only opened', () => {
      const {component} = setup();
      component.openEditor(row([WARNING]));
      expect(component.voiceWarnings()).toEqual([WARNING]);
      expect(component.savedWithWarnings()).toBe(false);
    });
  });

  it('labels a live row with its connector and never runs it manually', () => {
    const {component, automationsServiceMock} = setup();
    const row = {id: 'a-1', trigger_type: 'live', trigger_connector_id: 'phone-1'} as Automation;
    expect(component.connectorLabel(row)).toBe('Empfang');
    component.runNow(row);
    expect(automationsServiceMock.runNow).not.toHaveBeenCalled();
  });

  it('creates unique bounded aliases for unicode, punctuation and colliding long names', () => {
    const names = ['Ärzte & Empfang', 'Ärzte / Empfang', '!!!', 'a'.repeat(90), 'a'.repeat(90)];
    const rows = names.map((name, i) => ({id: String(i), name}));
    const result = connectorBindings(rows.map((r) => r.id), rows);
    expect(Object.keys(result.connectors)).toHaveLength(5);
    for (const alias of Object.keys(result.connectors)) expect(alias).toMatch(/^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/);
    expect(result.aliases['0']).toBe('arzte-empfang');
    expect(result.aliases['1']).toBe('arzte-empfang-2');
  });
});


describe('automation network', () => {
  const line = {id: 'phone-1', name: 'Empfang', type: 'gpt_live_sip'};
  /** The installation's network block, as the job form's preview returns it. */
  const NETWORK = {
    effective: {tier: 'internet-only', source: 'installation'},
    installation: 'internet-only',
    choices: [{tier: 'no-internet', allowed: true}, {tier: 'internet-only', allowed: true}, {tier: 'home-allowed', allowed: false}],
  };
  const live = (networkTier?: string, projectId: string | null = 'p1') => ({
    id: 'a-1', trigger_type: 'live', trigger_connector_id: 'phone-1', name: 'Live', expert: 'scholar', prompt: 'Help',
    enabled: true, autonomy: 'review', priority: 5, max_fires_per_day: 100, catchup_window_seconds: 0,
    project_id: projectId, job_shape: {
      primary_connector: 'empfang', execution: {connectors: {empfang: {ref: {uid: 'phone-1'}}}},
      ...(networkTier ? {network_tier: networkTier} : {}),
    },
  }) as unknown as Automation;

  function setup() {
    const result = createComponent();
    result.apiServiceMock.getEligibleDatasources.mockReturnValue(of([line]));
    result.component.ngOnInit();
    return result;
  }

  function newLive(component: AutomationsPageComponent) {
    component.openNewEditor();
    component.updateEditor('triggerType', 'live');
    component.updateEditor('name', 'Incoming');
    component.updateEditor('prompt', 'Help the caller');
    component.setConnectorIds(['phone-1']);
  }

  it('a new live automation sends no network_tier without a choice', () => {
    const {component, automationsServiceMock} = setup();
    newLive(component);
    component.saveEditor();
    expect(automationsServiceMock.create.mock.calls[0][0]).not.toHaveProperty('network_tier');
  });

  it('a new live automation sends the chosen network at the top level, not in its job shape', () => {
    const {component, automationsServiceMock} = setup();
    newLive(component);
    component.updateEditor('networkTier', 'no-internet');
    component.saveEditor();
    const body = automationsServiceMock.create.mock.calls[0][0];
    expect(body.network_tier).toBe('no-internet');
    expect(body.job_shape).not.toHaveProperty('network_tier');
  });

  it('a schedule keeps a network selected before changing the trigger', () => {
    const {component, automationsServiceMock} = setup();
    newLive(component);
    component.updateEditor('networkTier', 'no-internet');
    component.updateEditor('triggerType', 'cron');
    component.saveEditor();
    expect(automationsServiceMock.create.mock.calls[0][0].network_tier).toBe('no-internet');
  });

  it("an edit shows the automation's own network and a save that leaves it sends nothing", () => {
    const {component, automationsServiceMock} = setup();
    component.openEditor(live('no-internet'));
    expect(component.editor()).toMatchObject({networkTier: 'no-internet', storedNetworkTier: 'no-internet'});
    component.updateEditor('prompt', 'Help the caller kindly');
    component.saveEditor();
    // Not sent: an unchanged network is neither re-checked nor dropped.
    expect(automationsServiceMock.update.mock.calls[0][1]).not.toHaveProperty('network_tier');
  });

  it('an edit without a network of its own shows the default', () => {
    const {component} = setup();
    component.openEditor(live());
    expect(component.editor()).toMatchObject({networkTier: null, storedNetworkTier: null});
  });

  it('an edit sends a changed network', () => {
    const {component, automationsServiceMock} = setup();
    component.openEditor(live('no-internet'));
    component.updateEditor('networkTier', 'internet-only');
    component.saveEditor();
    expect(automationsServiceMock.update.mock.calls[0][1].network_tier).toBe('internet-only');
  });

  it('going back to the default sends an explicit null, which removes the stored network', () => {
    const {component, automationsServiceMock} = setup();
    component.openEditor(live('no-internet'));
    component.updateEditor('networkTier', null);
    component.saveEditor();
    expect(automationsServiceMock.update.mock.calls[0][1]).toHaveProperty('network_tier', null);
  });

  it("a scheduled automation's save keeps a network it was given elsewhere", () => {
    const {component, automationsServiceMock} = setup();
    component.openEditor({...scheduled, job_shape: {network_tier: 'no-internet'}} as Automation);
    component.saveEditor();
    const body = automationsServiceMock.update.mock.calls[0][1];
    expect(body).not.toHaveProperty('network_tier');
    expect(body).not.toHaveProperty('job_shape');
  });

  describe('the memory of its jobs', () => {
    const anna = {id: 'a', name: 'Anna', deleted: false};
    /** The list of connectors with a pick, as it answers at save. */
    function pick(component: AutomationsPageComponent, memory: {id: string; name: string} | null, unfinished = false) {
      Object.defineProperty(component, 'additionalPicker', {configurable: true, value: () => ({
        getMemory: () => memory, memoryUnfinished: () => unfinished, getSelectedIds: () => [], getMailboxes: () => ({}),
      })});
    }

    it('is sent with a new automation, and leaves its connectors at the defaults', () => {
      const {component, automationsServiceMock} = setup();
      component.openNewEditor();
      component.updateEditor('name', 'Morning mail');
      component.updateEditor('prompt', 'Sort the mail');
      pick(component, anna);
      component.saveEditor();
      const body = automationsServiceMock.create.mock.calls[0][0];
      expect(body.memory).toBe('a');
      expect(body).not.toHaveProperty('job_shape');
    });

    it('is not sent for nobody in particular', () => {
      const {component, automationsServiceMock} = setup();
      component.openNewEditor();
      component.updateEditor('name', 'Morning mail');
      component.updateEditor('prompt', 'Sort the mail');
      pick(component, null);
      component.saveEditor();
      expect(automationsServiceMock.create.mock.calls[0][0]).not.toHaveProperty('memory');
    });

    it('is kept by an edit that leaves it, changed by its ID, and taken away with null', () => {
      const {component, automationsServiceMock} = setup();
      const saved = (memory: {id: string; name: string} | null) => {
        component.openEditor({...scheduled, memory: anna} as Automation);
        pick(component, memory);
        component.saveEditor();
        return automationsServiceMock.update.mock.calls.at(-1)![1];
      };
      expect(saved(anna)).not.toHaveProperty('memory');
      expect(saved({id: 'b', name: 'Ben'})).toMatchObject({memory: 'b'});
      expect(saved(null)).toHaveProperty('memory', null);
    });

    it("is the officer's on one of its halves, and only sent when it changes", () => {
      const {component, automationsServiceMock} = setup();
      const half = {...scheduled, officer: 'night-shift', officer_role: 'worker', memory: anna} as Automation;
      component.openEditor(half);
      pick(component, anna);
      component.saveEditor();
      expect(automationsServiceMock.update.mock.calls[0][1]).not.toHaveProperty('memory');
      component.openEditor(half);
      pick(component, {id: 'b', name: 'Ben'});
      component.saveEditor();
      expect(automationsServiceMock.update.mock.calls[1][1]).toMatchObject({memory: 'b'});
    });

    it('saves nothing while a new one is named and not made', () => {
      const {component, automationsServiceMock} = setup();
      component.openEditor({...scheduled} as Automation);
      pick(component, null, true);
      component.saveEditor();
      expect(automationsServiceMock.update).not.toHaveBeenCalled();
      expect(component.errorMessage()).toBeTruthy();
    });
  });

  it("shows a refused network's reason and keeps the editor open", () => {
    const {component, automationsServiceMock} = setup();
    const reason = 'Only an administrator can choose a wider network than the project default (Internet only).';
    automationsServiceMock.update.mockReturnValue(throwError(() => ({status: 422, error: {detail: reason}})));
    component.openEditor(live('internet-only'));
    component.updateEditor('networkTier', 'home-allowed');
    component.saveEditor();
    expect(automationsServiceMock.update.mock.calls[0][1].network_tier).toBe('home-allowed');
    expect(component.errorMessage()).toBe(reason);
    expect(component.editor()).toMatchObject({mode: 'edit', networkTier: 'home-allowed'});
  });

  it("reads the installation's network for a live automation without a project, once per editor", () => {
    const {component, apiServiceMock} = setup();
    apiServiceMock.previewToolGroups.mockReturnValue(of({network: NETWORK}));
    component.openNewEditor();
    expect(apiServiceMock.previewToolGroups).toHaveBeenCalledOnce();
    component.updateEditor('triggerType', 'live');
    component.updateEditor('name', 'Incoming');
    expect(apiServiceMock.previewToolGroups).toHaveBeenCalledOnce();
    expect(apiServiceMock.previewToolGroups).toHaveBeenCalledWith({expert_type: 'worker', project_id: null});
    expect(component.networkPreview()).toEqual(NETWORK);
  });

  it("does not read it with a project: the picker reads that project's own", () => {
    const {component, apiServiceMock} = setup();
    component.openEditor(live('no-internet', 'p1'));
    component.openEditor(null, 'p1');
    component.updateEditor('triggerType', 'live');
    expect(apiServiceMock.previewToolGroups).not.toHaveBeenCalled();
  });
});


const projects = [
  {id: 'p1', name: 'Clinic', user_role: 'editor', is_default: false},
  {id: 'p2', name: 'Hotel', user_role: 'owner', is_default: false},
  {id: 'p3', name: 'Read only', user_role: 'viewer', is_default: false},
];

const scheduled = {id: 'a-1', trigger_type: 'cron', cron_expr: '0 9 * * *', timezone: 'UTC', name: 'Daily',
  expert: 'scholar', prompt: 'Review', enabled: true, autonomy: 'review', priority: 5, max_fires_per_day: 100,
  catchup_window_seconds: 3600, project_id: 'p1'} as Automation;

describe('automation project', () => {
  const clinicLine = {id: 'phone-1', name: 'Empfang', type: 'gpt_live_sip'};
  const hotelLine = {id: 'phone-2', name: 'Rezeption', type: 'gpt_live_sip'};
  const handbook = {id: 'kb-1', name: 'Handbook', type: 'kb'};
  // Each project offers its own line; the handbook is eligible everywhere.
  const eligible: Record<string, unknown[]> = {p1: [clinicLine, handbook], p2: [hotelLine, handbook]};
  function setup(queryParams: Record<string, string> = {}) {
    const result = createComponent(queryParams);
    result.apiServiceMock.getProjects.mockReturnValue(of(projects));
    result.apiServiceMock.getEligibleDatasources.mockImplementation((ids: string[]) =>
      of(eligible[ids[0]] ?? [handbook]));
    result.component.ngOnInit();
    return result;
  }

  it('offers the active projects the caller may create in', () => {
    const {component, apiServiceMock} = setup();
    expect(apiServiceMock.getProjects).toHaveBeenCalledWith('user-1', ['active']);
    expect(component.projectChoices().map((p) => p.id)).toEqual(['p1', 'p2']);
  });

  it('sends the chosen project on create', () => {
    const {component, automationsServiceMock} = setup();
    component.openNewEditor();
    component.onProjectChange('p1');
    component.updateEditor('name', 'Daily review');
    component.updateEditor('prompt', 'Review the project.');
    component.saveEditor();
    expect(automationsServiceMock.create).toHaveBeenCalledWith(expect.objectContaining({project_id: 'p1'}));
  });

  it('reloads the connectors for a new project and drops a line it does not offer', () => {
    const {component, apiServiceMock, automationsServiceMock} = setup();
    component.openNewEditor();
    component.onProjectChange('p1');
    component.updateEditor('triggerType', 'live');
    component.updateEditor('name', 'Incoming');
    component.updateEditor('prompt', 'Help the caller');
    component.setConnectorIds(['phone-1', 'kb-1']);
    expect(component.editor()?.primaryConnectorId).toBe('phone-1');
    const context = component.connectorContext();

    component.onProjectChange('p2');

    expect(apiServiceMock.getEligibleDatasources).toHaveBeenLastCalledWith(['p2'], 'job');
    expect(component.liveConnectors()).toEqual([hotelLine]);
    expect(component.editor()).toMatchObject({projectId: 'p2', connectorIds: ['kb-1'], primaryConnectorId: ''});
    expect(component.connectorContext()).not.toBe(context);
    component.saveEditor();
    expect(automationsServiceMock.create).not.toHaveBeenCalled();
    expect(component.errorMessage()).toBe('automations.editor.liveConnectorRequired');
  });

  it('keeps an edited automation in its project and sends no project on patch', () => {
    const {component, apiServiceMock, automationsServiceMock} = setup();
    component.openEditor(scheduled);
    apiServiceMock.getEligibleDatasources.mockClear();
    component.onProjectChange('p2');
    expect(component.editor()).toMatchObject({mode: 'edit', projectId: 'p1'});
    expect(apiServiceMock.getEligibleDatasources).not.toHaveBeenCalled();
    component.saveEditor();
    expect(automationsServiceMock.update).toHaveBeenCalledTimes(1);
    expect(automationsServiceMock.update.mock.calls[0][1]).not.toHaveProperty('project_id');
  });

  it('prefills the ?project= filter and loads that project\'s connectors', () => {
    const {component, apiServiceMock, automationsServiceMock} = setup({project: 'p1'});
    expect(component.editor()).toMatchObject({mode: 'create', projectId: 'p1'});
    expect(apiServiceMock.getEligibleDatasources).toHaveBeenLastCalledWith(['p1'], 'job');
    expect(component.liveConnectors()).toEqual([clinicLine]);
    component.updateEditor('name', 'Daily review');
    component.updateEditor('prompt', 'Review the project.');
    component.saveEditor();
    expect(automationsServiceMock.create).toHaveBeenCalledWith(expect.objectContaining({project_id: 'p1'}));
  });

  it('retries the connectors for the editor\'s project, not the page filter', () => {
    const {component, apiServiceMock} = setup({project: 'p1'});
    component.onProjectChange(null);
    component.retryConnectors();
    expect(apiServiceMock.getEligibleDatasources).toHaveBeenLastCalledWith([], 'job');
  });
});


describe('live automation rendering', () => {
  beforeAll(async () => { await ɵresolveComponentResources(() => Promise.resolve('')); });
  afterEach(() => TestBed.resetTestingModule());
  function mount(queryParams: Record<string, string> = {}, projects: unknown[] = []) {
    const {automationsServiceMock: service, apiServiceMock: api, userServiceMock: users, viewModeMock, liveTalkMock: liveTalks, viewportMock} = createComponent();
    api.getEligibleDatasources.mockReturnValue(of([{id: 'phone-1', name: 'Empfang', type: 'gpt_live_sip'}]));
    api.getProjects.mockReturnValue(of(projects));
    TestBed.configureTestingModule({imports: [AutomationsPageComponent,
      TranslocoTestingModule.forRoot({langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true})],
      providers: [
        {provide: AutomationsService, useValue: service}, {provide: ApiService, useValue: api},
        {provide: CapabilitiesService, useValue: capabilitiesMock},
        {provide: UserService, useValue: users}, {provide: ViewModeService, useValue: viewModeMock},
        {provide: LiveTalkService, useValue: liveTalks},
        {provide: ViewportService, useValue: viewportMock},
        provideRouter([]),
        {provide: ActivatedRoute, useValue: {snapshot: {queryParamMap: convertToParamMap(queryParams)}}},
      ]});
    TestBed.overrideComponent(AutomationsPageComponent, {set: {
      template: readFileSync('src/app/views/automations/automations-page.component.html', 'utf8'),
      templateUrl: undefined, styles: [], styleUrl: undefined, styleUrls: [],
      imports: [DatePipe, TranslocoPipe, RouterLink, ProjectNamePipe], schemas: [CUSTOM_ELEMENTS_SCHEMA],
    }});
    const fixture = TestBed.createComponent(AutomationsPageComponent);
    fixture.detectChanges();
    return {fixture, component: fixture.componentInstance, host: fixture.nativeElement as HTMLElement, service, api, liveTalks, viewportMock};
  }

  it('switches from schedule fields to live connectors and the workspace picker', () => {
    const {fixture, component, host} = mount();
    component.openNewEditor();
    fixture.detectChanges();
    expect(host.querySelector('app-cron-preview')).not.toBeNull();
    component.updateEditor('triggerType', 'live');
    component.updateEditor('showAdvanced', true);
    fixture.detectChanges();
    expect(host.querySelector('app-cron-preview')).toBeNull();
    expect(host.querySelector('input[type="time"]')).toBeNull();
    expect(host.textContent).not.toContain(en.automations.editor.timezone);
    expect(host.textContent).not.toContain(en.automations.editor.catchupHours);
    expect(host.querySelector('app-workspace-picker')).not.toBeNull();
    expect(host.querySelectorAll('app-datasources-group')).toHaveLength(2);
    const pickers = host.querySelectorAll('app-datasources-group');
    expect((pickers[0] as unknown as {datasources: unknown[]}).datasources).toEqual([{id: 'phone-1', name: 'Empfang', type: 'gpt_live_sip'}]);
  });

  it('asks for the voice and what it should know, right after the expert and the model, only on a live trigger', () => {
    const {fixture, component, host} = mount();
    component.openNewEditor();
    fixture.detectChanges();
    const labels = () => [...host.querySelectorAll('.editor-grid > .field > .field-label, .editor-grid app-voice-text-field')]
      .map((field) => (field.textContent || (field as unknown as {label: string}).label).trim());
    expect(labels()).not.toContain(en.automations.editor.voice);
    expect(host.querySelector('app-voice-text-field')).toBeNull();
    component.updateEditor('triggerType', 'live');
    fixture.detectChanges();
    const at = labels().indexOf(en.automations.editor.expert);
    expect(labels().slice(at, at + 4)).toEqual(
      [en.automations.editor.expert, en.automations.editor.model, en.automations.editor.voice, en.automations.editor.voiceKnows]);
    const options = [...host.querySelectorAll('[data-testid="automation-voice"] option')].map((option) => option.textContent?.trim());
    expect(options).toEqual([en.automations.editor.voiceNotChosen, 'Warm and slow', 'Brisk']);
    const text = host.querySelector('app-voice-text-field') as unknown as {info: string};
    expect(text.info).toBe(en.automations.editor.voiceKnowsInfo);
  });

  it('says who speaks without a choice, and why nobody can', () => {
    const {fixture, component, host, service} = mount();
    const row = {id: 'a-1', name: 'Front desk', trigger_type: 'live', trigger_connector_id: 'phone-1', expert: 'scholar', enabled: true,
      config_override: {}, catchup_window_seconds: 0} as unknown as Automation;
    service.get.mockReturnValue(of({...row, voice_if_none: {from: 'expert', name: 'Anna, warm', model: 'cascade-gpu', problem: null}}));
    component.openEditor(row);
    fixture.detectChanges();
    const voice = host.querySelector('[data-testid="automation-voice"]')!;
    expect(voice.querySelector('option')?.textContent?.trim()).toBe('Not chosen: Anna, warm · cascade-gpu');
    service.get.mockReturnValue(of({...row, voice_if_none: {from: 'expert', name: null, model: null, problem: "The expert's voice is off."}}));
    component.openEditor(row);
    fixture.detectChanges();
    expect(voice.querySelector('option')?.textContent?.trim()).toBe(en.automations.editor.voiceNotChosen);
    expect(host.querySelector('[data-testid="automation-voice-note"]')?.textContent?.trim()).toBe("The expert's voice is off.");
    component.updateEditor('voice', 'v-warm');
    fixture.detectChanges();
    expect(host.querySelector('[data-testid="automation-voice-note"]')).toBeNull();
  });

  it('renders Live plus the connector name and omits Run-now on live rows', () => {
    const {fixture, component, host, service} = mount();
    service.automations.set([{id: 'a-1', name: 'Clinic', trigger_type: 'live', trigger_connector_id: 'phone-1', enabled: true}]);
    fixture.detectChanges();
    expect(host.querySelector('.row-meta')?.textContent).toContain('Live · Empfang');
    expect(host.querySelector('.row-actions')?.textContent).not.toContain(en.automations.list.runNow);
    service.automations.set([{id: 'a-2', name: 'Scheduled', trigger_type: 'cron', cron_expr: '0 9 * * *', enabled: true}]);
    fixture.detectChanges();
    expect(host.querySelector('.row-actions')?.textContent).toContain(en.automations.list.runNow);
  });

  describe('calling a live automation from the page', () => {
    const line = {id: 'a-1', name: 'Front desk', trigger_type: 'live', trigger_connector_id: 'phone-1', enabled: true,
      live_start: {available: true, offer_required: false}};
    type CallButton = HTMLElement & {disabled: boolean; appTooltip: string};
    function row(automation: object, prepare: (mounted: ReturnType<typeof mount>) => void = () => undefined) {
      const mounted = mount();
      prepare(mounted);
      mounted.service.automations.set([automation]);
      mounted.fixture.detectChanges();
      const button = [...mounted.host.querySelectorAll('.row-actions app-button')]
        .find((candidate) => candidate.textContent?.includes(en.liveTalk.call)) as CallButton | undefined;
      return {...mounted, button};
    }

    it('calls it with a tap on Call', () => {
      const {button, liveTalks} = row(line);
      expect(button!.disabled).toBe(false);
      button!.dispatchEvent(new CustomEvent('clicked'));
      expect(liveTalks.call).toHaveBeenCalledExactlyOnceWith(line);
    });

    it('calls a line whose voice is GPT-Live the same way', () => {
      const direct = {...line, live_start: {available: true, offer_required: true}};
      const {button, liveTalks} = row(direct);
      button!.dispatchEvent(new CustomEvent('clicked'));
      expect(liveTalks.call).toHaveBeenCalledExactlyOnceWith(direct);
    });

    it.each([
      ['a line that takes no pages', {...line, live_start: {available: false, offer_required: false}}],
      ['a line whose voice cannot keep a page out', {...line, live_start: {available: false, offer_required: true}}],
      ['a server that does not say', {...line, live_start: undefined}],
      ['a scheduled automation', {...line, trigger_type: 'cron', cron_expr: '0 9 * * *'}],
    ])('has no Call on %s', (_, automation) => {
      expect(row(automation).button).toBeUndefined();
    });

    it('has no Call for somebody who may not change it', () => {
      const {button, component, liveTalks} = row({...line, project_id: 'p-other', owner_id: 'user-2'});
      expect(button).toBeUndefined();
      component.call({...line, project_id: 'p-other', owner_id: 'user-2'} as unknown as Automation);
      expect(liveTalks.call).not.toHaveBeenCalled();
    });

    it('cannot be called while it is paused, or while a talk is on, and says why', () => {
      const paused = row({...line, enabled: false}).button!;
      expect(paused.disabled).toBe(true);
      expect(paused.appTooltip).toBe(en.liveTalk.refused.automation_paused);
      TestBed.resetTestingModule();
      const busy = row(line, ({liveTalks}) => liveTalks.active.set(true)).button!;
      expect(busy.disabled).toBe(true);
      expect(busy.appTooltip).toBe(en.liveTalk.oneAtATime);
    });
  });

  describe('the actions of a row on a phone', () => {
    const plain = {id: 'a-1', name: 'Nightly', trigger_type: 'cron', cron_expr: '0 9 * * *', enabled: true};
    const words = (element: Element) => {
      const copy = element.cloneNode(true) as HTMLElement;
      copy.querySelectorAll('app-icon').forEach((icon) => icon.remove());
      return copy.textContent?.trim();
    };
    function row(automation: object) {
      const mounted = mount();
      mounted.viewportMock.isMobile.set(true);
      mounted.service.automations.set([automation]);
      mounted.fixture.detectChanges();
      const actions = mounted.host.querySelector('.row-actions')!;
      return {...mounted, actions, items: [...actions.querySelectorAll('app-menu app-menu-item')],
        buttons: [...actions.querySelectorAll('app-button')].map(words)};
    }

    it('keeps the main action beside the switch and puts the rest into a menu', () => {
      const {buttons, items, actions} = row(plain);
      expect(buttons).toEqual([en.automations.list.runNow]);
      expect(items.map(words)).toEqual([en.common.edit, en.common.delete]);
      expect((actions.querySelector('app-icon-button') as unknown as {ariaLabel: string}).ariaLabel)
        .toBe(en.automations.list.moreActions);
    });

    it('edits and deletes from the menu, and an officer\'s automation has no Delete there', () => {
      vi.stubGlobal('confirm', () => true);
      const {items, component, service} = row(plain);
      items[1].dispatchEvent(new CustomEvent('activated'));
      expect(service.delete).toHaveBeenCalledExactlyOnceWith('a-1');
      items[0].dispatchEvent(new CustomEvent('activated'));
      expect(component.editor()?.id).toBe('a-1');
      vi.unstubAllGlobals();
      TestBed.resetTestingModule();
      expect(row({...plain, officer: 'JARVIS'}).items.map(words)).toEqual([en.common.edit]);
    });

    it('leaves somebody who may only look one button and no menu', () => {
      const {buttons, items} = row({...plain, project_id: 'p-other', owner_id: 'user-2'});
      expect(buttons).toEqual([en.automations.list.view]);
      expect(items).toEqual([]);
    });
  });

  it('an on-demand automation has no schedule fields and says how it runs', () => {
    const {fixture, component, host} = mount();
    component.openNewEditor();
    component.updateEditor('triggerType', 'manual');
    component.updateEditor('showAdvanced', true);
    fixture.detectChanges();
    expect(host.querySelector('app-cron-preview')).toBeNull();
    expect(host.querySelector('input[type="time"]')).toBeNull();
    expect(host.textContent).toContain(en.automations.editor.onDemandNote);
    expect(host.textContent).not.toContain(en.automations.editor.timezone);
    expect(host.textContent).not.toContain(en.automations.editor.catchupHours);
    expect(host.querySelector('app-datasources-group')).not.toBeNull();
    expect(host.querySelector('app-workspace-picker')).not.toBeNull();
  });

  it('creates an on-demand automation without any schedule field', () => {
    const {component, service} = mount();
    component.openNewEditor();
    component.updateEditor('triggerType', 'manual');
    component.updateEditor('name', 'Release notes on request');
    component.updateEditor('prompt', 'Write the release notes.');

    component.saveEditor();

    const body = service.create.mock.calls[0][0];
    expect(body.trigger_type).toBe('manual');
    expect(body).not.toHaveProperty('cron_expr');
    expect(body).not.toHaveProperty('timezone');
    expect(body).not.toHaveProperty('catchup_window_seconds');
    expect(body).not.toHaveProperty('job_shape');
  });

  it('saves an edited on-demand automation without schedule fields, which the server would refuse', () => {
    const {component, service} = mount();
    component.openEditor({
      id: 'a-5', name: 'On request', trigger_type: 'manual', cron_expr: null, timezone: 'UTC',
      expert: 'scholar', prompt: 'Do it', enabled: true, autonomy: 'full', priority: 5, max_fires_per_day: 48,
      catchup_window_seconds: 86400, project_id: null, config_override: {},
    } as unknown as Automation);
    component.updateEditor('name', 'On request, renamed');

    component.saveEditor();

    const [id, body] = service.update.mock.calls[0];
    expect(id).toBe('a-5');
    expect(body.name).toBe('On request, renamed');
    expect(body).not.toHaveProperty('cron_expr');
    expect(body).not.toHaveProperty('catchup_window_seconds');
    expect(body).not.toHaveProperty('trigger_type');
  });

  it('an on-demand row reads On demand, shows no cron expression and can be run now', () => {
    const {fixture, host, service} = mount();
    service.automations.set([{id: 'a-3', name: 'On request', trigger_type: 'manual', cron_expr: null, timezone: 'UTC', enabled: true}]);
    fixture.detectChanges();
    const meta = host.querySelector('.row-meta')?.textContent ?? '';
    expect(meta).toContain(en.automations.list.onDemand);
    expect(meta).not.toContain('UTC');
    expect(host.querySelector('.row-actions')?.textContent).toContain(en.automations.list.runNow);
  });

  it('the two automations of an officer say which half they are', () => {
    const {fixture, host, service} = mount();
    service.automations.set([
      {id: 'a-4', name: 'assistant: wake check', trigger_type: 'cron', cron_expr: '7-59/15 * * * *', timezone: 'UTC', enabled: true, officer: 'assistant', officer_role: 'wake'},
      {id: 'a-5', name: 'assistant: worker', trigger_type: 'manual', cron_expr: null, timezone: 'UTC', enabled: true, officer: 'assistant', officer_role: 'worker'},
      {id: 'a-6', name: 'nightly', trigger_type: 'cron', cron_expr: '0 3 * * *', timezone: 'UTC', enabled: true},
    ]);
    fixture.detectChanges();
    const rows = [...host.querySelectorAll('.row-meta')].map((row) => row.textContent ?? '');
    expect(rows[0]).toContain('Officer assistant: wake check');
    expect(rows[1]).toContain('Officer assistant: worker');
    expect(rows[1]).toContain(en.automations.list.onDemand);
    expect(rows[2]).not.toContain('Officer');
  });

  it('says whose memory the jobs of an automation have', () => {
    const {fixture, host, service} = mount();
    const row = {trigger_type: 'manual', cron_expr: null, timezone: 'UTC', enabled: true};
    service.automations.set([
      {...row, id: 'a-1', name: 'one', memory: {id: 'a', name: 'Anna', deleted: false}},
      {...row, id: 'a-2', name: 'two', memory: {id: 'b', name: 'Ben', deleted: true}},
      {...row, id: 'a-3', name: 'three', memory: null},
    ]);
    fixture.detectChanges();
    const rows = [...host.querySelectorAll('.row-meta')].map((r) => r.textContent ?? '');
    expect(rows[0]).toContain('Memory: Anna');
    expect(rows[1]).toContain('Memory: Ben (deleted)');
    expect(rows[2]).not.toContain('Memory');
  });

  it("hands the memory to the list of connectors, and says when it is an officer's", () => {
    const {fixture, component, host} = mount();
    const open = (over: Record<string, unknown>, readOnly = false) => {
      component.openEditor({id: 'a-1', trigger_type: 'cron', cron_expr: '0 3 * * *', timezone: 'UTC', name: 'x', expert: 'scholar',
        prompt: 'Help', enabled: true, autonomy: 'review', priority: 5, max_fires_per_day: 100, catchup_window_seconds: 0,
        project_id: 'p1', memory: {id: 'a', name: 'Anna', deleted: false}, ...over} as unknown as Automation, null, {readOnly});
      fixture.detectChanges();
      return host.querySelector('app-datasources-group') as unknown as Record<string, unknown>;
    };
    // The defaults switch locks the connectors, not the memory.
    expect(open({})).toMatchObject({disabled: true, memoryDisabled: false, memoryMode: 'choose', memory: {id: 'a'}});
    expect(open({}, true)).toMatchObject({memoryDisabled: true});
    expect(open({officer: 'night-shift', officer_role: 'wake'})).toMatchObject({memoryMode: 'officer', memory: {id: 'a'}});
  });

  it('labels a live row with its line found among the caller\'s phone lines', () => {
    const {component, apiServiceMock} = createComponent();
    apiServiceMock.getDatasources.mockReturnValue(of([{id: 'phone-9', name: 'Hotline', type: 'gpt_live_sip'}]));
    component.ngOnInit();
    expect(component.connectorLabel({id: 'a-9', trigger_type: 'live', trigger_connector_id: 'phone-9'} as Automation)).toBe('Hotline');
  });

  it("hands the live trigger's workspace picker the Network: the default first, the stored network kept", () => {
    const {fixture, component, host, api} = mount();
    const network = {effective: {tier: 'internet-only', source: 'installation'}, installation: 'internet-only', choices: []};
    api.previewToolGroups.mockReturnValue(of({network}));
    component.openEditor({id: 'a-1', trigger_type: 'live', trigger_connector_id: 'phone-1', name: 'Live', expert: 'scholar',
      prompt: 'Help', enabled: true, autonomy: 'review', priority: 5, max_fires_per_day: 100, catchup_window_seconds: 0,
      project_id: null, job_shape: {primary_connector: 'empfang', execution: {connectors: {empfang: {ref: {uid: 'phone-1'}}}},
        network_tier: 'no-internet'}} as unknown as Automation);
    fixture.detectChanges();
    const picker = host.querySelector('app-workspace-picker') as unknown as Record<string, unknown>;
    expect(picker['showNetwork']).toBe(true);
    expect(picker['networkTier']).toBe('no-internet');
    expect(picker['networkStored']).toBe('no-internet');
    expect(picker['networkPreview']).toEqual(network);
  });

  it("gives a project's live trigger no preview: the picker reads the project's defaults", () => {
    const {fixture, component, host} = mount({project: 'p1'});
    component.updateEditor('triggerType', 'live');
    fixture.detectChanges();
    const picker = host.querySelector('app-workspace-picker') as unknown as Record<string, unknown>;
    expect(picker['showNetwork']).toBe(true);
    expect(picker['networkPreview']).toBeNull();
    expect(picker['networkTier']).toBeNull();
  });

  /** The editor field labelled Project, and its select when it has one. */
  function projectField(host: HTMLElement): Element | undefined {
    return [...host.querySelectorAll('.editor-grid .field')]
      .find((f) => f.querySelector('.field-label')?.textContent?.trim() === en.automations.editor.project);
  }

  it('prefills ?project= into the project select, even a project the choices lack', () => {
    const {component, host} = mount({project: 'p3'}, projects);
    expect(component.editor()?.projectId).toBe('p3');
    const select = projectField(host)?.querySelector('app-select');
    expect((select as unknown as {value: string}).value).toBe('p3');
    const options = [...select!.querySelectorAll('option')].map((o) => [o.value, o.textContent?.trim()]);
    expect(options).toEqual([['', en.automations.editor.noProject], ['p1', 'Clinic'], ['p2', 'Hotel'], ['p3', 'Read only']]);
  });

  it('shows an edited automation\'s project read-only, linked to the project', () => {
    const {fixture, component, host} = mount({}, projects);
    component.openEditor(scheduled);
    fixture.detectChanges();
    const field = projectField(host)!;
    expect(field.querySelector('app-select')).toBeNull();
    const link = field.querySelector('a');
    expect(link?.textContent).toContain('Clinic');
    expect(link?.getAttribute('href')).toBe('/projects/p1');
    expect(field.textContent).toContain(en.automations.editor.projectFixed);
  });

  it('offers no phases choice, on a schedule or a live trigger', () => {
    const {fixture, component, host} = mount();
    component.openNewEditor();
    fixture.detectChanges();
    const labels = () => [...host.querySelectorAll('.editor-grid .field-label')].map((el) => el.textContent?.trim());
    expect(labels()).toContain(en.automations.editor.expert);
    expect(labels()).not.toContain(en.experts.editor.phases);
    expect(host.textContent).not.toContain(en.experts.editor.phasesHint);
    component.updateEditor('triggerType', 'live');
    fixture.detectChanges();
    expect(labels()).not.toContain(en.experts.editor.phases);
  });

  it('tells a live trigger without a project that project lines appear once one is chosen', () => {
    const {fixture, component, host, api} = mount({}, projects);
    api.getEligibleDatasources.mockReturnValue(of([]));
    component.openNewEditor();
    component.updateEditor('triggerType', 'live');
    fixture.detectChanges();
    expect(host.textContent).toContain(en.automations.editor.noLiveConnectorsChooseProject);
    component.onProjectChange('p1');
    fixture.detectChanges();
    expect(host.textContent).not.toContain(en.automations.editor.noLiveConnectorsChooseProject);
    expect(host.textContent).toContain(en.automations.editor.noLiveConnectors);

    // Who may not create a connector is not sent off to add one.
    capabilitiesMock.canCreateDatasources.set(false);
    fixture.detectChanges();
    expect(host.textContent).toContain(en.automations.editor.noLiveConnectorsLocked);
    expect(host.textContent).not.toContain(en.automations.editor.noLiveConnectors);
  });
});

/** The metadata Angular's build makes of the picker's `input()` and `model()`
 *  and of the page's `viewChild()`: vitest runs without that build, and the two
 *  could not be tested together. */
function declareSignals(): void {
  const signalInput = {isSignal: true} as Input;
  for (const name of ['role', 'projectId', 'preview', 'recommendation', 'recommendedBy', 'disabled', 'showNetwork', 'networkPreview', 'networkStored']) {
    Input(signalInput)(WorkspacePickerComponent.prototype, name);
  }
  for (const name of ['choice', 'networkTier']) {
    Input(signalInput)(WorkspacePickerComponent.prototype, name);
    Output(`${name}Change`)(WorkspacePickerComponent.prototype, name);
  }
  ViewChild(WorkspacePickerComponent, {isSignal: true} as {read?: unknown})(AutomationsPageComponent.prototype, 'workspacePicker');
}

describe('the workspace of a live automation, with the real picker', () => {
  beforeAll(async () => {
    declareSignals();
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => TestBed.resetTestingModule());

  const experts = [
    {id: 'scholar', display_name: 'Scholar', expert_type: 'worker'},
    {id: 'front-desk', display_name: 'Front desk', expert_type: 'worker'},
  ];
  const image = (name: string, backend: 'virtual' | 'sandbox') => ({
    resource: {apiVersion: 'srw/v1alpha1', kind: 'WorkspaceTemplate', metadata: {name, scope: {kind: 'Catalog', name: 'shared'}}, spec: {backend}},
    uid: `uid-${name}`, resourceVersion: 1, installationManaged: true,
  });
  /** A live automation somebody saved before, with what its job shape says about the workspace. */
  const stored = (workspace: Record<string, unknown> = {}) => ({
    id: 'a-1', trigger_type: 'live', trigger_connector_id: 'phone-1', name: 'Reception', expert: 'front-desk', prompt: 'Help',
    enabled: true, autonomy: 'review', priority: 5, max_fires_per_day: 100, catchup_window_seconds: 0, project_id: null,
    job_shape: {primary_connector: 'empfang', execution: {connectors: {empfang: {ref: {uid: 'phone-1'}}}}, ...workspace},
  }) as unknown as Automation;

  /** `recommends`: each expert's workspacePreference. `standard`: what the installation gives a job. */
  function mount({recommends = {'front-desk': 'none'}, standard = 'sandbox', projectDefault}: {
    recommends?: Record<string, string>; standard?: string; projectDefault?: string;
  } = {}) {
    const mocks = createComponent();
    const {automationsServiceMock: service} = mocks;
    const api = Object.assign(mocks.apiServiceMock, {
      listWorkspaceTemplates: vi.fn((kind: string) => of({resources: kind === 'Catalog' ? [image('virtual', 'virtual'), image('container-full', 'sandbox')] : []})),
      getProjectWorkspaceDefaults: vi.fn().mockReturnValue(of({
        effective: {jobs: {mode: projectDefault, source: 'project'}, container: {template_name: 'container-full', source: 'builtin'}, vm: {template_name: null}},
        template_problems: {}, vm_available: false,
      })),
    });
    api.getExperts.mockReturnValue(of(experts));
    api.getExpertDetail.mockImplementation((id: string) =>
      of({id, workspace_preference: recommends[id] ? {backend: recommends[id]} : null}));
    api.getEligibleDatasources.mockReturnValue(of([{id: 'phone-1', name: 'Empfang', type: 'gpt_live_sip'}]));
    api.previewToolGroups.mockReturnValue(of({workspace: {backend: standard, source: 'default', binding: null}, network: null}));
    TestBed.configureTestingModule({imports: [AutomationsPageComponent,
      TranslocoTestingModule.forRoot({langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true})],
      providers: [
        {provide: AutomationsService, useValue: service}, {provide: ApiService, useValue: api},
        {provide: CapabilitiesService, useValue: capabilitiesMock},
        {provide: UserService, useValue: mocks.userServiceMock}, {provide: ViewModeService, useValue: mocks.viewModeMock},
        {provide: LiveTalkService, useValue: mocks.liveTalkMock}, {provide: ViewportService, useValue: mocks.viewportMock},
        provideRouter([]), {provide: ActivatedRoute, useValue: {snapshot: {queryParamMap: convertToParamMap({})}}},
      ]});
    TestBed.overrideComponent(WorkspacePickerComponent, {set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]}});
    TestBed.overrideComponent(AutomationsPageComponent, {set: {
      template: readFileSync('src/app/views/automations/automations-page.component.html', 'utf8'),
      templateUrl: undefined, styles: [], styleUrl: undefined, styleUrls: [],
      imports: [DatePipe, TranslocoPipe, RouterLink, ProjectNamePipe, WorkspacePickerComponent], schemas: [CUSTOM_ELEMENTS_SCHEMA],
    }});
    const fixture = TestBed.createComponent(AutomationsPageComponent);
    const component = fixture.componentInstance;
    const settle = () => { fixture.detectChanges(); TestBed.tick(); fixture.detectChanges(); };
    settle();
    const host = fixture.nativeElement as HTMLElement;
    return {
      component, service, api, settle,
      picker: () => component.workspacePicker()!,
      /** What the form says about the time a workspace costs, or null. */
      wait: () => host.querySelector('[data-testid="automation-workspace-wait"]')?.textContent?.trim() ?? null,
      picked: () => host.querySelector('app-workspace-picker .note')?.textContent?.trim() ?? null,
      newLive(expert: string, projectId: string | null = null) {
        component.openEditor(null, projectId);
        settle();
        component.updateEditor('expert', expert);
        component.updateEditor('triggerType', 'live');
        component.updateEditor('name', 'Reception');
        component.updateEditor('prompt', 'Help');
        component.setConnectorIds(['phone-1']);
        settle();
      },
      savedShape() {
        component.saveEditor();
        return (service.create.mock.calls[0]?.[0] ?? service.update.mock.calls[0][1]).job_shape;
      },
    };
  }

  it('preselects what the expert recommends, shows it, and sends what it shows', () => {
    const {component, api, newLive, picked, wait, savedShape} = mount();
    newLive('front-desk');
    expect(api.getExpertDetail.mock.calls).toEqual([['front-desk', {role: 'worker'}]]);
    expect(component.editor()?.workspaceChoice).toEqual({kind: 'none'});
    expect(picked()).toBe('Recommended by Front desk.');
    expect(wait()).toBeNull();
    expect(savedShape()).toHaveProperty('workspace', null);
  });

  it('follows the expert chosen next, a container too, and an expert without a recommendation', () => {
    const {component, newLive, settle, savedShape} = mount({recommends: {'front-desk': 'none', scholar: 'sandbox'}});
    newLive('front-desk');
    component.updateEditor('expert', 'scholar');
    settle();
    expect(component.editor()?.workspaceChoice).toMatchObject({kind: 'ref', ref: {name: 'container-full'}});
    expect(savedShape().workspace).toEqual({template: {ref: {name: 'container-full', scope: {kind: 'Catalog', name: 'shared'}}}});
  });

  it('goes back to the default, and sends none, with an expert that recommends nothing', () => {
    const {component, newLive, settle, wait, savedShape} = mount();
    newLive('front-desk');
    component.updateEditor('expert', 'scholar');
    settle();
    expect(component.editor()?.workspaceChoice).toEqual({kind: 'default'});
    expect(wait()).toBe(en.automations.editor.workspaceWait);
    expect(savedShape()).not.toHaveProperty('workspace');
  });

  it('leaves a choice made by hand alone, and says what it costs', () => {
    const {component, picker, newLive, settle, wait, savedShape} = mount();
    newLive('scholar');
    picker().select('default');
    component.updateEditor('expert', 'front-desk');
    settle();
    expect(component.editor()?.workspaceChoice).toEqual({kind: 'default'});
    expect(wait()).toBe(en.automations.editor.workspaceWait);
    expect(savedShape()).not.toHaveProperty('workspace');
  });

  it('takes no answer for an expert that is no longer chosen', () => {
    const {component, api, newLive, settle} = mount();
    const late = new Subject<unknown>();
    api.getExpertDetail.mockImplementation((id: string) =>
      id === 'front-desk' ? late : of({id, workspace_preference: {backend: 'sandbox'}}));
    newLive('front-desk');
    component.updateEditor('expert', 'scholar');
    late.next({id: 'front-desk', workspace_preference: {backend: 'none'}});
    settle();
    expect(component.editor()?.workspaceChoice).toMatchObject({kind: 'ref', ref: {name: 'container-full'}});
  });

  it('does not keep the last expert\'s recommendation while the next one is read', () => {
    const {component, api, newLive, settle, picked} = mount();
    newLive('front-desk');
    api.getExpertDetail.mockReturnValue(new Subject());
    component.updateEditor('expert', 'scholar');
    settle();
    expect(component.editor()?.workspaceChoice).toEqual({kind: 'default'});
    expect(picked()).toBeNull();
  });

  it("a project's own default comes before the expert's recommendation", () => {
    const {component, newLive, wait, savedShape} = mount({projectDefault: 'container'});
    newLive('front-desk', 'p1');
    expect(component.editor()?.workspaceChoice).toEqual({kind: 'default'});
    expect(wait()).toBe(en.automations.editor.workspaceWait);
    expect(savedShape()).not.toHaveProperty('workspace');
  });

  it('says it only of a workspace that has to start', () => {
    const {component, picker, newLive, settle, wait} = mount({standard: 'virtual'});
    newLive('scholar');
    expect(component.editor()?.workspaceChoice).toEqual({kind: 'default'});
    expect(wait(), 'the default is Virtual here').toBeNull();
    picker().select('ref:Catalog/shared/container-full');
    settle();
    expect(wait()).toBe(en.automations.editor.workspaceWait);
    picker().select('ref:Catalog/shared/virtual');
    settle();
    expect(wait()).toBeNull();
  });

  it('a schedule asks no expert, preselects nothing and says nothing', () => {
    const {component, api, settle, wait, service} = mount();
    component.openNewEditor();
    component.updateEditor('expert', 'front-desk');
    component.updateEditor('name', 'Morning report');
    component.updateEditor('prompt', 'Report');
    settle();
    expect(api.getExpertDetail).not.toHaveBeenCalled();
    expect(component.editor()?.workspaceChoice).toEqual({kind: 'default'});
    expect(wait()).toBeNull();
    // Through "live" and back: nothing of the recommendation stays.
    component.updateEditor('triggerType', 'live');
    settle();
    expect(component.editor()?.workspaceChoice).toEqual({kind: 'none'});
    component.updateEditor('triggerType', 'cron');
    settle();
    expect(component.editor()?.workspaceChoice).toEqual({kind: 'default'});
    component.saveEditor();
    expect(service.create.mock.calls[0][0]).not.toHaveProperty('job_shape');
  });

  it('leaves a stored automation without a workspace as it is, and says what that costs', () => {
    const {component, api, settle, wait, savedShape} = mount();
    component.openEditor(stored());
    settle();
    expect(api.getExpertDetail).not.toHaveBeenCalled();
    expect(component.editor()).toMatchObject({workspaceChoice: {kind: 'default'}, workspaceChanged: false});
    expect(wait()).toBe(en.automations.editor.workspaceWait);
    component.updateEditor('expert', 'scholar');
    component.updateEditor('expert', 'front-desk');
    settle();
    expect(component.editor()?.workspaceChoice, 'nor with another expert').toEqual({kind: 'default'});
    expect(savedShape()).not.toHaveProperty('workspace');
  });

  it('says it once the default is chosen again, although nobody had read the default yet', () => {
    const {component, picker, settle, wait, savedShape} = mount();
    component.openEditor(stored({workspace: null}));
    settle();
    expect(wait()).toBeNull();
    picker().select('default');
    settle();
    expect(picker().defaultLabel()).toBe('Default: Container (installation default)');
    expect(wait()).toBe(en.automations.editor.workspaceWait);
    expect(savedShape()).not.toHaveProperty('workspace');
  });

  it('says it of a stored template by what the template is', () => {
    const {component, settle, wait} = mount();
    const ref = (name: string) => ({workspace: {template: {ref: {name, scope: {kind: 'Catalog', name: 'shared'}}}}});
    component.openEditor(stored(ref('virtual')));
    settle();
    expect(wait()).toBeNull();
    component.closeEditor();
    settle();
    component.openEditor(stored(ref('container-full')));
    settle();
    expect(wait()).toBe(en.automations.editor.workspaceWait);
    component.closeEditor();
    settle();
    component.openEditor(stored({workspace: null}));
    settle();
    expect(wait()).toBeNull();
  });
});

describe('mayEditAutomation', () => {
  const roles: Record<string, ProjectMemberRole> = {p1: 'viewer', p2: 'editor', p3: 'owner'};
  const roleOf = (id: string) => roles[id];
  const member = {id: 'user-1', admin: false};

  it.each<[string, {owner_id?: string; project_id: string | null}, {id: string; admin: boolean} | null, boolean]>([
    ['its owner, even as a viewer of its project', {owner_id: 'user-1', project_id: 'p1'}, member, true],
    ['an editor of its project', {owner_id: 'user-2', project_id: 'p2'}, member, true],
    ['an owner of its project', {owner_id: 'user-2', project_id: 'p3'}, member, true],
    ['a viewer of its project', {owner_id: 'user-2', project_id: 'p1'}, member, false],
    ['an admin on "All data"', {owner_id: 'user-2', project_id: 'p1'}, {id: 'user-1', admin: true}, true],
    ['a project missing from the caller\'s list (the safer side)', {owner_id: 'user-2', project_id: 'p9'}, member, false],
    ['nobody signed in yet', {owner_id: 'user-1', project_id: null}, null, false],
    ['whoever sees a project-less one (its owner or an admin)', {owner_id: 'user-2', project_id: null}, member, true],
  ])('%s → %s', (_who, automation, caller, expected) => {
    expect(mayEditAutomation(automation, caller, roleOf)).toBe(expected);
  });
});

/** The linked automation's id: a link carries a UUID, and only a UUID is read. */
const A9 = '6f9619ff-8b86-4d01-b42d-00cf4fc964ff';

describe('a link opens one automation (?automation=)', () => {
  // The legion's automation dots: /automations?automation=<id>.
  const linked = (owner: string, projectId: string | null = 'p1') => ({
    id: A9, owner_id: owner, project_id: projectId, trigger_type: 'cron', cron_expr: '0 9 * * *', timezone: 'UTC',
    name: 'Nightly digest', description: null, expert: 'scholar', prompt: 'Digest the night', enabled: true,
    autonomy: 'review', priority: 5, max_fires_per_day: 100, catchup_window_seconds: 3600, config_override: {},
  }) as unknown as Automation;
  const clinic = (role: ProjectMemberRole) => [{id: 'p1', name: 'Clinic', user_role: role, is_default: false}];

  function open(automation: Automation, role: ProjectMemberRole, params: Record<string, string> = {}) {
    const result = createComponent({automation: automation.id, ...params});
    result.automationsServiceMock.get.mockReturnValue(of(automation));
    result.apiServiceMock.getProjects.mockReturnValue(of(clinic(role)));
    result.apiServiceMock.getProject.mockReturnValue(of({id: 'p1', name: 'Clinic'}));
    result.component.ngOnInit();
    return result;
  }

  afterEach(() => vi.clearAllMocks());

  it('fetches it, scopes the list to its project and opens it', () => {
    const {component, automationsServiceMock} = open(linked('user-1'), 'viewer');
    expect(automationsServiceMock.get).toHaveBeenCalledWith(A9);
    expect(automationsServiceMock.loadByProject).toHaveBeenCalledWith('p1');
    expect(automationsServiceMock.loadMine).not.toHaveBeenCalled();
    expect(component.projectFilter()).toBe('p1');
    expect(component.projectFilterName()).toBe('Clinic');
    expect(component.editor()).toMatchObject({mode: 'edit', id: A9, projectId: 'p1'});
  });

  it('wins over ?project=, which would open a create form', () => {
    const {component} = open(linked('user-1'), 'editor', {project: 'p2'});
    expect(component.editor()).toMatchObject({mode: 'edit', id: A9});
    expect(component.projectFilter()).toBe('p1');
  });

  it('opens it only once the experts and the caller\'s projects are in', () => {
    const experts = new Subject<unknown[]>();
    const projectList = new Subject<unknown[]>();
    const {component, automationsServiceMock, apiServiceMock} = createComponent({automation: A9});
    automationsServiceMock.get.mockReturnValue(of(linked('user-2')));
    apiServiceMock.getExperts.mockReturnValue(experts);
    apiServiceMock.getProjects.mockReturnValue(projectList);
    component.ngOnInit();
    expect(component.editor()).toBeNull();
    experts.next([{id: 'scholar', display_name: 'Scholar'}]);
    expect(component.editor()).toBeNull();
    projectList.next(clinic('editor'));
    expect(component.editor()).toMatchObject({id: A9, readOnly: false, expert: 'scholar'});
  });

  it('keeps the owner\'s editor editable, whatever their project role', () => {
    const {component} = open(linked('user-1'), 'viewer');
    expect(component.editor()?.readOnly).toBe(false);
  });

  it('opens an editor of its project editable', () => {
    const {component, automationsServiceMock} = open(linked('user-2'), 'editor');
    expect(component.editor()?.readOnly).toBe(false);
    component.updateEditor('prompt', 'Digest the day');
    component.saveEditor();
    expect(automationsServiceMock.update).toHaveBeenCalledWith(A9, expect.objectContaining({prompt: 'Digest the day'}));
  });

  it('opens an admin\'s editable on "All data", read-only on "Only my data" as a viewer', () => {
    const admin = open(linked('user-2'), 'viewer');
    admin.userServiceMock.currentUser.set({id: 'user-1', is_admin: true});
    expect(admin.component.canChange(linked('user-2'))).toBe(true);
    admin.viewModeMock.effectiveMode.set('me');
    expect(admin.component.canChange(linked('user-2'))).toBe(false);
  });

  it('opens a viewer\'s look at another member\'s automation read-only: no save, no run, no delete', () => {
    const {component, automationsServiceMock} = open(linked('user-2'), 'viewer');
    expect(component.editor()?.readOnly).toBe(true);

    component.updateEditor('prompt', 'Changed');
    component.updateEditor('showAdvanced', true);
    expect(component.editor()).toMatchObject({prompt: 'Digest the night', showAdvanced: true});
    component.saveEditor();
    expect(automationsServiceMock.update).not.toHaveBeenCalled();

    const row = linked('user-2');
    component.runNow(row);
    component.toggleEnabled(row);
    component.remove(row);
    expect(automationsServiceMock.runNow).not.toHaveBeenCalled();
    expect(automationsServiceMock.pause).not.toHaveBeenCalled();
    expect(automationsServiceMock.delete).not.toHaveBeenCalled();
  });

  it('keeps the caller\'s own list for a project-less automation', () => {
    const {component, automationsServiceMock} = open(linked('user-1', null), 'viewer');
    expect(automationsServiceMock.loadMine).toHaveBeenCalledTimes(1);
    expect(automationsServiceMock.loadByProject).not.toHaveBeenCalled();
    expect(component.projectFilter()).toBeNull();
    expect(component.editor()).toMatchObject({id: A9, readOnly: false});
  });

  it('says so over the caller\'s own list when the automation is gone or out of reach', () => {
    const {component, automationsServiceMock} = createComponent({automation: '0e4b2c4a-6d1f-4f0a-9c3e-1b2a3c4d5e6f'});
    component.ngOnInit();
    expect(automationsServiceMock.loadMine).toHaveBeenCalledTimes(1);
    expect(component.editor()).toBeNull();
    expect(component.errorMessage()).toBe('automations.errors.linkedMissing');
  });

  it.each(['../me/legion', `${A9}/../../me/legion`, 'a-9', ''])(
    'ignores ?automation=%j: no request, the caller\'s own list, no message',
    (raw) => {
      const {component, automationsServiceMock} = createComponent({automation: raw});
      component.ngOnInit();
      expect(automationsServiceMock.get).not.toHaveBeenCalled();
      expect(automationsServiceMock.loadMine).toHaveBeenCalledTimes(1);
      expect(component.editor()).toBeNull();
      expect(component.errorMessage()).toBeNull();
    },
  );

  it('lets ?project= apply when ?automation= is not an id', () => {
    const {component, automationsServiceMock} = createComponent({automation: '../me/legion', project: 'p2'});
    component.ngOnInit();
    expect(automationsServiceMock.get).not.toHaveBeenCalled();
    expect(automationsServiceMock.loadByProject).toHaveBeenCalledWith('p2');
    expect(component.editor()).toMatchObject({mode: 'create', projectId: 'p2'});
  });
});

describe('a linked automation, rendered', () => {
  beforeAll(async () => { await ɵresolveComponentResources(() => Promise.resolve('')); });
  afterEach(() => TestBed.resetTestingModule());

  const linked = {
    id: A9, owner_id: 'user-2', project_id: 'p1', trigger_type: 'cron', cron_expr: '0 9 * * *', timezone: 'UTC',
    name: 'Nightly digest', description: null, expert: 'scholar', prompt: 'Digest the night', enabled: true,
    autonomy: 'review', priority: 5, max_fires_per_day: 100, catchup_window_seconds: 3600, config_override: {},
  } as unknown as Automation;

  function mount(role: ProjectMemberRole, user = {id: 'user-1', is_admin: false}) {
    const mocks = createComponent();
    const {automationsServiceMock: service, apiServiceMock: api, userServiceMock: users, viewModeMock, liveTalkMock: liveTalks, viewportMock} = mocks;
    users.currentUser.set(user);
    service.get.mockReturnValue(of(linked));
    service.loadByProject.mockImplementation(() => service.automations.set([linked]));
    api.getProjects.mockReturnValue(of([{id: 'p1', name: 'Clinic', user_role: role, is_default: false}]));
    TestBed.configureTestingModule({imports: [AutomationsPageComponent,
      TranslocoTestingModule.forRoot({langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true})],
      providers: [
        {provide: AutomationsService, useValue: service}, {provide: ApiService, useValue: api},
        {provide: CapabilitiesService, useValue: capabilitiesMock},
        {provide: UserService, useValue: users}, {provide: ViewModeService, useValue: viewModeMock},
        {provide: LiveTalkService, useValue: liveTalks},
        {provide: ViewportService, useValue: viewportMock},
        provideRouter([]),
        {provide: ActivatedRoute, useValue: {snapshot: {queryParamMap: convertToParamMap({automation: A9})}}},
      ]});
    TestBed.overrideComponent(AutomationsPageComponent, {set: {
      template: readFileSync('src/app/views/automations/automations-page.component.html', 'utf8'),
      templateUrl: undefined, styles: [], styleUrl: undefined, styleUrls: [],
      imports: [DatePipe, TranslocoPipe, RouterLink, ProjectNamePipe], schemas: [CUSTOM_ELEMENTS_SCHEMA],
    }});
    const fixture = TestBed.createComponent(AutomationsPageComponent);
    fixture.detectChanges();
    return {fixture, component: fixture.componentInstance, host: fixture.nativeElement as HTMLElement, service};
  }

  /** The buttons' words, without their icons' ligature names. */
  const buttons = (host: HTMLElement) =>
    [...host.querySelectorAll('app-button')].map((button) => {
      const words = button.cloneNode(true) as HTMLElement;
      words.querySelectorAll('app-icon').forEach((icon) => icon.remove());
      return (words.textContent ?? '').replace(/\s+/g, ' ').trim();
    });
  const disabled = (el: Element | null) => (el as unknown as {disabled?: boolean} | null)?.disabled;

  it('shows a viewer the automation with its fields disabled and no Save', () => {
    const {host} = mount('viewer');
    expect(host.querySelector('.editor-title')?.textContent?.trim()).toBe(en.automations.editor.titleView);
    expect(host.querySelector('[data-testid="automation-read-only"]')?.textContent).toContain(en.automations.editor.readOnly);
    expect(buttons(host)).not.toContain(en.automations.editor.save);
    expect(buttons(host)).toContain(en.common.close);
    const fields = [...host.querySelectorAll('.editor-grid app-input, .editor-grid app-textarea, .editor-grid app-switch')];
    expect(fields.length).toBeGreaterThan(3);
    for (const field of fields) expect(disabled(field)).toBe(true);
    const selects = [...host.querySelectorAll('.editor-grid app-select')];
    for (const select of selects) expect(disabled(select)).toBe(true);
  });

  it('leaves a viewer no Run now, Edit or Delete on the project\'s list, only View', () => {
    const {fixture, component, host} = mount('viewer');
    component.closeEditor();
    fixture.detectChanges();
    const actions = host.querySelector('.row-actions')!;
    const labels = buttons(actions as HTMLElement);
    expect(labels).toEqual([en.automations.list.view]);
    expect(disabled(actions.querySelector('app-switch'))).toBe(true);
  });

  it.each<[string, ProjectMemberRole, {id: string; is_admin: boolean}]>([
    ['an editor of its project', 'editor', {id: 'user-1', is_admin: false}],
    ['an owner of its project', 'owner', {id: 'user-1', is_admin: false}],
    ['its owner', 'viewer', {id: 'user-2', is_admin: false}],
    ['an admin', 'viewer', {id: 'user-9', is_admin: true}],
  ])('lets %s edit it, with Save', (_who, role, user) => {
    const {host} = mount(role, user);
    expect(host.querySelector('.editor-title')?.textContent?.trim()).toBe(en.automations.editor.titleEdit);
    expect(host.querySelector('[data-testid="automation-read-only"]')).toBeNull();
    expect(buttons(host)).toContain(en.automations.editor.save);
    expect(disabled(host.querySelector('.editor-grid app-input'))).toBe(false);
  });
});


describe('automation editor across triggers', () => {
  it('keeps the staggered wake schedule and sub-hour catch-up during a model edit', () => {
    const {component, automationsServiceMock} = createComponent();
    component.ngOnInit();
    component.openEditor({...scheduled, officer_role: 'wake', cron_expr: '7-59/15 * * * *',
      catchup_window_seconds: 900, config_override: {llm: {model: 'old', temperature: 0.2}, phases: false}});
    expect(component.editor()?.model).toBe('old');
    component.updateEditor('model', 'new');
    component.saveEditor();
    expect(automationsServiceMock.update.mock.calls[0][1]).toMatchObject({
      cron_expr: '7-59/15 * * * *', catchup_window_seconds: 900,
      config_override: {llm: {model: 'new', temperature: 0.2}, phases: false},
    });
  });

  it.each(['cron', 'manual'] as const)('binds only the chosen connectors and workspace for %s', trigger_type => {
    const {component, automationsServiceMock} = createComponent();
    component.ngOnInit();
    component.openEditor({...scheduled, trigger_type,
      config_override: {workspace: {backend: 'virtual'}, phases: false}});
    component.setConnectorIds(['mail']);
    component.updateEditor('workspaceChoice', {kind: 'none'});
    component.saveEditor();
    const body = automationsServiceMock.update.mock.calls[0][1];
    expect(body.job_shape.workspace).toBeNull();
    expect(Object.values(body.job_shape.execution.connectors)).toEqual([{ref: {uid: 'mail'}}]);
    expect(body.config_override).toEqual({phases: false});
  });

  it('distinguishes no connectors from using defaults', () => {
    const {component, automationsServiceMock} = createComponent();
    component.ngOnInit();
    component.openEditor(scheduled);
    component.setConnectorIds([]);
    component.saveEditor();
    expect(automationsServiceMock.update.mock.calls[0][1].job_shape.execution.connectors).toEqual({});
  });

  it('switches a worker to on demand but keeps the wake check scheduled', () => {
    const {component, automationsServiceMock} = createComponent();
    component.ngOnInit();
    component.openEditor({...scheduled, officer_role: 'wake'});
    component.updateEditor('triggerType', 'manual');
    expect(component.editor()?.triggerType).toBe('cron');
    component.openEditor({...scheduled, officer_role: 'worker'});
    component.updateEditor('triggerType', 'manual');
    component.saveEditor();
    const patch = automationsServiceMock.update.mock.calls[0][1];
    expect(patch.trigger_type).toBe('manual');
    expect(patch).not.toHaveProperty('cron_expr');
  });
});
