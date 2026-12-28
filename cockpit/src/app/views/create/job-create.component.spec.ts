import { afterEach, describe, expect, it, vi } from 'vitest';
import { signal } from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { ActivatedRoute, Router, convertToParamMap } from '@angular/router';
import { of, Subject, throwError } from 'rxjs';
import { Expert, JobCreateRequest, Project, Thread } from '../../core/models/api.model';
import { SESSION_TOOL_GROUPS_TIMEOUT_MS, SessionToolGroupsResponse } from '../../core/services/api.service';
import { WorkspaceChoice } from '../../core/models/workspace-template.model';
import { ApiService } from '../../core/services/api.service';
import { CapabilitiesService } from '../../core/services/capabilities.service';
import { ErrorMessageService } from '../../core/services/error-message.service';
import { ModelService } from '../../core/services/model.service';
import { ScheduledJobsService } from '../../core/services/scheduled-jobs.service';
import { SettingsService } from '../../core/services/settings.service';
import { SessionListService } from '../../core/services/session-list.service';
import { UserService } from '../../core/services/user.service';
import { JobArtifactService } from '../../core/services/job-artifact.service';
import { ViewportService } from '../../core/services/viewport.service';
import { JobCreateComponent } from './job-create.component';

/**
 * Unit tests for JobCreateComponent.
 *
 * The first block covers pure form/validation helpers. The block at the bottom
 * mounts the real component through TestBed with its template overridden away —
 * the same shape session-create's spec uses, and the only shape available here,
 * since this environment's JIT compiler cannot see initializer-based inputs
 * (`input()`, `model()`) and so cannot render templates that bind them.
 */

// Extract utility functions from component for testing
function parseContextJson(contextJson: string): { context: Record<string, unknown> | undefined; error: string | null } {
  if (!contextJson.trim()) {
    return { context: undefined, error: null };
  }
  try {
    const parsed = JSON.parse(contextJson);
    return { context: parsed, error: null };
  } catch {
    return { context: undefined, error: 'Invalid JSON format' };
  }
}

function buildJobRequest(formData: JobCreateRequest, contextJson: string): { request: JobCreateRequest | null; error: string | null } {
  if (!formData.description) {
    return { request: null, error: 'Description is required' };
  }

  // Parse context JSON if provided
  const { context, error } = parseContextJson(contextJson);
  if (error) {
    return { request: null, error };
  }

  // Build request with only non-empty fields
  const request: JobCreateRequest = {
    description: formData.description,
  };

  if (formData.document_path?.trim()) {
    request.document_path = formData.document_path.trim();
  }
  if (formData.document_dir?.trim()) {
    request.document_dir = formData.document_dir.trim();
  }
  if (formData.config_name?.trim()) {
    request.config_name = formData.config_name.trim();
  }
  if (context) {
    request.context = context;
  }
  if (formData.instructions?.trim()) {
    request.instructions = formData.instructions.trim();
  }

  return { request, error: null };
}

describe('JobCreateComponent utilities', () => {
  describe('parseContextJson', () => {
    it('should parse valid JSON object', () => {
      const { context, error } = parseContextJson('{"key": "value", "count": 5}');

      expect(error).toBeNull();
      expect(context).toEqual({ key: 'value', count: 5 });
    });

    it('should return undefined for empty string', () => {
      const { context, error } = parseContextJson('');

      expect(error).toBeNull();
      expect(context).toBeUndefined();
    });

    it('should return undefined for whitespace-only string', () => {
      const { context, error } = parseContextJson('   ');

      expect(error).toBeNull();
      expect(context).toBeUndefined();
    });

    it('should return error for invalid JSON', () => {
      const { context, error } = parseContextJson('invalid json');

      expect(error).toBe('Invalid JSON format');
      expect(context).toBeUndefined();
    });

    it('should parse JSON array', () => {
      const { context, error } = parseContextJson('[1, 2, 3]');

      expect(error).toBeNull();
      expect(context).toEqual([1, 2, 3]);
    });

    it('should parse nested JSON object', () => {
      const { context, error } = parseContextJson('{"nested": {"key": "value"}}');

      expect(error).toBeNull();
      expect(context).toEqual({ nested: { key: 'value' } });
    });
  });

  describe('buildJobRequest', () => {
    it('should return error when description is empty', () => {
      const formData: JobCreateRequest = { description: '' };

      const { request, error } = buildJobRequest(formData, '');

      expect(request).toBeNull();
      expect(error).toBe('Description is required');
    });

    it('should build request with description only', () => {
      const formData: JobCreateRequest = { description: 'Extract requirements' };

      const { request, error } = buildJobRequest(formData, '');

      expect(error).toBeNull();
      expect(request).toEqual({ description: 'Extract requirements' });
    });

    it('should build request with all optional fields', () => {
      const formData: JobCreateRequest = {
        description: 'Test prompt',
        document_path: '/path/to/doc.pdf',
        document_dir: '/path/to/docs/',
        config_name: 'creator',
        instructions: 'Additional instructions',
      };

      const { request, error } = buildJobRequest(formData, '{"key": "value"}');

      expect(error).toBeNull();
      expect(request).toEqual({
        description: 'Test prompt',
        document_path: '/path/to/doc.pdf',
        document_dir: '/path/to/docs/',
        config_name: 'creator',
        context: { key: 'value' },
        instructions: 'Additional instructions',
      });
    });

    it('should return error for invalid JSON context', () => {
      const formData: JobCreateRequest = { description: 'Test' };

      const { request, error } = buildJobRequest(formData, 'invalid');

      expect(request).toBeNull();
      expect(error).toBe('Invalid JSON format');
    });

    it('should trim whitespace from optional fields', () => {
      const formData: JobCreateRequest = {
        description: 'Test prompt',
        document_path: '  /path/to/doc.pdf  ',
        config_name: '  creator  ',
        instructions: '  Some instructions  ',
      };

      const { request, error } = buildJobRequest(formData, '');

      expect(error).toBeNull();
      expect(request?.document_path).toBe('/path/to/doc.pdf');
      expect(request?.config_name).toBe('creator');
      expect(request?.instructions).toBe('Some instructions');
    });

    it('should not include empty optional fields', () => {
      const formData: JobCreateRequest = {
        description: 'Test prompt',
        document_path: '   ', // Only whitespace
        config_name: '',
      };

      const { request, error } = buildJobRequest(formData, '');

      expect(error).toBeNull();
      expect(request).toEqual({ description: 'Test prompt' });
      expect(request?.document_path).toBeUndefined();
      expect(request?.config_name).toBeUndefined();
    });
  });

  describe('form validation', () => {
    it('should require description field', () => {
      const formData: JobCreateRequest = { description: '' };
      const { error } = buildJobRequest(formData, '');

      expect(error).toBe('Description is required');
    });

    it('should accept description with only whitespace as valid (validation not trimming description)', () => {
      const formData: JobCreateRequest = { description: '   ' };
      const { request, error } = buildJobRequest(formData, '');

      // Note: The actual component might want to trim this, but we're testing current behavior
      expect(error).toBeNull();
      expect(request?.description).toBe('   ');
    });
  });

  describe('form reset', () => {
    it('should produce empty form data structure', () => {
      const emptyFormData: JobCreateRequest = {
        description: '',
        document_path: undefined,
        document_dir: undefined,
        config_name: undefined,
        context: undefined,
        instructions: undefined,
      };

      expect(emptyFormData.description).toBe('');
      expect(emptyFormData.document_path).toBeUndefined();
      expect(emptyFormData.document_dir).toBeUndefined();
      expect(emptyFormData.config_name).toBeUndefined();
      expect(emptyFormData.context).toBeUndefined();
      expect(emptyFormData.instructions).toBeUndefined();
    });
  });
});

/**
 * Project picker behaviour, mounted with the template overridden away (the
 * house pattern for this component family — see session-create's spec, and the
 * note there about JIT and signal inputs).
 */
describe('JobCreateComponent project picker', () => {
  function setup(queryProject: string | null, deepLinked: Project | null = null, sessions: Partial<Thread>[] = []) {
    const errors = {translate: vi.fn((_e: unknown, k?: string) => k ?? '')};
    const api = {
      getProjects: vi
        .fn()
        .mockImplementation((_userId?: string, status?: string[]) =>
          of(status?.[0] === 'archived' ? [] : [ACTIVE_PROJECT]),
        ),
      // What `?project=` resolves to when the active list does not have it.
      getProject: vi.fn().mockReturnValue(of(deepLinked)),
      getEligibleDatasources: vi.fn().mockReturnValue(of([])),
      getExpertDefaults: vi.fn().mockReturnValue(of(null)),
      getExperts: vi.fn().mockReturnValue(of([])),
      getExpertDetail: vi.fn().mockReturnValue(of(null)),
      getExpertTemplate: vi.fn().mockReturnValue(of(null)),
      previewToolGroups: vi.fn().mockReturnValue(of(null)),
      listWorkspaceTemplates: vi.fn().mockReturnValue(of({resources: []})),
      getProjectWorkspaceDefaults: vi.fn().mockReturnValue(of(null)),
      createJob: vi.fn().mockReturnValue(of({id: 'job-1'})),
    };
    const router = {navigate: vi.fn().mockResolvedValue(true)};
    const models = {load: vi.fn()};
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({
      providers: [
        {provide: ApiService, useValue: api},
        {
          provide: ActivatedRoute,
          useValue: {
            snapshot: {queryParamMap: convertToParamMap(queryProject ? {project: queryProject} : {})},
          },
        },
        {provide: Router, useValue: router},
        {provide: UserService, useValue: {currentUserId: signal('user-1'), currentUser: signal(null)}},
        {provide: SessionListService, useValue: {readOwn: () => of(sessions)}},
        {provide: ErrorMessageService, useValue: errors},
        {provide: ScheduledJobsService, useValue: {plan: vi.fn()}},
        {provide: SettingsService, useValue: {timezone: () => 'Europe/Berlin'}},
        {provide: ModelService, useValue: models},
        {provide: ViewportService, useValue: {isMobile: signal(false)}},
        {
          provide: CapabilitiesService,
          useValue: {
            datasourceScopeAutoAttachAvailable: () => false,
            grants: signal(null),
          },
        },
      ],
    });
    TestBed.overrideComponent(JobCreateComponent, {set: {imports: [], template: ''}});
    const fixture = TestBed.createComponent(JobCreateComponent);
    fixture.detectChanges();
    return {fixture, component: fixture.componentInstance, api, errors, router, models};
  }

  const ACTIVE_PROJECT = {
    id: 'proj-1',
    name: 'Live Project',
    status: 'active',
    is_default: true,
    user_role: 'owner',
  } as Project;

  const ARCHIVED_PROJECT = {
    id: 'proj-archived',
    name: 'Better Resavio (pre-split archive)',
    status: 'archived',
    is_default: false,
  } as Project;

  afterEach(() => TestBed.resetTestingModule());

  it('sends no cloud storage override: the folder copy binds at its link level', () => {
    // The project folder now reaches a job as its checkout connector, at the
    // level its project link holds (main cloud slice 6).
    const {component} = setup(null);
    expect(component.buildRequest().context?.['cloud_storage_read_only']).toBeUndefined();
  });

  it("asks for a job's eligible connectors, for the selected project", () => {
    // A project's cloud folder mounts in sessions only: the job list must
    // never offer it.
    const {api} = setup(null);
    expect(api.getEligibleDatasources).toHaveBeenLastCalledWith(['proj-1'], 'job');
  });

  it('offers active projects only', () => {
    const {component, api} = setup(null);

    expect(api.getProjects).toHaveBeenCalledWith('user-1', ['active'], {selfScoped: true});
    expect(component.projects().map((p) => p.id)).toEqual(['proj-1']);
    expect(component.selectedProjectId()).toBe('proj-1');
    expect(component.selectedProjectIsArchived()).toBe(false);
  });

  it("prefers the caller's owned default over a default they are only a member of", () => {
    const {component, api} = setup(null);
    const theirs = {id: 'proj-theirs', name: 'Theirs', status: 'active', is_default: true, user_role: 'editor'} as Project;
    api.getProjects.mockReturnValue(of([theirs, ACTIVE_PROJECT]));
    component['loadProjects']('user-1');
    expect(component.selectedProjectId()).toBe('proj-1');
  });

  it('starts in the project New chat would open in: the last Session’s, then the only other one', () => {
    const hotel = {id: 'proj-hotel', name: 'Hotel Lindenhafen', status: 'active', is_default: false, user_role: 'editor'} as Project;
    const lab = {...hotel, id: 'proj-lab', name: 'Lab'} as Project;
    const {component, api} = setup(null, null, [
      {user_id: 'user-1', project_id: 'proj-hotel', last_activity: '2026-12-02T10:00:00Z'},
    ]);
    (component as unknown as {userService: {currentUser: {set(u: unknown): void}}}).userService.currentUser.set({id: 'user-1'});
    api.getProjects.mockReturnValue(of([ACTIVE_PROJECT, hotel, lab]));
    component['loadProjects']('user-1');
    expect(component.selectedProjectId()).toBe('proj-hotel');
    // Emptying the form goes back to the same one.
    component.onProjectIdChange('proj-lab');
    component.resetForm();
    expect(component.selectedProjectId()).toBe('proj-hotel');

    const first = setup(null);
    first.api.getProjects.mockReturnValue(of([ACTIVE_PROJECT, hotel]));
    first.component['loadProjects']('user-1');
    expect(first.component.selectedProjectId()).toBe('proj-hotel');
  });

  it('keeps a deep-linked archived project selected and flagged', () => {
    // Silently retargeting the job at the personal project is how work ends up
    // somewhere nobody asked for. The create is refused server-side; the form
    // says so before the user spends a description on it.
    const {component, api} = setup('proj-archived', ARCHIVED_PROJECT);

    expect(api.getProject).toHaveBeenCalledWith('proj-archived');
    expect(component.selectedProjectId()).toBe('proj-archived');
    expect(component.selectedProjectIsArchived()).toBe(true);
    expect(component.projects().map((p) => p.id)).toEqual(['proj-1', 'proj-archived']);
  });

  it('loads the models the user may use in the preselected default project, then in a picked one', () => {
    const {component, fixture, models} = setup(null);
    fixture.detectChanges();
    expect(models.load).toHaveBeenLastCalledWith('proj-1');

    component.onProjectIdChange('');
    fixture.detectChanges();
    expect(component.selectedProjectId()).toBeNull();
    expect(models.load).toHaveBeenLastCalledWith(null);
  });

  it('loads the models for a deep-linked project', () => {
    const {fixture, models} = setup('proj-archived', ARCHIVED_PROJECT);
    fixture.detectChanges();
    expect(models.load).toHaveBeenLastCalledWith('proj-archived');
  });

  it('falls back to the default project when the deep link is gone for good', () => {
    const {component} = setup('proj-deleted');

    expect(component.selectedProjectId()).toBe('proj-1');
    expect(component.selectedProjectIsArchived()).toBe(false);
  });

  it.each([
    {selection: null, expected: {}},
    {selection: {id: 'worker_base', storage_kind: 'bundled'}, expected: {}},
    {selection: {id: 'developer', storage_kind: 'bundled'}, expected: {config_name: 'developer'}},
    {selection: {id: '44444444-4444-4444-8444-444444444444', storage_kind: 'db'},
      expected: {expert_id: '44444444-4444-4444-8444-444444444444'}},
  ])('real onSubmit preserves expert aliases and explicit connector opt-out: $selection', async ({selection, expected}) => {
    const {component, api} = setup(null);
    component.formData.description = 'Create a small report';
    component.selectedExpert.set(selection as Expert | null);

    await component.onSubmit();

    expect(api.createJob).toHaveBeenCalledExactlyOnceWith({
      description: 'Create a small report', ...expected,
      datasource_ids: [], project_id: 'proj-1', user_id: 'user-1',
    });
    expect(component.isSubmitting()).toBe(false);
    expect(component.formData.description).toBe('');
  });

  it('real onSubmit retains reviewed settings and only sends changed priority', async () => {
    const {component, api} = setup(null);
    component.formData.description = 'Keep my settings';
    component.selectedPriority.set(7);
    component.agentSettings = {
      vmSizingValid: () => true,
      getOverrides: () => ({llm: {model: 'selected-model'}}),
      getInstructions: () => 'Instructions',
      getSelectedDatasourceIds: () => ['connector-1'],
      resetAll: vi.fn(),
    } as unknown as JobCreateComponent['agentSettings'];

    await component.onSubmit();

    expect(api.createJob).toHaveBeenCalledExactlyOnceWith({
      description: 'Keep my settings', config_override: {llm: {model: 'selected-model'}},
      instructions: 'Instructions', datasource_ids: ['connector-1'],
      priority: 7, project_id: 'proj-1', user_id: 'user-1',
    });
  });

  // One box: the task text is the whole brief. The form has no second
  // "opening message" field, so it never sends one.
  it('sends the task text as the description and no kickoff message', async () => {
    const {component, api} = setup(null);
    component.onDescriptionEdit('Summarise the attached contract and list the risks');

    await component.onSubmit();

    const request = api.createJob.mock.calls[0][0] as JobCreateRequest;
    expect(request.description).toBe('Summarise the attached contract and list the risks');
    expect('kickoff_message' in request).toBe(false);
  });

  it('a task of only whitespace creates nothing', async () => {
    const {component, api} = setup(null);
    component.onDescriptionEdit('   \n  ');

    await component.onSubmit();

    expect(api.createJob).not.toHaveBeenCalled();
  });

  describe('starting later', () => {
    function planned(plan = vi.fn().mockReturnValue(of({start_local: '2099-01-15T15:00:00'}))) {
      const made = setup(null);
      const {component} = made;
      TestBed.inject(ScheduledJobsService).plan = plan;
      component.formData.description = 'Check the build';
      return {...made, plan};
    }

    it("offers the next full hour in the person's zone, and goes back to now", () => {
      const {component} = planned();
      component.toggleStartLater();
      expect(component.startLater()?.timezone).toBe('Europe/Berlin');
      expect(component.startLater()?.start_at).toMatch(/^\d{4}-\d\d-\d\dT\d\d:00$/);
      component.toggleStartLater();
      expect(component.startLater()).toBeNull();
    });

    it('stores the same request instead of creating the job', async () => {
      const {component, api, plan, router} = planned();
      component.startLater.set({start_at: '2099-01-15T15:00', timezone: 'Europe/Berlin'});
      const request = component.buildRequest();
      await component.onSubmit();
      expect(api.createJob).not.toHaveBeenCalled();
      expect(plan).toHaveBeenCalledWith(request, {start_at: '2099-01-15T15:00', timezone: 'Europe/Berlin'});
      expect(router.navigate).toHaveBeenCalledWith(['/jobs']);
      expect(component.formData.description).toBe('');
    });

    it('keeps the form when the time has passed or the server refuses', async () => {
      const {component, plan} = planned(vi.fn().mockReturnValue(throwError(() => new Error('x'))));
      component.startLater.set({start_at: '2020-01-15T15:00', timezone: 'Europe/Berlin'});
      await component.onSubmit();
      expect(plan).not.toHaveBeenCalled();
      expect(component.errorMessage()).toBe('jobs.startLater.past');
      component.startLater.set({start_at: '2099-01-15T15:00', timezone: 'Europe/Berlin'});
      await component.onSubmit();
      expect(component.errorMessage()).toBe('errors.jobs.createFailed');
      expect(component.isSubmitting()).toBe(false);
      expect(component.formData.description).toBe('Check the build');
    });
  });

  describe('after the job is created', () => {
    it('returns to the job list', async () => {
      const {component, router} = setup(null);
      component.formData.description = 'Write the quarterly report';

      await component.onSubmit();

      expect(router.navigate).toHaveBeenCalledExactlyOnceWith(['/jobs']);
      expect(component.isSubmitting()).toBe(false);
    });

    it('clears the shared draft, so the next New Job form starts empty', async () => {
      // JobArtifactService is a root service: it outlives this page, and its
      // description is written back into every freshly opened form.
      const {component} = setup(null);
      const artifacts = TestBed.inject(JobArtifactService);
      component.onDescriptionEdit('Write the quarterly report');
      expect(artifacts.description()).toBe('Write the quarterly report');

      await component.onSubmit();

      expect(artifacts.description()).toBeNull();
    });

    it('stays on the form when the server refuses the job', async () => {
      const {component, api, router} = setup(null);
      api.createJob.mockReturnValue(throwError(() => ({status: 400})));
      component.formData.description = 'Write the quarterly report';

      await component.onSubmit();

      expect(router.navigate).not.toHaveBeenCalled();
      expect(component.formData.description).toBe('Write the quarterly report');
    });
  });

  // creation_ui_expert_workspace_connectors.md D2: no overrides on a baseline.
  const TEMPLATE = {
    runtimeConfig: {
      config_name: 'worker_base',
      asset_name: 'developer',
      config: {llm: {model: 'opus-5-5', reasoning_level: 'high'}, tools: {shell: ['run_command']}},
      prompts: {persona: 'You write code.', instructions: 'Ship small changes.'},
    },
    workspacePreference: {backend: 'sandbox'},
  };

  function expertSettings(options: {changed: boolean; instructionsModified?: boolean}) {
    return {
      vmSizingValid: () => true,
      hasExpertChanges: () => options.changed,
      getExpertOverrides: () => ({llm: {model: 'sonnet-5-5'}, tools: {browser: true}}),
      getTaskOverrides: () => ({autonomy: 'full'}),
      getOverrides: () => ({autonomy: 'full', llm: {model: 'sonnet-5-5'}, tools: {browser: true}}),
      getInstructions: () => 'Edited instructions',
      instructionsTab: {isModified: () => options.instructionsModified ?? false},
      getSelectedDatasourceIds: () => ['connector-1'],
      resetAll: vi.fn(),
    } as unknown as JobCreateComponent['agentSettings'];
  }

  it('a changed template is sent as a complete inline copy, settings beside it', async () => {
    const {component, api} = setup(null);
    component.formData.description = 'Fix the flaky test';
    component.selectedExpert.set({id: 'developer', storage_kind: 'bundled'} as Expert);
    component.expertTemplate.set(TEMPLATE);
    component.agentSettings = expertSettings({changed: true, instructionsModified: true});

    await component.onSubmit();

    const request = api.createJob.mock.calls.at(-1)![0];
    expect(request).not.toHaveProperty('config_name');
    expect(request).not.toHaveProperty('expert_id');
    expect(request).not.toHaveProperty('instructions');
    expect(request.expert_based_on).toBe('developer');
    expect(request.expert).toEqual({inline: {
      runtime: {adapter: 'srw/v1', config: {
        config_name: 'worker_base',
        asset_name: 'developer',
        config: {llm: {model: 'sonnet-5-5', reasoning_level: 'high'}, tools: {shell: ['run_command'], browser: true}},
        prompts: {persona: 'You write code.', instructions: 'Edited instructions'},
      }},
      workspacePreference: {backend: 'sandbox'},
    }});
    expect(request.config_override).toEqual({autonomy: 'full'});
  });

  it('an untouched template sends its selector and only the job-level settings', async () => {
    const {component, api} = setup(null);
    component.formData.description = 'Fix the flaky test';
    component.selectedExpert.set({id: 'developer', storage_kind: 'bundled'} as Expert);
    component.expertTemplate.set(TEMPLATE);
    component.agentSettings = expertSettings({changed: false});

    await component.onSubmit();

    const request = api.createJob.mock.calls.at(-1)![0];
    expect(request.config_name).toBe('developer');
    expect(request).not.toHaveProperty('expert');
    expect(request).not.toHaveProperty('instructions');
    expect(request.config_override).toEqual({autonomy: 'full'});
  });

  it('without a readable template a changed template falls back to selector + overrides', async () => {
    const {component, api} = setup(null);
    component.formData.description = 'Fix the flaky test';
    component.selectedExpert.set({id: 'developer', storage_kind: 'bundled'} as Expert);
    component.agentSettings = expertSettings({changed: true});

    await component.onSubmit();

    const request = api.createJob.mock.calls.at(-1)![0];
    expect(request.config_name).toBe('developer');
    expect(request.config_override).toEqual({autonomy: 'full', llm: {model: 'sonnet-5-5'}, tools: {browser: true}});
    expect(request.instructions).toBe('Edited instructions');
  });

  it('the manifest view shows the same request as a Job document', () => {
    const {component} = setup(null);
    component.formData.description = 'Fix the flaky test';
    component.selectedExpert.set({id: 'developer', storage_kind: 'bundled'} as Expert);
    component.expertTemplate.set(TEMPLATE);
    component.agentSettings = expertSettings({changed: true});
    component.toggleManifest();
    const yaml = component.manifestText();
    expect(yaml).toContain('kind: Job');
    expect(yaml).toContain('inline:');
    expect(yaml).toContain('adapter: srw/v1');
    expect(yaml).toContain('text: Fix the flaky test');
  });

  // Whether a job plans in phases is its Expert's setting; only the API can
  // override it per job. The form offers no choice and sends none.
  it.each([false, true])('sends no phases (template changed: %s), and its manifest prints none', async (changed) => {
    const {component, api} = setup(null);
    component.formData.description = 'Rename the heading in README.md';
    component.selectedExpert.set({id: 'developer', storage_kind: 'bundled'} as Expert);
    component.expertTemplate.set(TEMPLATE);
    component.agentSettings = expertSettings({changed});
    component.toggleManifest();
    expect(component.manifestText()).toContain('kind: Job');
    expect(component.manifestText()).not.toContain('phases');

    await component.onSubmit();

    expect(api.createJob).toHaveBeenCalledOnce();
    const request = api.createJob.mock.calls[0][0];
    expect(request).not.toHaveProperty('phases');
    expect(request.config_override ?? {}).not.toHaveProperty('phases');
  });

  // The task fields used to refresh an open manifest only through the native
  // `change` bubbling out of the settings host — the same event that lost the
  // first click on Create. They refresh it themselves now, and start no preview.
  describe('an open manifest view follows the task fields', () => {
    function openManifest() {
      const ctx = setup(null);
      ctx.component.toggleManifest();
      ctx.api.previewToolGroups.mockClear();
      return ctx;
    }

    it('a description edit refreshes it and starts no preview', () => {
      const {component, api} = openManifest();

      component.onDescriptionEdit('Write the quarterly report');

      expect(component.manifestText()).toContain('text: Write the quarterly report');
      expect(api.previewToolGroups).not.toHaveBeenCalled();
    });

    it('an emptied description reads as empty, so Create cannot send the old text', () => {
      const {component} = openManifest();
      component.onDescriptionEdit('Draft');

      component.onDescriptionEdit('');

      expect(component.formData.description).toBe('');
      expect(component.manifestText()).not.toContain('Draft');
    });

    it('a priority edit refreshes it and starts no preview', () => {
      const {component, api} = openManifest();

      component.onPriorityChange('10');

      expect(component.manifestText()).toContain('priority: 10');
      expect(api.previewToolGroups).not.toHaveBeenCalled();
    });

    it('a project change refreshes it', () => {
      const {component} = openManifest();
      expect(component.manifestText()).toContain('name: live-project');

      component.onProjectIdChange('');

      expect(component.manifestText()).not.toContain('live-project');
    });

    it('a workspace choice refreshes it', () => {
      const {component} = openManifest();
      expect(component.manifestText()).not.toContain('workspace:');

      component.onWorkspaceChoice({kind: 'none'});

      expect(component.manifestText()).toContain('workspace:');
    });
  });

  it('sends the picked template in the preview and the create, never config_override.workspace', async () => {
    const {component, api} = setup(null);
    const choice = {kind: 'ref' as const, ref: {name: 'container-minimal', scope: {kind: 'Catalog' as const, name: 'shared'}}, backend: 'sandbox' as const, label: 'container-minimal'};
    component.onWorkspaceChoice(choice);
    const previewBody = api.previewToolGroups.mock.calls.at(-1)![0];
    expect(previewBody.workspace).toEqual({template: {ref: {name: 'container-minimal', scope: {kind: 'Catalog', name: 'shared'}}}});
    expect(previewBody).not.toHaveProperty('workspace_preference');
    component.formData.description = 'Do it';
    await component.onSubmit();
    const request = api.createJob.mock.calls.at(-1)![0];
    expect(request.workspace).toEqual(previewBody.workspace);
    expect(request.config_override?.['workspace']).toBeUndefined();
  });

  it('resetForm sets the workspace choice back to Default and resets the picker', () => {
    const {component} = setup(null);
    const reset = vi.fn();
    component.picker = {reset} as unknown as JobCreateComponent['picker'];
    component.workspaceChoice.set({kind: 'none'});
    component.resetForm();
    expect(component.workspaceChoice()).toEqual({kind: 'default'});
    expect(reset).toHaveBeenCalledOnce();
  });

  describe('no-shell note', () => {
    const REF = {
      kind: 'ref' as const, ref: {name: 'container-full', scope: {kind: 'Catalog' as const, name: 'shared'}},
      backend: 'sandbox' as const, label: 'container-full',
    };
    const preview = (shell: 'on' | 'off' | 'unavailable' | null, backend = 'sandbox') => ({
      thread_id: '', source: 'resolved', tool_groups: null,
      workspace: {backend, source: 'default', binding: null},
      categories: shell ? {shell: {state: shell, reason: null, settable: true, decided_by: 'config', tools: []}} : {},
    }) as unknown as SessionToolGroupsResponse;
    const GRANTED = 'jobs.create.noShellNoteGranted';
    const NOT_GRANTED = 'jobs.create.noShellNoteNoGrant';

    function noteFor(choice: WorkspaceChoice, tp: SessionToolGroupsResponse | null, grants: Record<string, unknown> | null = null) {
      const {component} = setup(null);
      component.workspaceChoice.set(choice);
      component.toolPreview.set(tp);
      (component.capabilities as unknown as {grants: ReturnType<typeof signal>}).grants.set(grants);
      return component.noShellNoteKey();
    }

    it('is shown for a shell-less Expert and a picked container template', () => {
      expect(noteFor(REF, preview('off'))).toBe(GRANTED);
      expect(noteFor(REF, preview('unavailable'))).toBe(GRANTED);
    });

    it('is shown for a picked inline recipe and a picked VM template', () => {
      expect(noteFor({kind: 'inline', spec: {backend: 'sandbox'}}, preview('off'))).toBe(GRANTED);
      expect(noteFor({...REF, backend: 'vm'}, preview('off', 'vm'))).toBe(GRANTED);
    });

    it('is hidden for the Default choice', () => {
      expect(noteFor({kind: 'default'}, preview('off'))).toBeNull();
    });

    it('is hidden for an Expert whose preview has a shell', () => {
      expect(noteFor(REF, preview('on'))).toBeNull();
    });

    it('is hidden for the virtual tier and for none', () => {
      expect(noteFor({...REF, backend: 'virtual' as never}, preview('off', 'virtual'))).toBeNull();
      expect(noteFor({kind: 'none'}, preview('off'))).toBeNull();
    });

    // The note sits above Create. Hiding it while a preview loads moved the
    // button between mousedown and mouseup, and the click was lost.
    it('keeps its last value while the preview for a new choice or Expert is loading', () => {
      const {component} = setup(null);
      component.workspaceChoice.set(REF);
      component.toolPreview.set(preview('off'));
      expect(component.noShellNoteKey()).toBe(GRANTED);

      component.loadingWorkspacePreview.set(true);
      component.toolPreview.set(preview('on'));
      expect(component.noShellNoteKey()).toBe(GRANTED);
      component.loadingWorkspacePreview.set(false);
      expect(component.noShellNoteKey()).toBeNull();

      component.isLoadingExpertDetail.set(true);
      component.toolPreview.set(preview('off'));
      expect(component.noShellNoteKey()).toBeNull();
      component.isLoadingExpertDetail.set(false);
      expect(component.noShellNoteKey()).toBe(GRANTED);
    });

    it('is hidden when the user switched Shell off themselves', () => {
      const tp = preview('off');
      tp.categories!['shell'].decided_by = 'request';
      expect(noteFor(REF, tp)).toBeNull();
    });

    it('is hidden until a preview names the shell category', () => {
      expect(noteFor(REF, null)).toBeNull();
      expect(noteFor(REF, preview(null))).toBeNull();
    });

    it('names the administrator when the user lacks the shell_tools grant', () => {
      expect(noteFor(REF, preview('off'), {shell_tools: false})).toBe(NOT_GRANTED);
      expect(noteFor(REF, preview('off'), {shell_tools: true})).toBe(GRANTED);
    });
  });

  // create_job_first_click_swallowed_after_typing_description.md §5 Part 2:
  // Create used to be disabled while a settings check ran, so a click during
  // one was lost. It now waits for the latest answer and one render, and
  // builds the request from that answer.
  describe('a click while the settings check is in flight', () => {
    const SHELL_OFF = {
      thread_id: '', source: 'resolved', tool_groups: null,
      categories: {shell: {state: 'off', reason: null, settable: true, decided_by: 'config', tools: []}},
    } as unknown as SessionToolGroupsResponse;

    /** A form whose next tool preview is held open, and whose tools fragment
     *  says whether the preview's answer re-anchored it. */
    function withPendingPreview() {
      const ctx = setup(null);
      const preview = new Subject<SessionToolGroupsResponse | null>();
      ctx.api.previewToolGroups.mockReturnValue(preview);
      let anchored = false;
      ctx.component.agentSettings = {
        vmSizingValid: () => true,
        hasToolEdits: () => false,
        prefillFromResolvedToolset: () => { anchored = true; },
        prefillFromConfig: vi.fn(),
        getOverrides: () => ({tools: {shell: anchored ? false : true}}),
        getInstructions: () => null,
        getSelectedDatasourceIds: () => [],
        resetAll: vi.fn(),
      } as unknown as JobCreateComponent['agentSettings'];
      ctx.component.formData.description = 'Summarise the logs';
      ctx.component.onSettingsChange();
      return {...ctx, preview};
    }

    afterEach(() => vi.useRealTimers());

    it('waits for the preview and sends exactly one job, built from its answer', async () => {
      const {component, api, preview} = withPendingPreview();
      expect(component.loadingWorkspacePreview()).toBe(true);

      const first = component.onSubmit();
      // The loading state is set before any await: the second click is refused.
      expect(component.isSubmitting()).toBe(true);
      const second = component.onSubmit();
      expect(api.createJob).not.toHaveBeenCalled();

      preview.next(SHELL_OFF);
      await Promise.all([first, second]);

      expect(api.createJob).toHaveBeenCalledOnce();
      expect(api.createJob.mock.calls[0][0].config_override).toEqual({tools: {shell: false}});
      expect(component.isSubmitting()).toBe(false);
    });

    it('waits for the LATEST preview: a superseded answer does not release it', async () => {
      const {component, api, preview: superseded} = withPendingPreview();
      const latest = new Subject<SessionToolGroupsResponse | null>();
      api.previewToolGroups.mockReturnValue(latest);
      component.onSettingsChange();

      const pending = component.onSubmit();
      superseded.next(SHELL_OFF);
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(component.loadingWorkspacePreview()).toBe(true);
      expect(api.createJob).not.toHaveBeenCalled();

      latest.next(SHELL_OFF);
      await pending;
      expect(api.createJob).toHaveBeenCalledOnce();
    });

    it('waits for an Expert detail, and the preview it starts, before building', async () => {
      const {component, api, preview} = withPendingPreview();
      preview.next(null);
      const detail = new Subject<unknown>();
      api.getExpertDetail.mockReturnValue(detail);
      const next = new Subject<SessionToolGroupsResponse | null>();
      api.previewToolGroups.mockReturnValue(next);
      component.toggleExpert({id: 'developer', storage_kind: 'bundled'} as Expert);
      expect(component.isLoadingExpertDetail()).toBe(true);

      const pending = component.onSubmit();
      detail.next({id: 'developer', config: {}, instructions: null});
      await new Promise((resolve) => setTimeout(resolve, 20));
      // The detail started a preview of its own; the click still waits.
      expect(component.loadingWorkspacePreview()).toBe(true);
      expect(api.createJob).not.toHaveBeenCalled();

      next.next(SHELL_OFF);
      await pending;
      expect(api.createJob).toHaveBeenCalledOnce();
      expect(api.createJob.mock.calls[0][0]).toMatchObject({config_name: 'developer', config_override: {tools: {shell: false}}});
    });

    it('sends nothing when the form is left while it waits', async () => {
      const {fixture, component, api, preview} = withPendingPreview();

      const pending = component.onSubmit();
      fixture.destroy();
      preview.next(SHELL_OFF);
      await pending;

      expect(api.createJob).not.toHaveBeenCalled();
      expect(component.isSubmitting()).toBe(false);
    });

    it('gives up at the preview deadline with a visible reason, not a silent no-op', async () => {
      const {component, api} = withPendingPreview();
      vi.useFakeTimers();

      const pending = component.onSubmit();
      await vi.advanceTimersByTimeAsync(SESSION_TOOL_GROUPS_TIMEOUT_MS);
      await pending;

      expect(api.createJob).not.toHaveBeenCalled();
      expect(component.settingsStillLoading()).toBe(true);
      expect(component.isSubmitting()).toBe(false);
      expect(component.formData.description).toBe('Summarise the logs');
    });

    it('a click with nothing in flight still sends at once', () => {
      const {component, api} = setup(null);
      component.formData.description = 'Do it now';

      void component.onSubmit();

      expect(api.createJob).toHaveBeenCalledOnce();
    });
  });

  describe('network', () => {
    it('sends no network_tier without a choice, so the project default decides', async () => {
      const {component, api} = setup(null);
      component.formData.description = 'Do it';
      await component.onSubmit();
      expect(api.createJob.mock.calls.at(-1)![0]).not.toHaveProperty('network_tier');
    });

    it('sends the chosen network, and its manifest view shows it', async () => {
      const {component, api} = setup(null);
      component.toggleManifest();
      expect(component.manifestText()).not.toContain('network:');
      api.previewToolGroups.mockClear();

      component.onNetworkChoice('no-internet');

      // The network moves nothing the preview predicts.
      expect(api.previewToolGroups).not.toHaveBeenCalled();
      expect(component.manifestText()).toContain('network: no-internet');
      component.formData.description = 'Do it offline';
      await component.onSubmit();
      expect(api.createJob.mock.calls.at(-1)![0]).toMatchObject({network_tier: 'no-internet'});
    });

    it('back to the default sends nothing again', async () => {
      const {component, api} = setup(null);
      component.onNetworkChoice('no-internet');
      component.onNetworkChoice(null);
      component.formData.description = 'Do it';
      await component.onSubmit();
      expect(api.createJob.mock.calls.at(-1)![0]).not.toHaveProperty('network_tier');
    });

    it('resetForm sets the network back to the default', () => {
      const {component} = setup(null);
      component.picker = {reset: vi.fn()} as unknown as JobCreateComponent['picker'];
      component.onNetworkChoice('no-internet');
      component.resetForm();
      expect(component.networkTier()).toBeNull();
    });
  });

  describe('the memory', () => {
    function withPick(memory: {id: string; name: string} | null, unfinished = false) {
      const made = setup(null);
      Object.assign(made.component.agentSettings ?? (made.component.agentSettings = {
        vmSizingValid: () => true, getOverrides: () => ({}), getTaskOverrides: () => ({}), hasExpertChanges: () => false,
        getSelectedDatasourceIds: () => ['kb-1'], getInstructions: () => null,
      } as unknown as JobCreateComponent['agentSettings']), {
        getMemory: () => memory, memoryUnfinished: () => unfinished,
      });
      made.component.formData.description = 'Sort the mail';
      return made;
    }

    it('is sent by its ID, and shown by its name in the manifest', async () => {
      const {component, api} = withPick({id: 'a', name: 'Anna'});
      component.toggleManifest();
      expect(component.manifestText()).toContain('memory: Anna');
      await component.onSubmit();
      expect(api.createJob.mock.calls.at(-1)![0]).toMatchObject({memory: 'a'});
    });

    it('is not sent for nobody in particular', async () => {
      const {component, api} = withPick(null);
      await component.onSubmit();
      expect(api.createJob.mock.calls.at(-1)![0]).not.toHaveProperty('memory');
    });

    it('starts nothing while a new one is named and not made', async () => {
      const {component, api} = withPick(null, true);
      await component.onSubmit();
      expect(api.createJob).not.toHaveBeenCalled();
      expect(component.memoryUnfinished()).toBe(true);
      expect(component.isSubmitting()).toBe(false);
      component.clearError();
      expect(component.memoryUnfinished()).toBe(false);
    });
  });

  it('omits workspace entirely for the default choice', async () => {
    const {component, api} = setup(null);
    component.formData.description = 'Do it';
    await component.onSubmit();
    expect(api.createJob.mock.calls.at(-1)![0]).not.toHaveProperty('workspace');
  });

  it('does not create a job while VM sizing is invalid', async () => {
    const {component, api} = setup(null);
    component.formData.description = 'Run on a VM';
    component.agentSettings = {vmSizingValid: () => false} as JobCreateComponent['agentSettings'];

    await component.onSubmit();

    expect(api.createJob).not.toHaveBeenCalled();
    expect(component.formData.description).toBe('Run on a VM');
  });

  it('real onSubmit preserves selections and forwards the server error to translation', async () => {
    const {component, api, errors} = setup(null);
    const error = {status: 409, error: {detail: {code: 'contract_conflict', message: 'Review the contract'}}};
    api.createJob.mockReturnValue(throwError(() => error));
    component.formData.description = 'Keep this draft';
    component.selectedPriority.set(7);
    const selected = {id: 'developer', storage_kind: 'bundled'} as Expert;
    component.selectedExpert.set(selected);

    await component.onSubmit();

    expect(api.createJob).toHaveBeenCalledTimes(1);
    expect(errors.translate).toHaveBeenCalledWith(error, 'errors.jobs.createFailed');
    expect(component.formData.description).toBe('Keep this draft');
    expect(component.selectedExpert()).toBe(selected);
    expect(component.selectedPriority()).toBe(7);
    expect(component.isSubmitting()).toBe(false);
  });
});
