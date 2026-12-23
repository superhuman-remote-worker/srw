import {ChangeDetectorRef, CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {FormsModule} from '@angular/forms';
import {TestBed} from '@angular/core/testing';
import {ActivatedRoute, convertToParamMap, Router} from '@angular/router';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {of, throwError} from 'rxjs';
import {afterEach, beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import en from '../../../assets/i18n/en.json';
import {ApiService} from '../../core/services/api.service';
import {ModelGroup, ModelService} from '../../core/services/model.service';
import {AdvancedAccordionComponent} from '../agent-settings/advanced-accordion.component';
import type {InferenceReset} from '../agent-settings/inference-reset';
import {DRAFT_TOOL_PREVIEW_DEBOUNCE_MS, ExpertEditorComponent} from './expert-editor.component';
import {ExpertSkillsEditorComponent} from './expert-skills-editor.component';

// A copy of a bundled expert: export refuses it (409, installed asset), the
// source read does not. The editor used to prefill from export and stayed blank.
const SOURCE = {
  name: 'designer-interactive-copy',
  display_name: 'Design Studio (copy)',
  description: 'Interactive design collaborator',
  icon: 'palette',
  color: '#f5c2e7',
  expert_type: 'session',
  tags: ['design', 'session'],
  config: {llm: {reasoning_level: 'high'}, instruction_files: []},
  prompts: {persona: '<role>Design collaborator</role>'},
};

const api = {
  getExpertSource: vi.fn(),
  exportExpert: vi.fn(),
  updateExpert: vi.fn(),
  duplicateExpert: vi.fn(),
  getMyCapabilities: vi.fn(() => of(null)),
  getExpertDetail: vi.fn(() => of(null)),
  previewToolGroups: vi.fn((_body?: unknown) => of(null as unknown)),
  getSkills: vi.fn(() => of([])),
};
const router = {navigate: vi.fn(), getCurrentNavigation: () => null};

function create(data: Record<string, unknown> = {}, models: ModelGroup[] = []) {
  TestBed.configureTestingModule({
    imports: [
      ExpertEditorComponent,
      TranslocoTestingModule.forRoot({
        langs: {en},
        translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
        preloadLangs: true,
      }),
    ],
    providers: [
      {provide: ApiService, useValue: api},
      {provide: ModelService, useValue: {models: signal(models), loaded: signal(true), load: vi.fn(), reasoningByModel: signal({})}},
      {provide: Router, useValue: router},
      {
        provide: ActivatedRoute,
        useValue: {snapshot: {paramMap: convertToParamMap({id: 'copy-id'}), data}},
      },
    ],
  });
  TestBed.overrideComponent(ExpertEditorComponent, {
    set: {imports: [TranslocoPipe, FormsModule], schemas: [CUSTOM_ELEMENTS_SCHEMA]},
  });
  const fixture = TestBed.createComponent(ExpertEditorComponent);
  fixture.detectChanges();
  return fixture;
}

describe('ExpertEditorComponent page shell', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(() => {
    vi.clearAllMocks();
    api.getExpertSource.mockReturnValue(of(structuredClone(SOURCE)));
  });

  it('offers Cancel and Save in the header on an editable expert, and titles the page with its name', () => {
    const fixture = create();
    fixture.detectChanges();
    const el = fixture.nativeElement as HTMLElement;

    expect(fixture.componentInstance.heading()).toBe('Design Studio (copy)');
    const buttons = Array.from(el.querySelectorAll('[editorActions] app-button')).map((b) => b.textContent?.trim());
    expect(buttons).toEqual(['Cancel', 'Save']);
    expect(el.querySelector('footer')).toBeNull();
  });

  it('shows a save error in the header, which stays in view, not at the foot of the form', () => {
    const fixture = create();
    const editor = fixture.componentInstance;
    editor.form.configText = '{nope';
    editor.save();
    fixture.detectChanges();

    const alert = (fixture.nativeElement as HTMLElement).querySelector('app-editor-header [editorAlert]');
    expect(alert?.textContent).toContain('Config:');
    expect(alert?.getAttribute('role')).toBe('alert');
    expect(api.updateExpert).not.toHaveBeenCalled();
  });

  it('keeps every section mounted while it is closed, so save still reads its controls', () => {
    const fixture = create();
    fixture.detectChanges();
    const el = fixture.nativeElement as HTMLElement;

    // Seven sections, one of them open; the groups sit inside the closed ones.
    expect(el.querySelectorAll('app-expander').length).toBe(7);
    for (const tag of [
      'app-tools-group',
      'app-subagents-editor',
      'app-expert-skills-editor',
      'app-execution-group',
      'app-advanced-accordion',
    ]) {
      expect(el.querySelector(`app-expander ${tag}`), tag).not.toBeNull();
    }
  });

  it('marks expert instructions as deprecated and points to the Skills section', () => {
    api.getExpertSource.mockReturnValue(of({...structuredClone(SOURCE), expert_type: 'worker', tags: ['worker']}));
    const fixture = create();
    fixture.detectChanges();
    const editor = fixture.componentInstance;
    const note = (fixture.nativeElement as HTMLElement).querySelector('.deprecation');

    expect(note?.textContent).toContain('Deprecated');
    expect(note?.textContent).toContain('will be removed in a later release');
    expect(note?.textContent).not.toContain("Sessions don't read");
    // Not a link away to /skills any more: it opens this expert's own section.
    expect(note?.querySelector('a')).toBeNull();
    const link = note?.querySelector('button.link-button') as HTMLButtonElement;
    expect(link.textContent?.trim()).toBe('Go to Skills');
    expect(editor.skillsOpen()).toBe(false);
    link.click();
    expect(editor.skillsOpen()).toBe(true);
  });

  it('places Skills right after Subagents and before the defaults', () => {
    const fixture = create();
    fixture.detectChanges();
    const icons = Array.from((fixture.nativeElement as HTMLElement).querySelectorAll('app-expander')).map((e) =>
      e.getAttribute('icon'),
    );
    expect(icons).toEqual(['psychology', 'neurology', 'build', 'account_tree', 'auto_stories', 'tune', 'settings']);
  });

  it('shows the Tools section\'s Skills row as following the Skills section', () => {
    const fixture = create();
    fixture.detectChanges();
    const tools = (fixture.nativeElement as HTMLElement).querySelector('app-tools-group') as unknown as {
      derivedCategories: Record<string, string>;
    };
    expect(tools.derivedCategories).toEqual({skills: 'experts.editor.sections.skills.toolDerived'});
    expect(en.experts.editor.sections.skills.toolDerived).toBe('Follows the Skills section');
  });

  it('tells a session expert that sessions never read its instructions', () => {
    const fixture = create(); // SOURCE is a session expert
    fixture.detectChanges();
    const note = (fixture.nativeElement as HTMLElement).querySelector('.deprecation');

    expect(note?.textContent).toContain("Sessions don't read these instructions");
  });

  it('summarises the prompts for the closed section', () => {
    const editor = create().componentInstance;

    expect(editor.personaSummary()).toBe('Persona, 2 words');
    editor.form.instructions = 'Always write the test first.';
    editor.form.summarization = 'Keep decisions.';
    expect(editor.personaSummary()).toBe('Persona, 2 words · instructions, 5 words · own summarization prompt');
    editor.form.persona = '';
    editor.form.instructions = '';
    editor.form.summarization = '';
    expect(editor.personaSummary()).toBe('Not written yet');
  });

  it('counts the keys only the JSON field carries as settings the expert sets', () => {
    const editor = create().componentInstance;

    // SOURCE: instruction_files is not owned by a control, so it is in the JSON field.
    expect(editor.advancedSummary()).toBe('1 set by this expert');
    editor.form.configText = '';
    expect(editor.advancedSummary()).toBe('Framework defaults');
  });
});

describe('ExpertEditorComponent loading a stored expert', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(() => {
    vi.clearAllMocks();
    api.getExpertSource.mockReturnValue(of(structuredClone(SOURCE)));
  });

  it('prefills an asset-backed copy from its source, never the export', () => {
    const editor = create().componentInstance;

    expect(api.getExpertSource).toHaveBeenCalledWith('copy-id');
    expect(api.exportExpert).not.toHaveBeenCalled();
    expect(editor.form.display_name).toBe('Design Studio (copy)');
    expect(editor.form.name).toBe('designer-interactive-copy');
    expect(editor.form.expert_type).toBe('session');
    expect(editor.form.persona).toBe('<role>Design collaborator</role>');
    expect(editor.form.tags).toBe('design');
    expect(editor.form.configText).toContain('instruction_files');
    expect(editor.loadError()).toBe('');
  });

  it('says why a failed read left the form empty, and will not save it', () => {
    api.getExpertSource.mockReturnValue(throwError(() => ({error: {detail: 'Expert not found'}})));
    const fixture = create();
    fixture.detectChanges();

    expect(fixture.componentInstance.loadError()).toBe("Couldn't load this expert: Expert not found");
    expect((fixture.nativeElement as HTMLElement).querySelector('.banner.err')?.textContent).toContain(
      'Expert not found',
    );
    fixture.componentInstance.save();
    expect(api.updateExpert).not.toHaveBeenCalled();
  });

  it('the view route shows the expert read-only and duplicates to edit', () => {
    api.duplicateExpert.mockReturnValue(of({id: 'new-copy', dropped: ['shell_tools']}));
    const fixture = create({readOnly: true});
    fixture.detectChanges();
    const el = fixture.nativeElement as HTMLElement;
    const editor = fixture.componentInstance;

    // The page is titled with the expert's own name; the header's back link
    // is the way out, so the only action is the one that makes it editable.
    expect(editor.heading()).toBe('Design Studio (copy)');
    expect(el.querySelector('[editorBadges]')?.textContent).toContain('Read-only');
    expect(editor.form.persona).toBe('<role>Design collaborator</role>');
    const buttons = Array.from(el.querySelectorAll('[editorActions] app-button')).map((b) => b.textContent?.trim());
    expect(buttons).toEqual(['Duplicate to edit']);

    editor.save();
    expect(api.updateExpert).not.toHaveBeenCalled();

    editor.duplicate();
    expect(api.duplicateExpert).toHaveBeenCalledWith('copy-id');
    expect(router.navigate).toHaveBeenCalledWith(['/experts', 'new-copy', 'edit'], {
      state: {dropped: ['shell_tools'], duplicated: true},
    });
  });
});

describe('ExpertEditorComponent model picker', () => {
  const MODELS: ModelGroup[] = [{group: 'OpenAI', provider: 'openai', configured: true, models: ['gpt-a']}];

  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(() => {
    vi.clearAllMocks();
    api.getExpertSource.mockReturnValue(of(structuredClone(SOURCE)));
  });

  /** The model row's select: the first one offering the catalog's models. */
  function modelSelect(fixture: ReturnType<typeof create>): HTMLElement & {disabled?: boolean} {
    return Array.from((fixture.nativeElement as HTMLElement).querySelectorAll('app-select'))
      .find((s) => s.textContent?.includes('gpt-a'))! as HTMLElement & {disabled?: boolean};
  }

  it('shows a pinned model the user may not use as a first option "— not available to you"', () => {
    const fixture = create({}, MODELS);
    fixture.componentInstance.form.model = 'restricted-x';
    // form is a plain object: mark the view, and skip the dev-mode re-check of
    // the summary binding (it reads form too).
    fixture.componentRef.injector.get(ChangeDetectorRef).markForCheck();
    fixture.detectChanges(false);
    const options = modelSelect(fixture).querySelectorAll('option');
    expect(options[0].textContent?.trim()).toBe('restricted-x — not available to you');
    expect(options[0].value).toBe('restricted-x');
    expect(fixture.componentInstance.modelAllowed('gpt-a')).toBe(true);
  });

  it('a listed pin gets no synthetic option', () => {
    const fixture = create({}, MODELS);
    fixture.componentInstance.form.model = 'gpt-a';
    fixture.detectChanges(false);
    expect((fixture.nativeElement as HTMLElement).textContent).not.toContain('not available to you');
  });

  it('a model_selection list keeps the hint but no longer disables the select', () => {
    api.getMyCapabilities.mockReturnValue(of({grants: {model_selection: ['gpt-a']}, catalog: {}}) as never);
    const fixture = create({}, MODELS);
    fixture.detectChanges();
    const editor = fixture.componentInstance;
    expect(editor.hasModelList()).toBe(true);
    expect((fixture.nativeElement as HTMLElement).querySelector('.lock-hint')?.textContent)
      .toContain(en.grants.locked.model_selection);
    expect(modelSelect(fixture).disabled).toBe(false);
  });
});

describe('ExpertEditorComponent "Plans in phases"', () => {
  const WORKER = {
    ...SOURCE,
    name: 'reviewer',
    display_name: 'Reviewer',
    expert_type: 'worker',
    tags: ['worker'],
    config: {llm: {reasoning_level: 'high'}, instruction_files: []},
  };

  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(() => {
    vi.clearAllMocks();
    api.updateExpert.mockReturnValue(of({}));
  });

  function load(config: Record<string, unknown>, expertType = 'worker', data: Record<string, unknown> = {}) {
    api.getExpertSource.mockReturnValue(of(structuredClone({...WORKER, expert_type: expertType, config})));
    const fixture = create(data);
    fixture.detectChanges();
    const el = fixture.nativeElement as HTMLElement;
    return {
      fixture,
      editor: fixture.componentInstance,
      toggle: () => el.querySelector('[data-testid="expert-phases"]') as (HTMLElement & {checked: boolean; disabled: boolean}) | null,
      savedConfig: () => {
        fixture.componentInstance.save();
        return api.updateExpert.mock.calls.at(-1)![1].config as Record<string, unknown>;
      },
    };
  }

  it('shows the toggle off, labelled and explained, for a worker expert without the key', () => {
    const {toggle} = load(WORKER.config);
    const el = toggle();
    expect(el).not.toBeNull();
    expect(el!.checked).toBe(false);
    expect(el!.disabled).toBe(false);
    expect(el!.textContent?.trim()).toBe('Plans in phases');
    expect((el!.closest('.phases-field') as unknown as {hint: string}).hint).toBe(en.experts.editor.phasesHint);
    expect(en.experts.editor.phasesHint).toContain('Applies to jobs, not to sessions.');
  });

  it('reads phases: true as on, and keeps the key out of the JSON field', () => {
    const {editor, toggle} = load({...WORKER.config, phases: true});
    expect(editor.phases()).toBe(true);
    expect(toggle()!.checked).toBe(true);
    expect(editor.form.configText).not.toContain('phases');
    expect(editor.form.configText).toContain('instruction_files');
  });

  it('reads the server\'s "on" as on and false as off', () => {
    expect(load({phases: 'on'}).editor.phases()).toBe(true);
    TestBed.resetTestingModule();
    expect(load({phases: false}).editor.phases()).toBe(false);
  });

  it('saves no key while off for an expert that has none', () => {
    const {savedConfig} = load(WORKER.config);
    const config = savedConfig();
    expect(config).not.toHaveProperty('phases');
    expect(config['instruction_files']).toEqual([]);
  });

  it('saves phases: true when turned on, and keeps every other key', () => {
    const {editor, fixture, toggle, savedConfig} = load(WORKER.config);
    editor.phases.set(true);
    fixture.detectChanges();
    expect(toggle()!.checked).toBe(true);
    const config = savedConfig();
    expect(config['phases']).toBe(true);
    expect(config['llm']).toEqual({reasoning_level: 'high'});
    expect(config['instruction_files']).toEqual([]);
  });

  it('round-trips a stored value it was not asked to change', () => {
    expect(load({phases: true}).savedConfig()['phases']).toBe(true);
    TestBed.resetTestingModule();
    expect(load({phases: false}).savedConfig()['phases']).toBe(false);
  });

  it('turning a stored phases off writes false', () => {
    const {editor, savedConfig} = load({...WORKER.config, phases: true});
    editor.phases.set(false);
    expect(savedConfig()['phases']).toBe(false);
  });

  it('a phases key typed into the JSON field is saved', () => {
    const {editor, savedConfig} = load(WORKER.config);
    editor.form.configText = '{"instruction_files": [], "phases": true}';
    expect(savedConfig()['phases']).toBe(true);
  });

  it('names the setting in the closed section\'s summary while on', () => {
    const {editor} = load(WORKER.config);
    // The execution group is not mounted here (its children are stubs); the
    // summary reads only these from it.
    const exec = {
      autonomy: () => null, resolvedAutonomy: () => 'review', tierLabel: () => 'Sandbox',
      effectiveBackend: () => 'sandbox', scholar: () => false, resolvedScholar: () => false,
      effectiveCritic: () => false,
    };
    Object.defineProperty(editor, 'execGroup', {value: () => exec});
    expect(editor.defaultsSummary()).not.toContain(en.experts.editor.summary.phases);
    editor.phases.set(true);
    expect(editor.defaultsSummary()).toContain(` · ${en.experts.editor.summary.phases}`);
  });

  it('is disabled on the read-only view', () => {
    const {toggle} = load({phases: true}, 'worker', {readOnly: true});
    expect(toggle()!.disabled).toBe(true);
    expect(toggle()!.checked).toBe(true);
  });

  it('offers no toggle on a session expert, and keeps its stored value', () => {
    const {toggle, savedConfig} = load({...WORKER.config, phases: true}, 'session');
    expect(toggle()).toBeNull();
    expect(savedConfig()['phases']).toBe(true);
  });
});

describe('ExpertEditorComponent Skills section', () => {
  const WORKER = {
    ...SOURCE,
    name: 'reviewer',
    display_name: 'Reviewer',
    expert_type: 'worker',
    tags: ['worker'],
  };
  const INLINE_MD = '---\nname: interview-notes\ndescription: Turns transcripts into notes.\n---\nBody';

  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(() => {
    vi.clearAllMocks();
    api.updateExpert.mockReturnValue(of({}));
    api.previewToolGroups.mockImplementation(() => of(null));
  });

  /**
   * Load a stored expert, mount a REAL skills editor in place of the stubbed
   * child (signal view queries do not resolve in this pipeline), and run the
   * host's prefill the way its effect does once every child exists.
   */
  function load(config: Record<string, unknown>) {
    api.getExpertSource.mockReturnValue(of(structuredClone({...WORKER, config})));
    const fixture = create();
    fixture.detectChanges();
    const editor = fixture.componentInstance;
    const skills = TestBed.runInInjectionContext(() => new ExpertSkillsEditorComponent());
    Object.defineProperty(editor, 'skillsEditor', {value: () => skills});
    (editor as unknown as {applyPrefill(f: Record<string, unknown>): void}).applyPrefill(editor.rawFragment());
    return {
      fixture,
      editor,
      skills,
      savedConfig: () => {
        editor.save();
        return api.updateExpert.mock.calls.at(-1)![1].config as Record<string, unknown>;
      },
    };
  }

  it('Default skills saves NO skills key, removing a stored one (null would mean none)', () => {
    const {skills, savedConfig} = load({skills: [{$ref: 'code-review'}], instruction_files: []});
    expect(skills.choice()).toBe('list');
    skills.setChoice('default');
    const config = savedConfig();
    expect(config).not.toHaveProperty('skills');
    expect(config['instruction_files']).toEqual([]);
  });

  it('No skills saves skills: [] — the empty list is never stripped', () => {
    const {skills, savedConfig} = load({llm: {reasoning_level: 'high'}});
    expect(skills.choice()).toBe('default');
    skills.setChoice('none');
    expect(savedConfig()['skills']).toEqual([]);
  });

  it('a legacy tools.skills: [] reads as No skills and is saved in the new shape', () => {
    const {skills, editor, savedConfig} = load({tools: {skills: [], shell: []}});
    expect(skills.choice()).toBe('none');
    expect(editor.skillsSummary()).toBe('No skills');
    const config = savedConfig();
    expect(config['skills']).toEqual([]);
    expect(config['tools']).toEqual({shell: []});
  });

  it('never saves tools.skills (derived on the server), and drops a tools it empties', () => {
    const {savedConfig} = load({tools: {skills: ['use_skill']}, llm: {reasoning_level: 'high'}});
    const config = savedConfig();
    expect(config).not.toHaveProperty('tools');
    expect(config).not.toHaveProperty('skills');
  });

  it('saves the list: a skill in SRW, one written here, one bound before a tool', () => {
    const {skills, savedConfig} = load({llm: {reasoning_level: 'high'}});
    skills.setChoice('list');
    skills.picked.set(['code-review']);
    skills.addPicked();
    skills.addInline();
    const inline = skills.entries()[1];
    skills.patch(inline.key, {files: [{path: 'SKILL.md', content: INLINE_MD}, {path: 'references/a.md', content: 'A'}]});
    skills.picked.set(['verify-before-done']);
    skills.addPicked();
    const bound = skills.entries()[2];
    skills.setLoads(bound.key, 'before_tool');
    skills.patch(bound.key, {tool: 'job_complete'});

    expect(savedConfig()['skills']).toEqual([
      {$ref: 'code-review'},
      {
        inline: {
          files: [
            {path: 'SKILL.md', content: INLINE_MD},
            {path: 'references/a.md', content: 'A'},
          ],
        },
      },
      {$ref: 'verify-before-done', trigger: 'before_tool:job_complete', enforce: true},
    ]);
  });

  it('a skills list with errors blocks the save and opens the section', () => {
    const {skills, editor} = load({llm: {reasoning_level: 'high'}});
    skills.setChoice('list');
    skills.addInline(); // the template's name is fine …
    skills.patch(skills.entries()[0].key, {files: [{path: 'SKILL.md', content: 'no frontmatter'}]});
    editor.save();
    expect(api.updateExpert).not.toHaveBeenCalled();
    expect(editor.errorMessage()).toBe(en.experts.editor.sections.skills.invalid);
    expect(editor.skillsOpen()).toBe(true);
  });

  it('without the section mounted, a stored skills list rides along untouched', () => {
    api.getExpertSource.mockReturnValue(
      of(structuredClone({...WORKER, config: {skills: [{$ref: 'x'}], tools: {skills: []}}})),
    );
    const fixture = create();
    fixture.detectChanges();
    fixture.componentInstance.save();
    expect(api.updateExpert.mock.calls.at(-1)![1].config).toEqual({skills: [{$ref: 'x'}], tools: {skills: []}});
  });

  it('summarises the choice for the closed section', () => {
    const {skills, editor} = load({skills: [{$ref: 'a'}, {$ref: 'b'}, {$ref: 'c'}, {$ref: 'd'}, {$ref: 'e'}]});
    expect(editor.skillsSummary()).toBe('Only a, b, c, d and 1 more');
    skills.remove(skills.entries()[4].key);
    expect(editor.skillsSummary()).toBe('Only a, b, c, d');
    skills.setChoice('default');
    expect(editor.skillsSummary()).toBe('Default list');
    skills.setChoice('none');
    expect(editor.skillsSummary()).toBe('No skills');
  });

  describe('draft tool preview', () => {
    beforeEach(() => vi.useFakeTimers());
    afterEach(() => vi.useRealTimers());

    function lastPreviewOverride(): Record<string, unknown> | null {
      const body = api.previewToolGroups.mock.calls.at(-1)![0] as {config_override: Record<string, unknown> | null};
      return body.config_override;
    }

    it('re-reads the preview with the DRAFT skills once edits settle', () => {
      const {skills, editor} = load({tools: {skills: []}, llm: {reasoning_level: 'high'}});
      const before = api.previewToolGroups.mock.calls.length;

      skills.setChoice('list');
      editor.scheduleDraftToolPreview();
      skills.picked.set(['code-review']);
      skills.addPicked();
      editor.scheduleDraftToolPreview();
      vi.advanceTimersByTime(DRAFT_TOOL_PREVIEW_DEBOUNCE_MS - 1);
      expect(api.previewToolGroups.mock.calls.length).toBe(before);

      vi.advanceTimersByTime(1);
      expect(api.previewToolGroups.mock.calls.length).toBe(before + 1); // debounced: one read
      const override = lastPreviewOverride()!;
      expect(override['skills']).toEqual([{$ref: 'code-review'}]);
      expect(override).not.toHaveProperty('tools'); // the legacy switch is gone from the draft
      expect(override['llm']).toEqual({reasoning_level: 'high'});
    });

    it('does not re-read for an edit that cannot change use_skill (a skill\'s text)', () => {
      const {skills, editor} = load({llm: {reasoning_level: 'high'}});
      skills.setChoice('list');
      skills.addInline();
      editor.scheduleDraftToolPreview();
      vi.advanceTimersByTime(DRAFT_TOOL_PREVIEW_DEBOUNCE_MS);
      const after = api.previewToolGroups.mock.calls.length;

      const key = skills.entries()[0].key;
      skills.patch(key, {files: [{path: 'SKILL.md', content: '---\nname: renamed\n---\nNew body'}]});
      editor.scheduleDraftToolPreview();
      vi.advanceTimersByTime(DRAFT_TOOL_PREVIEW_DEBOUNCE_MS);
      expect(api.previewToolGroups.mock.calls.length).toBe(after);

      skills.setLoads(key, 'phase_start:strategic'); // now bound, not offered: may switch use_skill off
      editor.scheduleDraftToolPreview();
      vi.advanceTimersByTime(DRAFT_TOOL_PREVIEW_DEBOUNCE_MS);
      expect(api.previewToolGroups.mock.calls.length).toBe(after + 1);
    });

    it('skips the read while the Skills section has errors', () => {
      const {skills, editor} = load({llm: {reasoning_level: 'high'}});
      const before = api.previewToolGroups.mock.calls.length;
      skills.setChoice('list');
      skills.addInline();
      skills.patch(skills.entries()[0].key, {files: []});
      editor.scheduleDraftToolPreview();
      vi.advanceTimersByTime(DRAFT_TOOL_PREVIEW_DEBOUNCE_MS);
      expect(api.previewToolGroups.mock.calls.length).toBe(before);
    });

    it('keeps the answer on screen when a draft read fails', () => {
      const answer = {categories: {skills: {state: 'on', settable: true, reason: null, tools: ['use_skill']}}};
      const {skills, editor} = load({llm: {reasoning_level: 'high'}});
      editor.toolPreview.set(answer as never);
      api.previewToolGroups.mockImplementation(() => of(null));
      skills.setChoice('none');
      editor.scheduleDraftToolPreview();
      vi.advanceTimersByTime(DRAFT_TOOL_PREVIEW_DEBOUNCE_MS);
      expect(lastPreviewOverride()!['skills']).toEqual([]);
      expect(editor.toolPreview()).toBe(answer);
    });
  });
});

describe('ExpertEditorComponent model change', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(() => {
    vi.clearAllMocks();
    api.updateExpert.mockReturnValue(of({}));
  });

  /** A stored worker expert with the real advanced controls in place. */
  function load(llm: Record<string, unknown>) {
    api.getExpertSource.mockReturnValue(of(structuredClone({...SOURCE, expert_type: 'worker', config: {llm}})));
    const editor = create().componentInstance;
    const advanced = TestBed.runInInjectionContext(() => new AdvancedAccordionComponent());
    Object.defineProperty(editor, 'advancedGroup', {value: () => advanced});
    (editor as unknown as {applyPrefill(f: Record<string, unknown>): void}).applyPrefill(editor.rawFragment());
    const reset = (editor as unknown as {inferenceReset: InferenceReset}).inferenceReset;
    return {
      editor, advanced, reset,
      savedLlm: () => {
        editor.save();
        return (api.updateExpert.mock.calls.at(-1)![1].config as Record<string, unknown>)['llm'];
      },
    };
  }

  it("another family: the stored values are saved no more, and the editor says so", () => {
    const {editor, advanced, reset, savedLlm} = load({model: 'gpt-5.4', temperature: 0.2, top_k: 7, timeout: 30});
    expect(advanced.temperature()).toBe(0.2);
    editor.onModelChange('claude-opus-5');
    expect(advanced.temperature()).toBeNull();
    expect(reset.notice()).toEqual({count: 2, model: 'claude-opus-5'});
    expect(savedLlm()).toEqual({model: 'claude-opus-5', timeout: 30});
  });

  it('Undo saves them with the new model', () => {
    const {editor, reset, savedLlm} = load({model: 'gpt-5.4', temperature: 0.2, top_k: 7});
    editor.onModelChange('claude-opus-5');
    reset.undo();
    expect(savedLlm()).toEqual({model: 'claude-opus-5', temperature: 0.2, top_k: 7});
  });

  it('a model of the same family keeps them', () => {
    const {editor, reset, savedLlm} = load({model: 'gpt-5.4', temperature: 0.2});
    editor.onModelChange('gpt-5');
    expect(reset.notice()).toBeNull();
    expect(savedLlm()).toEqual({model: 'gpt-5', temperature: 0.2});
  });

  it('going back to the base default takes the stored model out', () => {
    const {editor, savedLlm} = load({model: 'gpt-5.4', timeout: 30});
    editor.onModelChange('');
    expect(savedLlm()).toEqual({timeout: 30});
  });
});
