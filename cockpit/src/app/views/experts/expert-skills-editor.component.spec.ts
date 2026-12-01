import {describe, expect, it, vi} from 'vitest';
import {Injector, runInInjectionContext} from '@angular/core';
import {of} from 'rxjs';
import en from '../../../assets/i18n/en.json';
import {ApiService} from '../../core/services/api.service';
import type {Skill} from '../../core/models/api.model';
import {NEW_SKILL_TEMPLATE} from '../skills/skill-editor.util';
import {
  draftTrigger,
  ExpertSkillsEditorComponent,
  LOADS_BEFORE_TOOL,
  skillDraftFromEntry,
  skillEntryFromDraft,
  skillRefSpelling,
  TRIGGER_STRATEGIC,
  TRIGGER_TACTICAL,
  type SkillEntryDraft,
} from './expert-skills-editor.component';

const DB_ID = '3f1c2a9e-0000-4000-8000-000000000001';
const GLOBAL_ID = '3f1c2a9e-0000-4000-8000-000000000002';

const mkSkill = (over: Partial<Skill>): Skill => ({
  id: 'x',
  name: 'x',
  display_name: '',
  description: '',
  icon: '',
  color: '',
  tags: [],
  ...over,
});

const SKILLS: Skill[] = [
  mkSkill({id: 'code-review', name: 'code-review', display_name: 'Code Review', source: 'bundled'}),
  mkSkill({id: 'verify-before-done', name: 'verify-before-done', display_name: 'Verify Before Done'}),
  mkSkill({id: DB_ID, name: 'my-method', display_name: 'My Method', source: 'user'}),
  mkSkill({id: GLOBAL_ID, name: 'house-style', display_name: 'House Style', source: 'global'}),
  mkSkill({id: 'app-guide', name: 'app-guide', display_name: 'App Guide', source: 'bundled'}),
];

const INLINE_MD = '---\nname: interview-notes\ndescription: Turns transcripts into notes.\n---\nBody';

function createEditor() {
  const api = {getSkills: vi.fn(() => of(SKILLS))};
  const injector = Injector.create({providers: [{provide: ApiService, useValue: api}]});
  const editor = runInInjectionContext(injector, () => new ExpertSkillsEditorComponent());
  const changes = vi.fn();
  editor.settingsChange.subscribe(changes);
  return {editor, api, changes};
}

/** An editor whose `mode` input reads `mode` (signal inputs cannot be bound
 *  in this pipeline; same workaround as the tools-group specs). */
function withMode(editor: ExpertSkillsEditorComponent, mode: 'job' | 'session') {
  Object.defineProperty(editor, 'mode', {value: () => mode});
  return editor;
}

const draft = (over: Partial<SkillEntryDraft>): SkillEntryDraft => ({
  key: 1,
  kind: 'srw',
  ref: '',
  files: [],
  file: '',
  loads: '',
  tool: '',
  enforce: true,
  hadEnforce: false,
  extraText: '',
  ...over,
});

describe('skillRefSpelling', () => {
  it('spells a bundled skill by name and a DB skill by id', () => {
    expect(skillRefSpelling(SKILLS[0])).toBe('code-review');
    expect(skillRefSpelling(SKILLS[1])).toBe('verify-before-done'); // no source = bundled
    expect(skillRefSpelling(SKILLS[2])).toBe(DB_ID);
    expect(skillRefSpelling(SKILLS[3])).toBe(GLOBAL_ID);
  });
});

describe('skillDraftFromEntry / skillEntryFromDraft', () => {
  it('a $ref offered to the agent round-trips as just the ref', () => {
    const d = skillDraftFromEntry({$ref: 'code-review'}, 3);
    expect(d).toMatchObject({key: 3, kind: 'srw', ref: 'code-review', loads: '', extraText: ''});
    expect(skillEntryFromDraft(d, {})).toEqual({$ref: 'code-review'});
  });

  it('an inline skill keeps its files as a LIST of {path, content}', () => {
    const entry = {
      inline: {
        files: [
          {path: 'SKILL.md', content: INLINE_MD},
          {path: 'references/template.md', content: 'T'},
        ],
      },
    };
    const d = skillDraftFromEntry(entry, 1);
    expect(d.kind).toBe('inline');
    expect(d.files.map((f) => f.path)).toEqual(['SKILL.md', 'references/template.md']);
    const out = skillEntryFromDraft(d, {});
    expect(out).toEqual(entry);
    expect(Array.isArray(out.inline!.files)).toBe(true);
  });

  it('a hand-written {path: content} map is read and saved back as a list, SKILL.md first', () => {
    const d = skillDraftFromEntry({inline: {files: {'references/a.md': 'A', 'SKILL.md': INLINE_MD}}}, 1);
    expect(skillEntryFromDraft(d, {}).inline!.files).toEqual([
      {path: 'SKILL.md', content: INLINE_MD},
      {path: 'references/a.md', content: 'A'},
    ]);
  });

  it('a file entry round-trips unchanged, binding included', () => {
    const entry = {file: 'skills/my-method', trigger: TRIGGER_TACTICAL, enforce: true};
    const d = skillDraftFromEntry(entry, 1);
    expect(d.kind).toBe('file');
    expect(d.file).toBe('skills/my-method');
    expect(d.loads).toBe(TRIGGER_TACTICAL);
    expect(skillEntryFromDraft(d, {})).toEqual(entry);
  });

  it('a before_tool trigger splits into Loads + tool, and writes enforce: true by default', () => {
    const d = skillDraftFromEntry({$ref: 'verify-before-done', trigger: 'before_tool:job_complete'}, 1);
    expect(d.loads).toBe(LOADS_BEFORE_TOOL);
    expect(d.tool).toBe('job_complete');
    expect(d.hadEnforce).toBe(false);
    expect(draftTrigger(d)).toBe('before_tool:job_complete');
    expect(skillEntryFromDraft(d, {})).toEqual({
      $ref: 'verify-before-done',
      trigger: 'before_tool:job_complete',
      enforce: true,
    });
  });

  it('keeps an entry\'s own enforce, false included', () => {
    const d = skillDraftFromEntry({$ref: 'v', trigger: 'before_tool:cite_web', enforce: false}, 1);
    expect(d.enforce).toBe(false);
    expect(skillEntryFromDraft(d, {})).toEqual({$ref: 'v', trigger: 'before_tool:cite_web', enforce: false});
  });

  it('phase triggers write no enforce unless the entry had one', () => {
    expect(skillEntryFromDraft(draft({ref: 'a', loads: TRIGGER_STRATEGIC}), {})).toEqual({
      $ref: 'a',
      trigger: TRIGGER_STRATEGIC,
    });
    const d = skillDraftFromEntry({$ref: 'a', trigger: TRIGGER_STRATEGIC, enforce: true}, 1);
    expect(skillEntryFromDraft(d, {})).toEqual({$ref: 'a', trigger: TRIGGER_STRATEGIC, enforce: true});
  });

  it('"When the agent chooses" writes no trigger and no enforce', () => {
    const d = skillDraftFromEntry({$ref: 'a', trigger: 'before_tool:x', enforce: true}, 1);
    expect(skillEntryFromDraft({...d, loads: ''}, {})).toEqual({$ref: 'a'});
  });

  it('phases / read_scope / max_read_age_turns and unknown keys ride in the other-keys flap', () => {
    const entry = {
      $ref: 'verify-before-done',
      trigger: 'before_tool:job_complete',
      enforce: true,
      phases: ['strategic'],
      read_scope: 'phase',
      max_read_age_turns: 20,
      note: 'kept',
    };
    const d = skillDraftFromEntry(entry, 1);
    const extra = JSON.parse(d.extraText);
    expect(extra).toEqual({phases: ['strategic'], read_scope: 'phase', max_read_age_turns: 20, note: 'kept'});
    expect(skillEntryFromDraft(d, extra)).toEqual(entry);
  });

  it('the structured fields win over the same key typed in the flap', () => {
    const out = skillEntryFromDraft(draft({ref: 'a', loads: TRIGGER_TACTICAL}), {
      $ref: 'other',
      trigger: 'phase_start:strategic',
      enforce: false,
      read_scope: 'phase',
    });
    expect(out).toEqual({$ref: 'a', trigger: TRIGGER_TACTICAL, read_scope: 'phase'});
  });

  it('a trigger the form has no words for is kept as written', () => {
    const d = skillDraftFromEntry({$ref: 'a', trigger: 'phase:planning'}, 1);
    expect(d.loads).toBe('phase:planning');
    expect(skillEntryFromDraft(d, {})).toEqual({$ref: 'a', trigger: 'phase:planning'});
  });

  it('reads a bare string as a $ref', () => {
    expect(skillDraftFromEntry('code-review', 1)).toMatchObject({kind: 'srw', ref: 'code-review'});
  });
});

describe('ExpertSkillsEditorComponent prefill / getValue', () => {
  it('an absent key is Default skills, saved as NO key', () => {
    const {editor} = createEditor();
    editor.prefill(undefined, false);
    expect(editor.choice()).toBe('default');
    expect(editor.getValue()).toEqual({present: false});
  });

  it('skills: [] is No skills, saved as the empty list', () => {
    const {editor} = createEditor();
    editor.prefill([], false);
    expect(editor.choice()).toBe('none');
    expect(editor.getValue()).toEqual({present: true, value: []});
  });

  it('null and the word none mean No skills too (the server\'s per-layer reading)', () => {
    for (const value of [null, 'none', 'None', '']) {
      const {editor} = createEditor();
      editor.prefill(value, false);
      expect(editor.choice()).toBe('none');
    }
  });

  it('the legacy tools.skills: [] with no skills key prefills No skills', () => {
    const {editor} = createEditor();
    editor.prefill(undefined, true);
    expect(editor.choice()).toBe('none');
    expect(editor.getValue()).toEqual({present: true, value: []});
  });

  it('a list is Only these skills and round-trips every kind', () => {
    const stored = [
      {$ref: 'code-review'},
      {$ref: DB_ID},
      {inline: {files: [{path: 'SKILL.md', content: INLINE_MD}]}},
      {file: 'skills/my-method'},
      {$ref: 'verify-before-done', trigger: 'before_tool:job_complete', enforce: true},
    ];
    const {editor, api} = createEditor();
    editor.prefill(structuredClone(stored), false);
    expect(editor.choice()).toBe('list');
    expect(api.getSkills).toHaveBeenCalledTimes(1);
    expect(editor.getValue()).toEqual({present: true, value: stored});
  });

  it('Only these skills with nothing listed is the empty list', () => {
    const {editor} = createEditor();
    editor.prefill(undefined, false);
    editor.setChoice('list');
    expect(editor.getValue()).toEqual({present: true, value: []});
  });

  it('switching away from the list keeps the drafts for a switch back', () => {
    const {editor, changes} = createEditor();
    editor.prefill([{$ref: 'code-review'}], false);
    editor.setChoice('default');
    expect(editor.getValue()).toEqual({present: false});
    editor.setChoice('list');
    expect(editor.getValue()).toEqual({present: true, value: [{$ref: 'code-review'}]});
    expect(changes).toHaveBeenCalledTimes(2);
  });

  it('names the listed skills for the summary: display names, inline names, file folders', () => {
    const {editor} = createEditor();
    editor.prefill(
      [
        {$ref: 'code-review'},
        {$ref: DB_ID},
        {inline: {files: [{path: 'SKILL.md', content: INLINE_MD}]}},
        {file: 'skills/my-method'},
        {$ref: 'not-in-the-list'},
      ],
      false,
    );
    expect(editor.names()).toEqual(['Code Review', 'My Method', 'interview-notes', 'skills/my-method', 'not-in-the-list']);
  });
});

describe('ExpertSkillsEditorComponent editing', () => {
  it('"Add skills" adds the picked skills, each offered to the agent, and clears the pick', () => {
    const {editor, changes} = createEditor();
    editor.prefill(undefined, false);
    editor.setChoice('list');
    editor.picked.set(['code-review', DB_ID]);
    editor.addPicked();
    expect(editor.picked()).toEqual([]);
    expect(editor.getValue()).toEqual({present: true, value: [{$ref: 'code-review'}, {$ref: DB_ID}]});
    expect(changes).toHaveBeenCalled();
  });

  it('the picker leaves out skills already offered, but not ones listed only for a trigger', () => {
    const {editor} = createEditor();
    editor.prefill([{$ref: 'code-review'}, {$ref: 'verify-before-done', trigger: 'before_tool:job_complete'}], false);
    const values = editor.pickerOptions().map((o) => o.value);
    expect(values).not.toContain('code-review');
    expect(values).toContain('verify-before-done');
    expect(values).toContain(DB_ID);
  });

  it('never offers the reserved app-guide, which the server refuses in a list', () => {
    const {editor} = createEditor();
    editor.prefill(undefined, false);
    const offered = editor.skillGroups().flatMap((g) => g.options.map((o) => o.value));
    expect(offered).not.toContain('app-guide');
    expect(editor.pickerOptions().map((o) => o.value)).not.toContain('app-guide');
  });

  it('groups the skills by where they live: yours, global, bundled', () => {
    const {editor} = createEditor();
    editor.prefill([{$ref: 'code-review'}], false);
    expect(editor.skillGroups().map((g) => g.source)).toEqual(['user', 'global', 'bundled']);
    expect(editor.skillGroups()[2].options[0]).toEqual({value: 'code-review', label: 'Code Review · code-review'});
  });

  it('"Write a skill here" adds an open inline skill seeded with the template', () => {
    const {editor} = createEditor();
    editor.prefill(undefined, false);
    editor.setChoice('list');
    editor.addInline();
    const [d] = editor.entries();
    expect(d.kind).toBe('inline');
    expect(d.files).toEqual([{path: 'SKILL.md', content: NEW_SKILL_TEMPLATE}]);
    expect(editor.isOpen(d.key)).toBe(true);
    expect(editor.hasErrors()).toBe(false); // the template names itself my-skill
  });

  it('a file entry is read-only: its fields are locked and it saves exactly as loaded', () => {
    const {editor} = createEditor();
    const entry = {file: 'skills/my-method', trigger: 'before_tool:job_complete', enforce: true, read_scope: 'phase'};
    editor.prefill([structuredClone(entry)], false);
    const [d] = editor.entries();
    expect(editor.isLocked(d)).toBe(true);
    editor.patch(d.key, {loads: '', tool: 'other', extraText: ''});
    editor.setLoads(d.key, TRIGGER_STRATEGIC);
    expect(editor.getValue()).toEqual({present: true, value: [entry]});
    editor.remove(d.key); // removing it is still the author's call
    expect(editor.getValue()).toEqual({present: true, value: []});
  });

  it('switching an SRW entry to Written here seeds the template; a file entry cannot switch', () => {
    const {editor} = createEditor();
    editor.prefill([{$ref: 'code-review'}, {file: 'skills/x'}], false);
    const [srw, file] = editor.entries();
    editor.setKind(srw.key, 'inline');
    expect(editor.entries()[0].files[0].content).toBe(NEW_SKILL_TEMPLATE);
    editor.setKind(file.key, 'srw');
    expect(editor.entries()[1].kind).toBe('file');
  });

  it('a stored list loads collapsed; remove drops an entry', () => {
    const {editor} = createEditor();
    editor.prefill([{$ref: 'code-review'}, {$ref: DB_ID}], false);
    const [a, b] = editor.entries();
    expect(editor.isOpen(a.key)).toBe(false);
    editor.toggle(a.key);
    expect(editor.isOpen(a.key)).toBe(true);
    editor.remove(b.key);
    expect(editor.getValue()).toEqual({present: true, value: [{$ref: 'code-review'}]});
  });

  it('keeps an unknown $ref selectable and labels it by the raw value', () => {
    const {editor} = createEditor();
    editor.prefill([{$ref: 'direct-task'}], false);
    expect(editor.isKnownRef('direct-task')).toBe(false);
    expect(editor.isKnownRef('code-review')).toBe(true);
    expect(editor.entryLabel(editor.entries()[0])).toBe('direct-task');
  });

  it('labels the Loads choice in a few words', () => {
    const {editor} = createEditor();
    const keys = [
      editor.loadsShortKey(draft({})),
      editor.loadsShortKey(draft({loads: TRIGGER_STRATEGIC})),
      editor.loadsShortKey(draft({loads: TRIGGER_TACTICAL})),
      editor.loadsShortKey(draft({loads: LOADS_BEFORE_TOOL, tool: 'job_complete'})),
      editor.loadsShortKey(draft({loads: 'phase:x'})),
    ];
    const short = en.experts.editor.sections.skills.loadsShort as Record<string, string>;
    for (const key of keys) {
      expect(short[key.split('.').at(-1)!]).toBeTruthy();
    }
    expect(editor.isUnknownTrigger('phase:x')).toBe(true);
    expect(editor.isUnknownTrigger(TRIGGER_STRATEGIC)).toBe(false);
  });

  it('a session expert\'s editor still round-trips a stored phase trigger', () => {
    const {editor} = createEditor();
    withMode(editor, 'session');
    editor.prefill([{$ref: 'a', trigger: TRIGGER_STRATEGIC}], false);
    expect(editor.mode()).toBe('session');
    expect(editor.getValue()).toEqual({present: true, value: [{$ref: 'a', trigger: TRIGGER_STRATEGIC}]});
  });
});

describe('ExpertSkillsEditorComponent issues', () => {
  function issuesOf(stored: unknown[]): string[][] {
    const {editor} = createEditor();
    editor.prefill(stored, false);
    return editor.entries().map((d) => editor.issuesFor(d.key).map((k) => k.split('.').at(-1)!));
  }

  it('an SRW entry needs a skill', () => {
    expect(issuesOf([{$ref: ''}])).toEqual([['refRequired']]);
  });

  it('an inline skill needs a SKILL.md with a valid name', () => {
    expect(issuesOf([{inline: {files: [{path: 'references/a.md', content: 'x'}]}}])).toEqual([['inlineNeedsSkillMd']]);
    expect(issuesOf([{inline: {files: [{path: 'SKILL.md', content: 'no frontmatter'}]}}])).toEqual([
      ['inlineNameMissing'],
    ]);
    expect(issuesOf([{inline: {files: [{path: 'SKILL.md', content: '---\nname: Bad Name\n---\n'}]}}])).toEqual([
      ['inlineNameMissing'],
    ]);
  });

  it('a before_tool trigger needs a tool name', () => {
    expect(issuesOf([{$ref: 'a', trigger: 'before_tool:'}])).toEqual([['toolInvalid']]);
    expect(issuesOf([{$ref: 'a', trigger: 'before_tool:Job-Complete'}])).toEqual([['toolInvalid']]);
    expect(issuesOf([{$ref: 'a', trigger: 'before_tool:job_complete'}])).toEqual([[]]);
  });

  it('binding fields without a trigger are refused, as the server would', () => {
    expect(issuesOf([{$ref: 'a', read_scope: 'phase'}])).toEqual([['bindingNeedsTrigger']]);
    expect(issuesOf([{$ref: 'a', trigger: TRIGGER_TACTICAL, read_scope: 'phase'}])).toEqual([[]]);
  });

  it('the flap must be a JSON object and may not name a second source', () => {
    const {editor} = createEditor();
    editor.prefill([{$ref: 'a'}], false);
    const key = editor.entries()[0].key;
    editor.patch(key, {extraText: '{nope'});
    expect(editor.issuesFor(key)).toEqual(['experts.editor.sections.skills.extraInvalid']);
    editor.patch(key, {extraText: '[1]'});
    expect(editor.issuesFor(key)).toEqual(['experts.editor.sections.skills.extraNotObject']);
    editor.patch(key, {extraText: '{"file": "skills/x"}'});
    expect(editor.issuesFor(key)).toEqual(['experts.editor.sections.skills.extraSource']);
    editor.patch(key, {extraText: '{"$ref": "a"}'}); // its own source: the field wins, no issue
    expect(editor.issuesFor(key)).toEqual([]);
  });

  it('one skill once, unless the repeat is a $ref with its own trigger', () => {
    expect(issuesOf([{$ref: 'a'}, {$ref: 'a'}])).toEqual([[], ['duplicateRepeat']]);
    expect(issuesOf([{$ref: 'a'}, {$ref: 'a', trigger: 'before_tool:job_complete'}])).toEqual([[], []]);
    const inline = {inline: {files: [{path: 'SKILL.md', content: INLINE_MD}]}};
    expect(issuesOf([inline, {$ref: 'interview-notes', trigger: 'before_tool:job_complete'}])).toEqual([[], []]);
    expect(issuesOf([{$ref: 'interview-notes'}, inline])).toEqual([[], ['duplicateName']]);
  });

  it('a DB skill named by id and by name is the same skill', () => {
    expect(issuesOf([{$ref: DB_ID}, {$ref: 'my-method'}])).toEqual([[], ['duplicateRepeat']]);
  });

  it('a problem opens its entry and blocks the save; other choices ignore the drafts', () => {
    const {editor} = createEditor();
    editor.prefill([{$ref: ''}], false);
    const key = editor.entries()[0].key;
    expect(editor.isOpen(key)).toBe(true);
    expect(editor.hasErrors()).toBe(true);
    editor.setChoice('none');
    expect(editor.hasErrors()).toBe(false);
  });

  it('every issue key has English text', () => {
    const skills = en.experts.editor.sections.skills as Record<string, unknown>;
    for (const key of [
      'refRequired',
      'inlineNeedsSkillMd',
      'inlineNameMissing',
      'toolInvalid',
      'extraInvalid',
      'extraNotObject',
      'extraSource',
      'bindingNeedsTrigger',
      'duplicateName',
      'duplicateRepeat',
    ]) {
      expect(typeof skills[key], key).toBe('string');
    }
  });
});
