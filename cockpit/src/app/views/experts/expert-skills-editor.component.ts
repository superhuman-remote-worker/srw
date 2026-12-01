import {Component, computed, inject, input, output, signal} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';
import {ApiService} from '../../core/services/api.service';
import type {Skill} from '../../core/models/api.model';
import {AppButtonComponent} from '../../ui/button';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppIconComponent} from '../../ui/icon';
import {AppIconButtonComponent} from '../../ui/icon-button';
import {AppInputComponent} from '../../ui/input';
import {AppMultiSelectComponent, type MultiSelectOption} from '../../ui/multi-select';
import {AppRadioComponent, AppRadioGroupComponent} from '../../ui/radio-group';
import {AppSelectComponent} from '../../ui/select';
import {AppSwitchComponent} from '../../ui/switch';
import {AppTextareaComponent} from '../../ui/textarea';
import {isBundledSkill} from '../skills/skills-list.component';
import {
  hasSkillMd,
  NEW_SKILL_TEMPLATE,
  recordToFiles,
  type SkillFile,
  skillNameFromFiles,
} from '../skills/skill-editor.util';
import {SkillFilesEditorComponent} from '../skills/skill-files-editor.component';
import {parseExtra} from './subagents-editor.component';

/**
 * The expert config's top-level `skills` key (vault
 * features/expert_skills.md, D1): absent = the default list, `[]` = no
 * skills, a list = exactly those skills.
 */
export type SkillsChoice = 'default' | 'none' | 'list';

/** Where an entry's skill comes from: `$ref`, `inline` or `file`. */
export type SkillEntryKind = 'srw' | 'inline' | 'file';

export const TRIGGER_STRATEGIC = 'phase_start:strategic';
export const TRIGGER_TACTICAL = 'phase_start:tactical';
/** The "Loads" value for `before_tool:<tool>`; the tool is its own field. */
export const LOADS_BEFORE_TOOL = 'before_tool';
const BEFORE_TOOL_PREFIX = 'before_tool:';

/** A tool name in a `before_tool:` trigger (`_TOOL_NAME_RE` on the server). */
export const TOOL_NAME_PATTERN = /^[a-z][a-z0-9_]*$/;

/** The binding fields the "other keys" flap carries. Without a trigger the
 *  server refuses them ("a binding needs a trigger"). */
const FLAP_BINDING_KEYS = ['phases', 'read_scope', 'max_read_age_turns'] as const;
const SOURCE_KEYS = ['$ref', 'inline', 'file'] as const;
const SOURCE_KEY_OF: Record<SkillEntryKind, (typeof SOURCE_KEYS)[number]> = {srw: '$ref', inline: 'inline', file: 'file'};

/** One entry of the `skills` list as stored. Files are a LIST of
 *  `{path, content}`, never a `{path: content}` map (the save's raw-body scan
 *  would read map keys as config keys). */
export interface ExpertSkillEntry {
  $ref?: string;
  inline?: {files: SkillFile[]};
  file?: string;
  trigger?: string;
  enforce?: boolean;
  [key: string]: unknown;
}

/** What the section saves: no key (the default list) or the list itself. */
export type ExpertSkillsValue = {present: false} | {present: true; value: ExpertSkillEntry[]};

/** Editor state for one entry. */
export interface SkillEntryDraft {
  /** Stable identity for `@for`. */
  key: number;
  kind: SkillEntryKind;
  /** Skill in SRW: a bundled skill's name, a DB skill's id (or a name). */
  ref: string;
  /** Written here: the skill's files, SKILL.md first. */
  files: SkillFile[];
  /** From a file: the folder next to the installed expert (read-only). */
  file: string;
  /** '' (the agent chooses), a phase_start trigger, `before_tool`, or a
   *  trigger the form has no words for, kept as written. */
  loads: string;
  /** The tool of a `before_tool` trigger. */
  tool: string;
  enforce: boolean;
  /** The stored entry said `enforce`: written back on any trigger. A new
   *  `before_tool` entry always writes it (true unless switched off). */
  hadEnforce: boolean;
  /** JSON of every other entry key (phases, read_scope, max_read_age_turns,
   *  anything unknown), kept verbatim so a hand-written entry round-trips. */
  extraText: string;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** Skill names SRW keeps for itself (`RESERVED_SYSTEM_SKILL_NAMES` in
 *  `shared/runtime/core/skill_resolution.py`): the session App Guide has its
 *  own reader, and the server refuses it in an expert's list. */
const RESERVED_SKILL_NAMES: ReadonlySet<string> = new Set(['app-guide']);

/** The `$ref` spelling of a skill in SRW: bundled by name, a DB skill by id
 *  (a name would resolve to the person's own skill of that name first). */
export function skillRefSpelling(s: Skill): string {
  return isBundledSkill(s) ? s.name : s.id;
}

/** An inline skill's files from the stored shape. A `{path: content}` map
 *  (the wrong shape, hand-written) is read too and saved back as a list. */
function inlineFiles(inline: unknown): SkillFile[] {
  const files = isPlainObject(inline) ? inline['files'] : undefined;
  if (Array.isArray(files)) {
    return files
      .filter(isPlainObject)
      .map((f) => ({path: String(f['path'] ?? ''), content: String(f['content'] ?? '')}));
  }
  if (isPlainObject(files)) {
    return recordToFiles(
      Object.fromEntries(Object.entries(files).map(([path, content]) => [path, String(content ?? '')])),
    );
  }
  return [];
}

/** Split a stored entry into the editor's draft fields (pure). */
export function skillDraftFromEntry(raw: unknown, key: number): SkillEntryDraft {
  // A bare string is read as a `$ref` (the server refuses it as written).
  const entry: Record<string, unknown> = isPlainObject(raw) ? raw : typeof raw === 'string' ? {$ref: raw} : {};
  const source = SOURCE_KEYS.find((k) => k in entry) ?? '$ref';
  const kind: SkillEntryKind = source === 'inline' ? 'inline' : source === 'file' ? 'file' : 'srw';

  const rawTrigger = entry['trigger'];
  const trigger = typeof rawTrigger === 'string' ? rawTrigger.trim() : '';
  let loads = trigger;
  let tool = '';
  if (trigger.startsWith(BEFORE_TOOL_PREFIX)) {
    loads = LOADS_BEFORE_TOOL;
    tool = trigger.slice(BEFORE_TOOL_PREFIX.length);
  }
  const rawEnforce = entry['enforce'];
  const hadEnforce = typeof rawEnforce === 'boolean';

  const extra: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(entry)) {
    if (k === source) continue;
    if (k === 'trigger' && typeof rawTrigger === 'string') continue;
    if (k === 'enforce' && hadEnforce) continue;
    extra[k] = v;
  }

  return {
    key,
    kind,
    ref: kind === 'srw' && typeof entry['$ref'] === 'string' ? entry['$ref'] : '',
    files: kind === 'inline' ? inlineFiles(entry['inline']) : [],
    file: kind === 'file' && typeof entry['file'] === 'string' ? entry['file'] : '',
    loads,
    tool,
    enforce: hadEnforce ? (rawEnforce as boolean) : true,
    hadEnforce,
    extraText: Object.keys(extra).length ? JSON.stringify(extra, null, 2) : '',
  };
}

/** The trigger a draft writes, '' for none. */
export function draftTrigger(draft: SkillEntryDraft): string {
  if (draft.loads === LOADS_BEFORE_TOOL) return `${BEFORE_TOOL_PREFIX}${draft.tool.trim()}`;
  return draft.loads.trim();
}

/**
 * Rebuild the stored entry from a draft (pure). `extra` is the parsed "other
 * keys" object. The structured fields win over a key of the same name typed
 * there; another source key typed there is kept (the editor flags it, and the
 * server would refuse it).
 */
export function skillEntryFromDraft(draft: SkillEntryDraft, extra: Record<string, unknown>): ExpertSkillEntry {
  const out: ExpertSkillEntry = {};
  if (draft.kind === 'srw') out.$ref = draft.ref.trim();
  else if (draft.kind === 'inline') out.inline = {files: draft.files.map((f) => ({path: f.path, content: f.content}))};
  else out.file = draft.file;

  const trigger = draftTrigger(draft);
  if (trigger) {
    out.trigger = trigger;
    if (draft.loads === LOADS_BEFORE_TOOL || draft.hadEnforce) out.enforce = draft.enforce;
  }
  for (const [k, v] of Object.entries(extra)) {
    if (k === 'trigger' || k === 'enforce' || k in out) continue;
    out[k] = v;
  }
  return out;
}

/**
 * The skills an expert gets (`skills` in its config): the default list, none,
 * or only the listed ones. Each listed skill is one in SRW (`$ref`), one
 * written here (`inline`), or a folder next to an installed expert (`file`,
 * shown read-only and kept as it is), and loads when the agent chooses it or
 * at a set moment (`trigger`).
 *
 * Shaped like the subagents editor: the host calls `prefill()` once the
 * fragment loads and `getValue()` at save; the drafts live here in between.
 */
@Component({
  selector: 'app-expert-skills-editor',
  standalone: true,
  imports: [
    TranslocoPipe,
    AppButtonComponent,
    AppFormFieldComponent,
    AppIconComponent,
    AppIconButtonComponent,
    AppInputComponent,
    AppMultiSelectComponent,
    AppRadioComponent,
    AppRadioGroupComponent,
    AppSelectComponent,
    AppSwitchComponent,
    AppTextareaComponent,
    SkillFilesEditorComponent,
  ],
  template: `
    <div class="skills-editor">
      <app-radio-group
        class="choice"
        orientation="vertical"
        [value]="choice()"
        [disabled]="disabled()"
        [attr.aria-label]="'experts.editor.sections.skills.title' | transloco"
        (valueChange)="setChoice($event)"
      >
        <app-radio value="default">
          <span class="choice-text">
            <span class="choice-label">{{ 'experts.editor.sections.skills.choiceDefault' | transloco }}</span>
            <span class="choice-hint">{{ 'experts.editor.sections.skills.choiceDefaultHint' | transloco }}</span>
          </span>
        </app-radio>
        <app-radio value="none">
          <span class="choice-text">
            <span class="choice-label">{{ 'experts.editor.sections.skills.choiceNone' | transloco }}</span>
            <span class="choice-hint">{{ 'experts.editor.sections.skills.choiceNoneHint' | transloco }}</span>
          </span>
        </app-radio>
        <app-radio value="list">
          <span class="choice-text">
            <span class="choice-label">{{ 'experts.editor.sections.skills.choiceList' | transloco }}</span>
            <span class="choice-hint">{{ 'experts.editor.sections.skills.choiceListHint' | transloco }}</span>
          </span>
        </app-radio>
      </app-radio-group>

      @if (choice() === 'list') {
        <div class="list">
          @if (entries().length === 0) {
            <p class="empty">{{ 'experts.editor.sections.skills.empty' | transloco }}</p>
          }

          @for (draft of entries(); track draft.key) {
            <div class="entry" [class.invalid]="issuesFor(draft.key).length > 0" [class.open]="isOpen(draft.key)">
              <div class="entry-bar">
                <button
                  type="button"
                  class="entry-toggle"
                  [attr.aria-expanded]="isOpen(draft.key)"
                  [attr.aria-controls]="'skill-entry-' + draft.key"
                  (click)="toggle(draft.key)"
                >
                  <app-icon size="sm" class="entry-chevron">expand_more</app-icon>
                  <span class="entry-name" [class.unnamed]="!entryLabel(draft)">
                    {{ entryLabel(draft) || ('experts.editor.sections.skills.unnamed' | transloco) }}
                  </span>
                  <span class="entry-meta">
                    {{ kindShortKey(draft.kind) | transloco }} ·
                    {{ loadsShortKey(draft) | transloco: {tool: draft.tool.trim() || '…', trigger: draft.loads} }}
                  </span>
                  @if (issuesFor(draft.key).length > 0) {
                    <app-icon size="sm" class="entry-warn" [attr.aria-label]="'experts.editor.sections.skills.needsAttention' | transloco">error</app-icon>
                  }
                </button>
                @if (!disabled()) {
                  <app-icon-button
                    class="remove"
                    variant="danger"
                    size="sm"
                    [ariaLabel]="'experts.editor.sections.skills.remove' | transloco"
                    [tooltip]="'experts.editor.sections.skills.remove' | transloco"
                    (clicked)="remove(draft.key)"
                  >
                    <app-icon size="sm">delete</app-icon>
                  </app-icon-button>
                }
              </div>

              <div class="entry-body" [id]="'skill-entry-' + draft.key" [hidden]="!isOpen(draft.key)">
                <div class="entry-head">
                  <app-form-field [label]="'experts.editor.sections.skills.kind' | transloco">
                    <app-select
                      [value]="draft.kind"
                      [disabled]="isLocked(draft)"
                      (valueChange)="setKind(draft.key, $event)"
                    >
                      <option value="srw">{{ 'experts.editor.sections.skills.kindSrw' | transloco }}</option>
                      <option value="inline">{{ 'experts.editor.sections.skills.kindInline' | transloco }}</option>
                      @if (draft.kind === 'file') {
                        <option value="file">{{ 'experts.editor.sections.skills.kindFile' | transloco }}</option>
                      }
                    </app-select>
                  </app-form-field>
                  <app-form-field class="grow" [label]="'experts.editor.sections.skills.loads' | transloco">
                    <app-select [value]="draft.loads" [disabled]="isLocked(draft)" (valueChange)="setLoads(draft.key, $event)">
                      <option value="">{{ 'experts.editor.sections.skills.loadsChoose' | transloco }}</option>
                      @if (mode() === 'job' || draft.loads === strategic) {
                        <option [value]="strategic">
                          {{ 'experts.editor.sections.skills.loadsStrategic' | transloco }}{{ mode() === 'job' ? '' : ' · ' + ('experts.editor.sections.skills.jobsOnly' | transloco) }}
                        </option>
                      }
                      @if (mode() === 'job' || draft.loads === tactical) {
                        <option [value]="tactical">
                          {{ 'experts.editor.sections.skills.loadsTactical' | transloco }}{{ mode() === 'job' ? '' : ' · ' + ('experts.editor.sections.skills.jobsOnly' | transloco) }}
                        </option>
                      }
                      <option [value]="beforeTool">{{ 'experts.editor.sections.skills.loadsBeforeTool' | transloco }}</option>
                      @if (isUnknownTrigger(draft.loads)) {
                        <!-- A trigger the form has no words for still round-trips. -->
                        <option [value]="draft.loads">{{ draft.loads }}</option>
                      }
                    </app-select>
                  </app-form-field>
                </div>

                @switch (draft.kind) {
                  @case ('srw') {
                    <app-form-field
                      [label]="'experts.editor.sections.skills.skill' | transloco"
                      [required]="true"
                      [hint]="'experts.editor.sections.skills.skillHint' | transloco"
                    >
                      <app-select [value]="draft.ref" [disabled]="disabled()" (valueChange)="patch(draft.key, {ref: $event ?? ''})">
                        <option value="">
                          {{ (skillsLoading() ? 'experts.editor.sections.skills.skillLoading' : 'experts.editor.sections.skills.skillNone') | transloco }}
                        </option>
                        @if (draft.ref && !isKnownRef(draft.ref)) {
                          <!-- A hand-written $ref (or a skill the list does not
                               carry, such as a hidden bundled one) stays selectable. -->
                          <option [value]="draft.ref">{{ draft.ref }}</option>
                        }
                        @for (group of skillGroups(); track group.source) {
                          <optgroup [label]="('experts.editor.sections.skills.group.' + group.source) | transloco">
                            @for (opt of group.options; track opt.value) {
                              <option [value]="opt.value">{{ opt.label }}</option>
                            }
                          </optgroup>
                        }
                      </app-select>
                    </app-form-field>
                  }
                  @case ('inline') {
                    <app-form-field
                      [label]="'experts.editor.sections.skills.files' | transloco"
                      [hint]="'experts.editor.sections.skills.filesHint' | transloco"
                    >
                      <app-skill-files-editor
                        [files]="draft.files"
                        [rows]="12"
                        [compact]="true"
                        [disabled]="disabled()"
                        (filesChange)="patch(draft.key, {files: $event})"
                      />
                    </app-form-field>
                  }
                  @case ('file') {
                    <div class="from-file">
                      <app-icon size="sm">folder</app-icon>
                      <span>{{ 'experts.editor.sections.skills.fromFile' | transloco: {path: draft.file} }}</span>
                    </div>
                    <p class="hint">{{ 'experts.editor.sections.skills.fromFileHint' | transloco }}</p>
                  }
                }

                @if (draft.loads === beforeTool) {
                  <div class="tool-row">
                    <app-form-field
                      class="grow"
                      [label]="'experts.editor.sections.skills.tool' | transloco"
                      [required]="true"
                      [hint]="'experts.editor.sections.skills.toolHint' | transloco"
                    >
                      <app-input
                        class="mono"
                        [value]="draft.tool"
                        [disabled]="isLocked(draft)"
                        placeholder="job_complete"
                        (valueChange)="patch(draft.key, {tool: $event})"
                      />
                    </app-form-field>
                    <app-switch
                      size="sm"
                      [checked]="draft.enforce"
                      [disabled]="isLocked(draft)"
                      (changed)="patch(draft.key, {enforce: $event})"
                    >{{ 'experts.editor.sections.skills.enforce' | transloco }}</app-switch>
                  </div>
                }

                <app-form-field
                  [label]="'experts.editor.sections.skills.extra' | transloco"
                  [hint]="'experts.editor.sections.skills.extraHint' | transloco"
                >
                  <app-textarea
                    class="mono"
                    [value]="draft.extraText"
                    [rows]="3"
                    [disabled]="isLocked(draft)"
                    placeholder='{ "phases": ["tactical"], "read_scope": "phase" }'
                    (valueChange)="patch(draft.key, {extraText: $event})"
                  />
                </app-form-field>

                @for (issue of issuesFor(draft.key); track issue) {
                  <p class="issue" role="alert">{{ issue | transloco }}</p>
                }
              </div>
            </div>
          }

          @if (!disabled()) {
            <div class="list-foot">
              <div class="picker">
                <app-multi-select
                  class="grow"
                  [options]="pickerOptions()"
                  [selected]="picked()"
                  [label]="'experts.editor.sections.skills.pick' | transloco"
                  [filterPlaceholder]="'experts.editor.sections.skills.pickFilter' | transloco"
                  [maxSummaryItems]="3"
                  (selectionChange)="picked.set($event)"
                />
                <app-button variant="secondary" size="sm" [disabled]="picked().length === 0" (clicked)="addPicked()">
                  <app-icon size="sm">add</app-icon>
                  {{ 'experts.editor.sections.skills.addPicked' | transloco: {n: picked().length} }}
                </app-button>
              </div>
              <app-button class="write" variant="secondary" size="sm" (clicked)="addInline()">
                <app-icon size="sm">edit_note</app-icon>
                {{ 'experts.editor.sections.skills.writeHere' | transloco }}
              </app-button>
            </div>
          }
        </div>
      }
    </div>
  `,
  styles: [
    `
      :host {
        display: block;
      }
      .skills-editor {
        display: flex;
        flex-direction: column;
        gap: 1rem;
      }
      /* The radio's content box is a row; the label and its hint stack. */
      .choice-text {
        display: flex;
        flex-direction: column;
        gap: 0.125rem;
      }
      .choice-label {
        font-weight: 500;
      }
      .choice-hint {
        color: var(--text-muted);
        font-size: 0.8125rem;
        line-height: 1.4;
      }
      .list {
        display: flex;
        flex-direction: column;
        gap: 0.75rem;
      }
      .empty,
      .hint {
        margin: 0;
        color: var(--text-muted);
        font-size: 0.8125rem;
        line-height: 1.5;
      }
      .entry {
        border: 1px solid var(--border-color);
        border-radius: var(--radius-control);
        background: var(--surface-0);
      }
      .entry.invalid {
        border-color: var(--danger);
      }
      .entry-bar {
        display: flex;
        align-items: center;
        gap: 0.25rem;
        padding-right: 0.375rem;
      }
      .entry-toggle {
        flex: 1;
        min-width: 0;
        display: flex;
        align-items: center;
        gap: 0.5rem;
        padding: 0.625rem 0.5rem 0.625rem 0.625rem;
        border: 0;
        background: none;
        color: var(--text-primary);
        font: inherit;
        text-align: left;
        cursor: pointer;
        border-radius: var(--radius-control);
      }
      .entry-toggle:hover {
        background: var(--hover);
      }
      .entry-toggle:focus-visible {
        outline: 2px solid var(--accent-color);
        outline-offset: -2px;
      }
      .entry-chevron {
        flex-shrink: 0;
        color: var(--text-muted);
        transition: transform 0.15s ease;
      }
      .entry.open .entry-chevron {
        transform: rotate(180deg);
      }
      .entry-name {
        flex-shrink: 0;
        max-width: 50%;
        overflow: hidden;
        text-overflow: ellipsis;
        white-space: nowrap;
        font-family: var(--font-mono, monospace);
        font-size: 0.85rem;
        font-weight: 600;
      }
      .entry-name.unnamed {
        font-family: inherit;
        font-weight: 400;
        color: var(--text-muted);
      }
      .entry-meta {
        min-width: 0;
        overflow: hidden;
        text-overflow: ellipsis;
        white-space: nowrap;
        color: var(--text-muted);
        font-size: 0.8125rem;
      }
      .entry-warn {
        flex-shrink: 0;
        margin-left: auto;
        color: var(--danger);
      }
      .entry-body {
        display: flex;
        flex-direction: column;
        gap: 0.75rem;
        padding: 0.75rem;
        border-top: 1px solid var(--border-hairline);
      }
      .entry-body[hidden] {
        display: none;
      }
      @media (prefers-reduced-motion: reduce) {
        .entry-chevron {
          transition: none;
        }
      }
      .entry-head,
      .tool-row,
      .picker {
        display: flex;
        gap: 0.75rem;
        align-items: flex-start;
        flex-wrap: wrap;
      }
      .entry-head > app-form-field {
        flex: 0 1 200px;
      }
      .entry-head > .grow,
      .tool-row > .grow,
      .picker > .grow {
        flex: 1 1 240px;
      }
      .tool-row app-switch {
        margin-top: 1.75rem;
      }
      .picker {
        align-items: center;
      }
      .from-file {
        display: flex;
        align-items: center;
        gap: 0.5rem;
        font-family: var(--font-mono, monospace);
        font-size: 0.85rem;
      }
      .mono {
        font-family: var(--font-mono, monospace);
      }
      .issue {
        margin: 0;
        font-size: 0.8rem;
        color: var(--danger);
      }
      .list-foot {
        display: flex;
        flex-direction: column;
        gap: 0.75rem;
      }
      .list-foot .write {
        align-self: flex-start;
      }
      @media (max-width: 640px) {
        .tool-row app-switch {
          margin-top: 0;
        }
      }
    `,
  ],
})
export class ExpertSkillsEditorComponent {
  private readonly api = inject(ApiService);

  /** Job experts may bind a skill to the start of a phase; sessions have none. */
  readonly mode = input<'job' | 'session'>('job');
  readonly disabled = input(false);

  readonly settingsChange = output<void>();

  readonly strategic = TRIGGER_STRATEGIC;
  readonly tactical = TRIGGER_TACTICAL;
  readonly beforeTool = LOADS_BEFORE_TOOL;

  readonly choice = signal<SkillsChoice>('default');
  readonly entries = signal<SkillEntryDraft[]>([]);
  /** Draft keys whose fields are showing; a stored list loads collapsed. */
  private readonly opened = signal<ReadonlySet<number>>(new Set());
  private nextKey = 1;

  // --- skills in SRW ----------------------------------------------------------
  readonly skills = signal<Skill[]>([]);
  readonly skillsLoading = signal(false);
  private skillsRequested = false;
  /** The "Add skills" picker's ticked refs, added on the button. */
  readonly picked = signal<string[]>([]);

  /** The picker and the per-entry select, grouped by where the skill lives. */
  readonly skillGroups = computed(() => {
    const groups: {source: 'bundled' | 'user' | 'global'; options: MultiSelectOption[]}[] = [
      {source: 'user', options: []},
      {source: 'global', options: []},
      {source: 'bundled', options: []},
    ];
    for (const s of this.skills()) {
      if (RESERVED_SKILL_NAMES.has(s.name)) continue;
      const source = isBundledSkill(s) ? 'bundled' : s.source === 'global' ? 'global' : 'user';
      groups.find((g) => g.source === source)!.options.push({value: skillRefSpelling(s), label: this.skillLabel(s)});
    }
    return groups.filter((g) => g.options.length > 0);
  });

  /** Skills the list does not offer yet (a skill already offered to the
   *  agent may be listed again only to load at a set moment). */
  readonly pickerOptions = computed<MultiSelectOption[]>(() => {
    const offered = new Set(
      this.entries()
        .filter((d) => d.kind === 'srw' && !draftTrigger(d))
        .map((d) => d.ref.trim()),
    );
    return this.skillGroups()
      .flatMap((g) => g.options)
      .filter((o) => !offered.has(o.value));
  });

  /** Per-entry validation: i18n keys, keyed by draft key. Mirrors the
   *  server's `validate_skills_declaration` where the client can tell. */
  readonly issues = computed(() => {
    const out = new Map<number, string[]>();
    if (this.choice() !== 'list') return out;
    const seen = new Set<string>();
    for (const d of this.entries()) {
      const list: string[] = [];
      if (d.kind === 'srw' && !d.ref.trim()) list.push('experts.editor.sections.skills.refRequired');
      if (d.kind === 'inline') {
        if (!hasSkillMd(d.files)) list.push('experts.editor.sections.skills.inlineNeedsSkillMd');
        else if (!skillNameFromFiles(d.files)) list.push('experts.editor.sections.skills.inlineNameMissing');
      }
      if (d.loads === LOADS_BEFORE_TOOL && !TOOL_NAME_PATTERN.test(d.tool.trim())) {
        list.push('experts.editor.sections.skills.toolInvalid');
      }
      const extra = parseExtra(d.extraText);
      if (extra.error === 'invalid') list.push('experts.editor.sections.skills.extraInvalid');
      if (extra.error === 'notObject') list.push('experts.editor.sections.skills.extraNotObject');
      if (extra.value) {
        const own = SOURCE_KEY_OF[d.kind];
        if (SOURCE_KEYS.some((k) => k !== own && k in extra.value!)) {
          list.push('experts.editor.sections.skills.extraSource');
        }
        if (!draftTrigger(d) && FLAP_BINDING_KEYS.some((k) => k in extra.value!)) {
          list.push('experts.editor.sections.skills.bindingNeedsTrigger');
        }
      }
      // One skill once, unless the repeat is a `$ref` that loads at a set moment.
      const name = this.entryName(d);
      if (name) {
        if (!seen.has(name)) seen.add(name);
        else if (d.kind !== 'srw') list.push('experts.editor.sections.skills.duplicateName');
        else if (!draftTrigger(d)) list.push('experts.editor.sections.skills.duplicateRepeat');
      }
      if (list.length) out.set(d.key, list);
    }
    return out;
  });

  readonly hasErrors = computed(() => this.issues().size > 0);

  /** The listed skills' names, for the section's summary line. */
  readonly names = computed(() =>
    this.entries()
      .map((d) => this.entryLabel(d))
      .filter((n) => !!n),
  );

  issuesFor(key: number): string[] {
    return this.issues().get(key) ?? [];
  }

  /** An entry with a problem is always open: its message is inside. */
  isOpen(key: number): boolean {
    return this.opened().has(key) || this.issues().has(key);
  }

  toggle(key: number): void {
    this.opened.update((set) => {
      const next = new Set(set);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    });
  }

  /** A file entry is shown, never edited: it is saved exactly as loaded
   *  (it can still be removed). */
  isLocked(d: SkillEntryDraft): boolean {
    return this.disabled() || d.kind === 'file';
  }

  isKnownRef(ref: string): boolean {
    return this.skills().some((s) => skillRefSpelling(s) === ref);
  }

  isUnknownTrigger(loads: string): boolean {
    return !!loads && loads !== TRIGGER_STRATEGIC && loads !== TRIGGER_TACTICAL && loads !== LOADS_BEFORE_TOOL;
  }

  kindShortKey(kind: SkillEntryKind): string {
    return `experts.editor.sections.skills.kindShort.${kind}`;
  }

  /** The "Loads" choice in a few words, for the entry's one-line summary
   *  (params: `tool`, `trigger`). */
  loadsShortKey(d: SkillEntryDraft): string {
    const base = 'experts.editor.sections.skills.loadsShort.';
    if (!d.loads) return `${base}choose`;
    if (d.loads === LOADS_BEFORE_TOOL) return `${base}beforeTool`;
    if (d.loads === TRIGGER_STRATEGIC) return `${base}strategic`;
    if (d.loads === TRIGGER_TACTICAL) return `${base}tactical`;
    return `${base}other`;
  }

  /** The skill in SRW a `$ref` names: by its spelling (a bundled name, a DB
   *  id), else a DB skill of that name. */
  private knownSkill(ref: string): Skill | undefined {
    const skills = this.skills();
    return skills.find((s) => skillRefSpelling(s) === ref) ?? skills.find((s) => s.name === ref);
  }

  /** The skill's name, for the duplicate check: its SRW name (an id resolved
   *  through the list), the name in an inline SKILL.md. A file entry's name
   *  is only known on the server. */
  entryName(d: SkillEntryDraft): string {
    if (d.kind === 'srw') {
      const ref = d.ref.trim();
      return this.knownSkill(ref)?.name ?? ref;
    }
    if (d.kind === 'inline') return skillNameFromFiles(d.files) ?? '';
    return '';
  }

  /** What an entry's line shows. */
  entryLabel(d: SkillEntryDraft): string {
    if (d.kind === 'srw') {
      const ref = d.ref.trim();
      const known = this.knownSkill(ref);
      return known?.display_name || known?.name || ref;
    }
    if (d.kind === 'inline') return skillNameFromFiles(d.files) ?? '';
    return d.file;
  }

  private skillLabel(s: Skill): string {
    return s.display_name && s.display_name !== s.name ? `${s.display_name} · ${s.name}` : s.name;
  }

  /**
   * Seed the section from a stored fragment.
   *
   * `skills` is the fragment's `skills` value (`undefined` when the key is
   * absent). `legacyToolsSkillsOff` is true when the fragment switches skills
   * off the old way (`tools.skills: []` and no `skills` key): that reads as
   * "No skills", and the save writes it as `skills: []`. `null` and the word
   * `none` are "No skills" too (the server's per-layer reading); a value that
   * is not a list is read the way the server resolves it: no skills.
   */
  prefill(skills: unknown, legacyToolsSkillsOff: boolean): void {
    this.opened.set(new Set());
    this.picked.set([]);
    if (skills === undefined) {
      this.entries.set([]);
      this.choice.set(legacyToolsSkillsOff ? 'none' : 'default');
      return;
    }
    if (!Array.isArray(skills) || skills.length === 0) {
      this.entries.set([]);
      this.choice.set('none');
      return;
    }
    this.entries.set(skills.map((entry) => skillDraftFromEntry(entry, this.nextKey++)));
    this.choice.set('list');
    this.ensureSkillsLoaded();
  }

  /** The `skills` key as the section describes it. "Only these skills" with
   *  nothing listed is the empty list, the same as "No skills". */
  getValue(): ExpertSkillsValue {
    switch (this.choice()) {
      case 'default':
        return {present: false};
      case 'none':
        return {present: true, value: []};
      default:
        return {
          present: true,
          value: this.entries().map((d) => skillEntryFromDraft(d, parseExtra(d.extraText).value ?? {})),
        };
    }
  }

  setChoice(value: SkillsChoice | string | null): void {
    const next: SkillsChoice = value === 'none' || value === 'list' ? value : 'default';
    if (next === this.choice()) return;
    this.choice.set(next);
    if (next === 'list') this.ensureSkillsLoaded();
    this.settingsChange.emit();
  }

  /** Add the picked skills, each offered to the agent. */
  addPicked(): void {
    const refs = this.picked();
    if (!refs.length) return;
    this.entries.update((list) => [
      ...list,
      ...refs.map((ref) => skillDraftFromEntry({$ref: ref}, this.nextKey++)),
    ]);
    this.picked.set([]);
    this.settingsChange.emit();
  }

  /** A new skill written here, opened and seeded with the skill template. */
  addInline(): void {
    const key = this.nextKey++;
    this.opened.update((set) => new Set(set).add(key));
    this.entries.update((list) => [
      ...list,
      skillDraftFromEntry({inline: {files: [{path: 'SKILL.md', content: NEW_SKILL_TEMPLATE}]}}, key),
    ]);
    this.settingsChange.emit();
  }

  remove(key: number): void {
    this.entries.update((list) => list.filter((d) => d.key !== key));
    this.settingsChange.emit();
  }

  patch(key: number, changes: Partial<SkillEntryDraft>): void {
    this.entries.update((list) => list.map((d) => (d.key === key && d.kind !== 'file' ? {...d, ...changes} : d)));
    this.settingsChange.emit();
  }

  /** Switch an entry between a skill in SRW and one written here. A file
   *  entry is read-only; a new inline skill starts from the template. */
  setKind(key: number, value: string | null): void {
    const draft = this.entries().find((d) => d.key === key);
    if (!draft || draft.kind === 'file') return;
    const kind: SkillEntryKind = value === 'inline' ? 'inline' : 'srw';
    if (kind === draft.kind) return;
    const files = kind === 'inline' && draft.files.length === 0
      ? [{path: 'SKILL.md', content: NEW_SKILL_TEMPLATE}]
      : draft.files;
    this.patch(key, {kind, files});
    if (kind === 'srw') this.ensureSkillsLoaded();
  }

  setLoads(key: number, value: string | null): void {
    this.patch(key, {loads: value ?? ''});
  }

  private ensureSkillsLoaded(): void {
    if (this.skillsRequested) return;
    this.skillsRequested = true;
    this.skillsLoading.set(true);
    this.api.getSkills().subscribe((rows) => {
      this.skills.set(rows ?? []);
      this.skillsLoading.set(false);
    });
  }
}
