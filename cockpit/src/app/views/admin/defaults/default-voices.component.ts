import {ChangeDetectionStrategy, Component, OnInit, computed, inject, signal} from '@angular/core';
import {RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {forkJoin, map} from 'rxjs';
import {BackupLine, DefaultVoiceChoice, DefaultVoices, Voice, VoiceLive, isGptLive} from '../../../core/models/voice.model';
import {AdminModelsService, catalogErrorDetail} from '../../../core/services/admin-models.service';
import {AdminProvidersService, HelmManagedDefault} from '../../../core/services/admin-providers.service';
import {ApiService} from '../../../core/services/api.service';
import {AppBadgeComponent, BadgeTone} from '../../../ui/badge';
import {AppButtonComponent} from '../../../ui/button';
import {AppFormFieldComponent} from '../../../ui/form-field';
import {HelmManagedBadgeComponent} from '../../../ui/helm-managed-badge/helm-managed-badge.component';
import {AppSelectComponent} from '../../../ui/select';
import {VoiceQuickCheckComponent} from '../../voice-pipelines/voice-quick-check.component';

export const DEFAULT_VOICE_KINDS = ['live_voice', 'live_voice_fallback'] as const;
export type DefaultVoiceKind = (typeof DEFAULT_VOICE_KINDS)[number];

interface VoiceOption {
  value: string;
  label: string;
}

/** What the backup can do comes last: what it cannot is what an admin must see. */
const HELPS: readonly {helps: BackupLine['helps']; tone: BadgeTone}[] = [
  {helps: 'never', tone: 'danger'},
  {helps: 'start', tone: 'warning'},
  {helps: 'always', tone: 'success'},
];

/**
 * The voice of the installation and its backup (Admin → Defaults): an installed
 * voice, GPT-Live, or one that somebody put together and that is shared with
 * everybody. Says which lines the backup can help and why not the others.
 */
@Component({
  selector: 'app-default-voices',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [RouterLink, TranslocoPipe, AppBadgeComponent, AppButtonComponent, AppFormFieldComponent, AppSelectComponent, HelmManagedBadgeComponent,
    VoiceQuickCheckComponent],
  template: `
    @if (failed()) {
      <p class="note" role="alert">
        {{ 'admin.providers.defaults.voices.failed' | transloco }}
        <app-button variant="secondary" size="sm" (clicked)="read()">{{ 'voicePipelines.own.retry' | transloco }}</app-button>
      </p>
    }
    @for (kind of kinds; track kind) {
      <div class="voice" [attr.data-testid]="kind">
        <app-form-field [forId]="'srw-default-' + kind" [label]="'admin.providers.defaults.kind.' + kind | transloco"
          [hint]="'admin.providers.defaults.voices.hint.' + kind | transloco" [error]="refused()[kind] ?? ''">
          @if (helmFor(kind); as helm) { <app-helm-managed-badge [managed]="helm.managed_by_helm" [drift]="helm.helm_drift" /> }
          <app-select #select [inputId]="'srw-default-' + kind" [value]="value(kind)" [invalid]="!!refused()[kind]" [disabled]="!voices()"
            (changed)="choose(kind, $event ?? '', select)">
            <option value="">{{ 'admin.providers.defaults.none' | transloco }}</option>
            @if (unlisted(kind); as gone) { <option [value]="gone.value">{{ 'admin.providers.defaults.voices.cannot' | transloco: {name: gone.label} }}</option> }
            @for (group of groups(); track group.name) {
              <optgroup [label]="'admin.providers.defaults.voices.group.' + group.name | transloco">
                @for (option of group.options; track option.value) {
                  <option [value]="option.value" [disabled]="group.name === 'private'">{{ option.label }}</option>
                }
              </optgroup>
            }
          </app-select>
        </app-form-field>
        @if (voices()?.[kind]?.problem; as problem) {
          <p class="note bad" role="status">{{ 'admin.providers.defaults.voices.problem' | transloco: {problem} }}</p>
        }
        @for (check of checks()[kind]; track check.key) {
          <app-voice-quick-check role="group" [attr.aria-label]="'admin.providers.defaults.kind.' + kind | transloco" [live]="check.live" [brief]="true" />
        }
        @if (kind === 'live_voice') {
          @if (voices()?.backup_helped_7_days; as talks) {
            <p class="note" role="status" data-testid="backup-helped">{{ 'admin.providers.defaults.voices.helped' | transloco: {talks} }}</p>
          }
        } @else if (voices()?.live_voice_fallback; as backup) {
          @if (same()) { <p class="note" role="status" data-testid="same-voice">{{ 'admin.providers.defaults.voices.same' | transloco }}</p> }
          <p class="duty">{{ 'admin.providers.defaults.voices.duty' | transloco }}</p>
          <section class="lines" [attr.aria-labelledby]="linesId">
            <h4 [id]="linesId">{{ 'admin.providers.defaults.voices.lines.title' | transloco }}</h4>
            @for (group of lines(); track $index) {
              <div class="line" [attr.data-helps]="group.helps">
                <app-badge [tone]="group.tone" size="xs">{{ 'admin.providers.defaults.voices.lines.' + group.helps | transloco }}</app-badge>
                <span class="names">{{ group.names.join(', ') }}</span>
                @if (group.problem || group.helps === 'start') {
                  <span class="why">{{ group.problem || ('admin.providers.defaults.voices.lines.startWhy' | transloco) }}</span>
                }
              </div>
            } @empty {
              <p class="none">{{ 'admin.providers.defaults.voices.lines.' + (backup.problem ? 'nowhere' : 'none') | transloco }}</p>
            }
          </section>
        }
      </div>
    }
    @if (unshared().length) {
      <details class="private">
        <summary>{{ 'admin.providers.defaults.voices.private.title' | transloco: {n: unshared().length} }}</summary>
        <p>{{ 'admin.providers.defaults.voices.private.how' | transloco }}</p>
        <ul>
          @for (voice of unshared(); track voice.id) {
            <li>
              @if (voice.manifest_uid) { <a [routerLink]="['/voice-pipelines', voice.manifest_uid]">{{ voice.display_name }}</a> }
              @else { {{ voice.display_name }} }
            </li>
          }
        </ul>
      </details>
    }
  `,
  styles: [`
    :host { display: flex; flex-direction: column; gap: 12px; }
    .voice { display: flex; flex-direction: column; gap: 0.5rem; min-width: 0; }
    p, h4, ul { margin: 0; }
    .note { padding: 0.5rem 0.75rem; border-radius: var(--radius-control); background: var(--warning-tint); font-size: 0.875rem; overflow-wrap: anywhere; }
    .bad { background: var(--danger-tint); }
    .duty, .none, .why { color: var(--text-secondary); font-size: 0.8125rem; }
    .lines { display: flex; flex-direction: column; gap: 0.5rem; padding: 0.75rem; border: 1px solid var(--border-hairline); border-radius: var(--radius-control); }
    h4 { font-size: 0.875rem; }
    .line { display: flex; flex-wrap: wrap; align-items: baseline; gap: 0.15rem 0.5rem; font-size: 0.875rem; overflow-wrap: anywhere; }
    .names { flex: 1 1 12rem; min-width: 0; }
    .why { flex-basis: 100%; }
    .private { font-size: 0.875rem; }
    .private summary { cursor: pointer; }
    .private p { margin: 0.35rem 0; color: var(--text-secondary); }
    .private ul { padding-left: 1.25rem; }
    .private li { overflow-wrap: anywhere; }
    .private a { color: var(--accent-color); }
  `],
})
export class DefaultVoicesComponent implements OnInit {
  private readonly admin = inject(AdminProvidersService);
  private readonly api = inject(ApiService);
  private readonly catalog = inject(AdminModelsService);
  private readonly transloco = inject(TranslocoService);

  protected readonly kinds = DEFAULT_VOICE_KINDS;
  protected readonly linesId = 'srw-default-voices-lines';
  /** What is set; null until it is read. */
  readonly voices = signal<DefaultVoices | null>(null);
  private readonly stored = signal<readonly Voice[]>([]);
  /** What the stored voices in the two rows are made of, by their id. */
  private readonly lives = signal<Readonly<Record<string, VoiceLive | null>>>({});
  private readonly unread = signal({voices: false, stored: false, lives: false});
  readonly failed = computed(() => Object.values(this.unread()).includes(true));
  readonly refused = signal<Partial<Record<DefaultVoiceKind, string>>>({});

  readonly unshared = computed(() => this.stored().filter((voice) => !voice.is_global));
  /** Every voice, each under what it is. Empty groups are left out. */
  readonly groups = computed(() => {
    const models = this.catalog.models()
      .filter(({enabled, access, capabilities}) => enabled && access !== 'restricted' && (capabilities ?? []).includes('live_voice'))
      .map(({model_id, display_label}) => ({id: model_id, value: `model:${model_id}`, label: display_label || model_id}));
    const own = (voices: readonly Voice[]): VoiceOption[] => voices.map(({id, display_name}) => ({value: `expert:${id}`, label: display_name}));
    const groups: {name: 'shared' | 'installed' | 'gptLive' | 'private'; options: VoiceOption[]}[] = [
      {name: 'shared', options: own(this.stored().filter((voice) => voice.is_global))},
      {name: 'installed', options: models.filter(({id}) => !isGptLive(id))},
      {name: 'gptLive', options: models.filter(({id}) => isGptLive(id))},
      {name: 'private', options: own(this.unshared())},
    ];
    return groups.filter(({options}) => options.length);
  });
  /** The lines the backup can help and those it cannot, with one reason in one place. */
  readonly lines = computed(() => {
    const lines = this.voices()?.live_voice_fallback?.lines ?? [];
    return HELPS.flatMap(({helps, tone}) => {
      const reasons = new Map<string | null, string[]>();
      for (const line of lines) if (line.helps === helps) reasons.set(line.problem, [...reasons.get(line.problem) ?? [], line.name]);
      return [...reasons].map(([problem, names]) => ({helps, tone, problem, names}));
    });
  });

  /** The voice of each row that can be checked, in a list of one: another voice there gets a check of its own, and the old one stops. */
  protected readonly checks = computed(() => {
    const check = (kind: DefaultVoiceKind) => {
      const {expert, model, problem} = this.voices()?.[kind] ?? {};
      const live: VoiceLive | null | undefined = problem ? null : expert ? this.lives()[expert] : model ? {engine: {model}} : null;
      return live ? [{key: JSON.stringify(live), live}] : [];
    };
    return {live_voice: check('live_voice'), live_voice_fallback: check('live_voice_fallback')};
  });
  protected readonly same = computed(() => this.value('live_voice') === this.value('live_voice_fallback'));

  ngOnInit(): void {
    this.read();
  }

  protected read(): void {
    this.load();
    this.api.listVoices().subscribe({
      next: (voices) => {
        this.stored.set([...voices].sort((a, b) => a.display_name.localeCompare(b.display_name)));
        this.unread.update((unread) => ({...unread, stored: false}));
      },
      error: () => this.unread.update((unread) => ({...unread, stored: true})),
    });
  }

  private load(): void {
    this.admin.getDefaultVoices().subscribe({
      next: (voices) => {
        this.voices.set(voices);
        this.unread.update((unread) => ({...unread, voices: false}));
        this.loadLives(voices);
      },
      error: () => this.unread.update((unread) => ({...unread, voices: true})),
    });
  }

  /** The list of the voices has their models, not the text that goes with them. */
  private loadLives({live_voice, live_voice_fallback}: DefaultVoices): void {
    const ids = [...new Set([live_voice?.expert, live_voice_fallback?.expert].filter((id) => !!id))] as string[];
    if (!ids.length) return this.unread.update((unread) => ({...unread, lives: false}));
    forkJoin(ids.map((id) => this.api.getVoiceDetails(id).pipe(map(({live}) => [id, live] as const)))).subscribe({
      next: (lives) => {
        this.lives.set(Object.fromEntries(lives));
        this.unread.update((unread) => ({...unread, lives: false}));
      },
      error: () => this.unread.update((unread) => ({...unread, lives: true})),
    });
  }

  protected helmFor(kind: DefaultVoiceKind): HelmManagedDefault | null {
    return this.admin.helmManaged()?.defaults?.[kind] ?? null;
  }

  protected value(kind: DefaultVoiceKind): string {
    const {expert, model} = this.voices()?.[kind] ?? {};
    return expert ? `expert:${expert}` : model ? `model:${model}` : '';
  }

  /** What is set but not offered: a select without it would show "None". */
  protected unlisted(kind: DefaultVoiceKind): VoiceOption | null {
    const value = this.value(kind);
    if (!value || this.groups().some(({name, options}) => name !== 'private' && options.some((option) => option.value === value))) return null;
    return {value, label: this.voices()![kind]!.name ?? value.slice(value.indexOf(':') + 1)};
  }

  /** `select`: a change that was cancelled or refused goes back to what is set. */
  choose(kind: DefaultVoiceKind, value: string, select?: {value: {set(v: string): void}}): void {
    const back = () => select?.value.set(this.value(kind));
    if (this.helmFor(kind)?.managed_by_helm && !confirm(this.transloco.translate('admin.helm.confirmOverride'))) return back();
    this.refused.update(({[kind]: _, ...others}) => others);
    const [what, id] = [value.slice(0, value.indexOf(':')), value.slice(value.indexOf(':') + 1)];
    const choice: DefaultVoiceChoice = what === 'expert' ? {expert: id} : {model: id};
    this.admin.setDefault(kind, choice).subscribe({
      next: () => this.load(),
      error: (error: unknown) => {
        back();
        const reason = catalogErrorDetail(error, this.transloco.translate('admin.providers.defaults.saveFailed'));
        this.refused.update((refused) => ({...refused, [kind]: reason}));
      },
    });
  }
}
