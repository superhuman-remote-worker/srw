import {KeyValuePipe} from '@angular/common';
import {ChangeDetectionStrategy, Component, computed, DestroyRef, inject, input, OnChanges, output, signal} from '@angular/core';
import {RouterLink} from '@angular/router';
import {TranslocoPipe} from '@jsverse/transloco';
import {Subscription, map} from 'rxjs';
import {Base, NOTE_TYPES, NoteCard, STATUSES} from '../../core/models/knowledge.model';
import {Filters, KnowledgeService} from '../../core/services/knowledge.service';
import {stripMarkdown} from '../../core/util/strip-markdown';
import {AppButtonComponent} from '../../ui/button';
import {AppIconComponent} from '../../ui/icon';
import {AppInputComponent} from '../../ui/input';
import {AppSelectComponent} from '../../ui/select';
import {KnowledgeDatePipe} from './knowledge-date.pipe';

@Component({
  selector: 'app-knowledge-list',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [KnowledgeDatePipe, KeyValuePipe, RouterLink, TranslocoPipe, AppButtonComponent,
    AppIconComponent, AppInputComponent, AppSelectComponent],
  styleUrl: './knowledge.scss',
  styles: `
    .counts { column-gap: 1rem; }
    .filters { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: .5rem; }
    .search { flex: 1 1 10rem; }
    [aria-live]:empty { display: none; }
    .cards { gap: .5rem; }
    .card { display: grid; gap: .5rem; grid-template-columns: minmax(0, 1fr); text-decoration: none; color: inherit; }
    .card:hover { border-color: var(--accent-color); }
    .card:hover strong { text-decoration: underline; }
    .card strong { font-size: 1rem; }
    .card p { max-width: 80ch; display: -webkit-box; -webkit-line-clamp: 3; -webkit-box-orient: vertical; overflow: hidden; }
    .empty { padding: 2rem 1rem; text-align: center; }
    @media (max-width: 720px) { .filters { grid-template-columns: repeat(2, minmax(0, 1fr)); } .search { flex-basis: 100%; } }
  `,
  template: `
    <div class="stack">
      <div class="row">
        <h2>{{ 'knowledge.notes' | transloco }} ({{ base().notes }})</h2>
        <app-button class="end" variant="ghost" (clicked)="deleted.emit()">
          {{ 'knowledge.deleted' | transloco }}
        </app-button>
        @if (base().access.can_edit && base().notes) {
          <app-button class="new" (clicked)="create.emit()">
            <app-icon size="sm">add</app-icon>{{ 'knowledge.new' | transloco }}
          </app-button>
        }
      </div>
      @if (base().notes) {
        <div class="row counts quiet">
          @for (entry of base().types | keyvalue:null; track entry.key) {
            <span>{{ 'knowledge.types.' + entry.key | transloco }} ({{ entry.value }})</span>
          }
        </div>
        <div class="row">
          <app-input class="search" [placeholder]="'knowledge.searchHint' | transloco"
            [ariaLabel]="'knowledge.search' | transloco" [maxLength]="2000"
            [(value)]="query" (keydown.enter)="load()" />
          <app-button variant="secondary" (clicked)="load()">{{ 'knowledge.search' | transloco }}</app-button>
          <app-button variant="ghost" (clicked)="clear()">{{ 'knowledge.clear' | transloco }}</app-button>
        </div>
        <div class="filters">
          <app-select [ariaLabel]="'knowledge.type' | transloco" [value]="filters.type || ''" (changed)="filter('type', $event)">
            <option value="">{{ 'knowledge.allTypes' | transloco }}</option>
            @for (t of types; track t) { <option [value]="t">{{ 'knowledge.types.' + t | transloco }}</option> }
          </app-select>
          <app-select [ariaLabel]="'knowledge.status' | transloco" [value]="filters.status || ''" (changed)="filter('status', $event)">
            <option value="">{{ 'knowledge.allStatuses' | transloco }}</option>
            @for (s of statuses; track s) { <option [value]="s">{{ 'knowledge.statuses.' + s | transloco }}</option> }
          </app-select>
          <app-select [ariaLabel]="'knowledge.tags' | transloco" [value]="filters.tag || ''" (changed)="filter('tag', $event)">
            <option value="">{{ 'knowledge.allTags' | transloco }}</option>
            @for (entry of base().tags | keyvalue; track entry.key) {
              <option [value]="entry.key">{{ entry.key }} ({{ entry.value }})</option>
            }
          </app-select>
          <app-select [ariaLabel]="'knowledge.sort' | transloco" [value]="searching ? hitSort() : sort" (changed)="changeSort($event)">
            @if (searching) { <option value="relevance">{{ 'knowledge.bestMatch' | transloco }}</option> }
            <option value="modified_at">{{ 'knowledge.changed' | transloco }}</option>
            <option value="title">{{ 'knowledge.title' | transloco }}</option>
          </app-select>
        </div>
      }
      @let skipped = base().index.skipped;
      @if (skipped.length) {
        <details class="quiet">
          <summary>{{ (skipped.length === 1 ? 'knowledge.skippedOne' : 'knowledge.skipped') | transloco:{count: skipped.length} }}</summary>
          @for (file of skipped; track file.path) {
            <p><b>{{ file.path }}</b> {{ file.reason }}</p>
          }
        </details>
      }
      @if (shifted()) {
        <div class="row quiet">
          {{ 'knowledge.listChanged' | transloco }}
          <app-button size="sm" variant="secondary" (clicked)="load()">{{ 'knowledge.reload' | transloco }}</app-button>
        </div>
      }
      <div aria-live="polite">
        @if (notice() || pending()) {
          <p class="quiet">{{ (notice() ? 'knowledge.words' : 'knowledge.pending') | transloco:{count: pending()} }}</p>
        }
        @if (error()) {
          <div class="row error">{{ 'knowledge.failed' | transloco }}
            <app-button variant="secondary" (clicked)="load(!!cursor())">{{ 'knowledge.retry' | transloco }}</app-button>
          </div>
        } @else if (busy()) {
          <span class="quiet">{{ 'knowledge.loading' | transloco }}</span>
        } @else if (!notes().length) {
          <div class="empty stack panel">
            <p>{{ (base().notes ? 'knowledge.noMatch' : 'knowledge.empty') | transloco }}</p>
            @if (base().access.can_edit && !base().notes) {
              <app-button class="new" (clicked)="create.emit()">{{ 'knowledge.new' | transloco }}</app-button>
            }
          </div>
        }
      </div>
      <div class="stack cards">
        @for (note of notes(); track note.id) {
          <a class="panel card" [routerLink]="['/projects', base().id]" [queryParams]="{tab:'knowledge', note:note.id}">
            <div class="row">
              <span class="kind">{{ 'knowledge.types.' + note.type | transloco }}</span>
              <strong>{{ note.title }}</strong>
              <span class="end quiet">{{ 'knowledge.statuses.' + note.status | transloco }}</span>
            </div>
            @if (note.section) { <b>{{ note.section }}</b> }
            @if (note.preview) { <p class="quiet">{{ note.preview }}</p> }
            <div class="row">
              @for (tag of note.tags.slice(0, 4); track $index) { <span class="tag">{{ tag }}</span> }
              @if (note.tags.length > 4) { <span class="quiet">+{{ note.tags.length - 4 }}</span> }
              <time class="end">{{ note.modified_at | knowledgeDate }}</time>
            </div>
          </a>
        }
      </div>
      @if (cursor() && !error()) {
        <div class="row">
          {{ 'knowledge.page' | transloco:{current: notes().length, total: total()} }}
          <app-button variant="secondary" [disabled]="busy()" (clicked)="load(true)">{{ 'knowledge.more' | transloco }}</app-button>
        </div>
      }
    </div>
  `,
})
export class KnowledgeListComponent implements OnChanges {
  private readonly api = inject(KnowledgeService);
  private request?: Subscription;
  readonly base = input.required<Base>();
  readonly create = output<void>();
  readonly deleted = output<void>();
  readonly types = NOTE_TYPES;
  readonly statuses = STATUSES;
  private readonly results = signal<NoteCard[]>([]);
  readonly hitSort = signal('relevance');
  readonly notes = computed(() => {
    const notes = this.results();
    const sort = this.hitSort();
    if (sort === 'relevance') return notes;
    return [...notes].sort((a, b) => sort === 'title' ? a.title.localeCompare(b.title)
      : (b.modified_at ?? '').localeCompare(a.modified_at ?? ''));
  });
  readonly total = signal(0);
  readonly cursor = signal<string | null>(null);
  readonly shifted = signal(false);
  readonly notice = signal(false);
  readonly pending = signal(0);
  readonly busy = signal(false);
  readonly error = signal(false);
  filters: Filters = {};
  sort = 'modified_at';
  query = '';
  private searchTerm = '';

  get searching() { return !!this.searchTerm; }

  changeSort(sort: string | null) {
    if (this.searching) this.hitSort.set(sort || 'relevance');
    else {
      this.sort = sort || 'modified_at';
      this.load();
    }
  }

  constructor() {
    inject(DestroyRef).onDestroy(() => this.request?.unsubscribe());
  }

  ngOnChanges() {
    this.load();
  }

  filter(key: keyof Filters, value: string | null) {
    if (value) this.filters[key] = value;
    else delete this.filters[key];
    this.load();
  }

  clear() {
    this.filters = {};
    this.query = '';
    this.load();
  }

  load(more = false) {
    this.request?.unsubscribe();
    this.error.set(false);
    this.busy.set(true);
    this.notice.set(false);
    this.pending.set(0);
    if (!more) {
      this.shifted.set(false);
      this.results.set([]);
      this.cursor.set(null);
    }
    const base = this.base().id;
    const query = more ? '' : this.query.trim();
    if (query !== this.searchTerm) this.hitSort.set('relevance');
    this.searchTerm = query;
    const request = query ? this.api.search(base, query, this.filters).pipe(map(result => {
      this.notice.set(!!result.notice);
      this.pending.set(result.pending);
      const notes = result.hits.map(({note, section, snippet}) => ({...note, section, preview: snippet}));
      return {notes, total: notes.length, cursor: null};
    })) : this.api.list(base, this.filters, this.sort, this.cursor()).pipe(map(result => ({
      ...result, notes: result.notes.map(note => ({
        ...note, preview: stripMarkdown(note.preview).replace(/\[\[([^\]|]+)(?:\|([^\]]+))?\]\]/g,
          (_, name, label) => label || name),
      })),
    })));
    this.request = request.subscribe({
      next: result => {
        const previous = this.results();
        const seen = new Set(previous.map(note => note.id));
        const fresh = result.notes.filter(note => {
          if (seen.has(note.id)) return false;
          seen.add(note.id);
          return true;
        });
        if (more && (result.total !== this.total() || fresh.length !== result.notes.length)) this.shifted.set(true);
        this.results.set([...previous, ...fresh]);
        this.cursor.set(result.cursor);
        this.total.set(result.total);
        this.busy.set(false);
      },
      error: () => { this.busy.set(false); this.error.set(true); },
    });
  }
}
