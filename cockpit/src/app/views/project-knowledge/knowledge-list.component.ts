import {KeyValuePipe} from '@angular/common';
import {ChangeDetectionStrategy, Component, computed, DestroyRef, effect, inject, input, linkedSignal, OnChanges, output, signal} from '@angular/core';
import {RouterLink} from '@angular/router';
import {TranslocoPipe} from '@jsverse/transloco';
import {Subscription, catchError, map, of, throwError} from 'rxjs';
import {Base, FileEntry, FileHit, NOTE_TYPES, NoteCard, STATUSES} from '../../core/models/knowledge.model';
import {Filters, KnowledgeService, SearchResult} from '../../core/services/knowledge.service';
import {pollWhileVisible} from '../../core/util/poll-while-visible';
import {stripMarkdown} from '../../core/util/strip-markdown';
import {AppButtonComponent} from '../../ui/button';
import {AppIconComponent} from '../../ui/icon';
import {AppInputComponent} from '../../ui/input';
import {AppSelectComponent} from '../../ui/select';
import {KnowledgeDatePipe} from './knowledge-date.pipe';
import {KnowledgeFileResultsComponent} from './knowledge-file-results.component';

@Component({
  selector: 'app-knowledge-list',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [KnowledgeDatePipe, KeyValuePipe, RouterLink, TranslocoPipe, AppButtonComponent,
    AppIconComponent, AppInputComponent, AppSelectComponent, KnowledgeFileResultsComponent],
  styleUrl: './knowledge.scss',
  styles: `
    .counts { column-gap: 1rem; }
    .filters { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: .5rem; }
    .search { flex: 1 1 10rem; }
    [aria-live]:empty, .cards:empty { display: none; }
    .cards, .files { gap: .5rem; }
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
        <h2>
          @if (filesOnly()) { {{ 'knowledge.files' | transloco }} }
          @else { {{ 'knowledge.notes' | transloco }} ({{ base().notes }}) }
        </h2>
        <div class="row end">
          <app-button variant="ghost" (clicked)="deleted.emit()">
            {{ 'knowledge.deleted' | transloco }}
          </app-button>
          @if (base().access.can_edit && (base().notes || filesOnly())) {
            <app-button class="new" (clicked)="create.emit()">
              <app-icon size="sm">add</app-icon>{{ 'knowledge.new' | transloco }}
            </app-button>
          }
        </div>
      </div>
      @if (base().notes) {
        <div class="row counts quiet">
          @for (entry of base().types | keyvalue:null; track entry.key) {
            <span>{{ 'knowledge.types.' + entry.key | transloco }} ({{ entry.value }})</span>
          }
        </div>
      }
      @if (base().notes || filesOnly()) {
        @let hint = (filesOnly() ? 'knowledge.searchFiles' : 'knowledge.searchHint') | transloco;
        <div class="row">
          <app-input class="search" [placeholder]="hint"
            [ariaLabel]="hint" [maxLength]="2000"
            [(value)]="query" (keydown.enter)="load()" />
          <app-button variant="secondary" (clicked)="load()">{{ 'knowledge.search' | transloco }}</app-button>
          <app-button variant="ghost" (clicked)="clear()">{{ 'knowledge.clear' | transloco }}</app-button>
        </div>
      }
      @if (base().notes) {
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
      @if (!searching && index().pending) {
        <p class="quiet">{{ (index().pending === 1 ? 'knowledge.pendingOne' : 'knowledge.pending') | transloco:{count: index().pending} }}</p>
      }
      @let pictures = index().files;
      @if (pictures === null) {
        <p class="quiet">{{ 'knowledge.connectedPictures' | transloco }}</p>
      } @else if (pictures) {
        @if (pictures.outside) {
          <p class="quiet">{{ 'knowledge.outsidePictures' | transloco:{model: pictures.model} }}</p>
        }
        @let waiting = (pictures.pending === 1 ? 'knowledge.waitingOne' : 'knowledge.waitingPictures') | transloco:{count: pictures.pending};
        @if (pictures.failed) {
          <details class="quiet" #issues (toggle)="showReasons(issues.open)">
            <summary>{{ pictures.pending ? waiting + (pictures.failed === 1 ? '. ' : ', ') : '' }}{{ (pictures.failed === 1 ? 'knowledge.failedOne' : pictures.pending ? 'knowledge.alsoFailed' : 'knowledge.failedPictures') | transloco:{count: pictures.failed} }}</summary>
            @if (reasons() === null) { <p>{{ 'knowledge.failed' | transloco }}</p> }
            @for (file of reasons(); track file.path) {
              <p><a [routerLink]="['/projects', base().id]" [queryParams]="{tab:'knowledge', file:file.path}">{{ file.path }}</a> {{ file.index?.error }}</p>
            }
          </details>
        } @else if (pictures.pending) {
          <p class="quiet">{{ waiting }}</p>
        }
      }
      @let skipped = index().skipped;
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
        @if (filesNotice()) {
          <p class="quiet">{{ filesNotice() }}</p>
        }
        @if (pendingFiles()) {
          <p class="quiet">{{ (pendingFiles() === 1 ? 'knowledge.pendingPicture' : 'knowledge.pendingPictures') | transloco:{count: pendingFiles()} }}</p>
        }
        @if (error()) {
          <div class="row error">{{ 'knowledge.failed' | transloco }}
            <app-button variant="secondary" (clicked)="load(!!cursor())">{{ 'knowledge.retry' | transloco }}</app-button>
          </div>
        } @else if (busy()) {
          <span class="quiet">{{ (searching ? 'knowledge.searching' : 'knowledge.loading') | transloco }}</span>
        } @else if (!files().length && !notes().length && (searching || !filesOnly())) {
          <div class="empty stack panel">
            <p>{{ (searching ? 'knowledge.noResults' : base().notes ? 'knowledge.noMatch' : 'knowledge.empty') | transloco }}</p>
            @if (base().access.can_edit && !base().notes && !filesOnly()) {
              <app-button class="new" (clicked)="create.emit()">{{ 'knowledge.new' | transloco }}</app-button>
            }
          </div>
        }
      </div>
      @if (files().length) {
        <section class="files stack">
          <div class="row">
            @let canExpand = files().length >= 5 && expansion() !== 'done';
            <h3 aria-live="polite">{{ (filesOnly() ? 'knowledge.results' : 'knowledge.files') | transloco }}@if (!canExpand) { ({{ files().length }})}</h3>
            @if (canExpand) {
              <app-button class="end" size="sm" variant="secondary" [disabled]="expansion() === 'busy'"
                (clicked)="showAll()">
                {{ (expansion() === 'busy' ? 'knowledge.searching' : 'knowledge.showAll') | transloco }}
              </app-button>
            }
          </div>
          @if (expansion() === 'error') {
            <p class="error" role="alert">{{ 'knowledge.failed' | transloco }}</p>
          }
          <app-knowledge-file-results [project]="base().id" [hits]="files()" [expanded]="expansion() === 'done'" />
        </section>
      }
      @if (canLookCloser) {
        <div class="row">
          <app-button size="sm" variant="secondary" [disabled]="expansion() === 'busy'" (clicked)="showAll()">
            {{ (expansion() === 'busy' ? 'knowledge.searching' : 'knowledge.onlyFiles') | transloco }}
          </app-button>
          @if (expansion() === 'error' && !files().length) {
            <span class="error" role="alert">{{ 'knowledge.failed' | transloco }}</span>
          }
        </div>
      }
      <div class="stack cards">
        @if (files().length && notes().length) { <h3>{{ 'knowledge.notes' | transloco }} ({{ notes().length }})</h3> }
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
  private moreFiles?: Subscription;
  private reasonRequest?: Subscription;
  private reasonsOpen = false;
  readonly reasons = signal<FileEntry[] | null>([]);
  readonly base = input.required<Base>();
  readonly index = linkedSignal(() => this.base().index);
  readonly create = output<void>();
  readonly deleted = output<void>();
  readonly types = NOTE_TYPES;
  readonly statuses = STATUSES;
  private readonly results = signal<NoteCard[]>([]);
  readonly files = signal<FileHit[]>([]);
  readonly filesOnly = signal(false);
  readonly expansion = signal<'idle' | 'busy' | 'error' | 'done'>('idle');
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
  readonly filesNotice = signal<string | null>(null);
  readonly pendingFiles = signal(0);
  readonly busy = signal(false);
  readonly error = signal(false);
  filters: Filters = {};
  sort = 'modified_at';
  query = '';
  private searchTerm = '';

  get searching() { return !!this.searchTerm; }

  /** An ordinary search leaves out pictures that fit only roughly. */
  get canLookCloser() {
    const index = this.index().files;
    const {type, tag, status} = this.filters;
    return this.searching && !this.busy() && !this.error() && this.expansion() !== 'done'
      && this.files().length < 5 && index?.embedding === 'on' && !!index.pictures
      && !type && !tag && (!status || status === 'active');
  }

  changeSort(sort: string | null) {
    if (this.searching) this.hitSort.set(sort || 'relevance');
    else {
      this.sort = sort || 'modified_at';
      this.load();
    }
  }

  constructor() {
    // Updating the base input would reload the list and discard the current search.
    effect(onCleanup => {
      const index = this.index();
      if (!index?.pending && !index?.files?.pending) return;
      const id = this.base().id;
      const poll = pollWhileVisible(() => this.api.base(id)).subscribe(base => {
        this.index.set(base.index);
        this.showReasons(this.reasonsOpen && !!base.index.files?.failed);
      });
      onCleanup(() => poll.unsubscribe());
    });
    inject(DestroyRef).onDestroy(() => {
      this.request?.unsubscribe();
      this.moreFiles?.unsubscribe();
      this.reasonRequest?.unsubscribe();
    });
  }

  showReasons(open: boolean) {
    this.reasonsOpen = open;
    this.reasonRequest?.unsubscribe();
    if (!open) {
      this.reasons.set([]);
    } else {
      this.reasonRequest = this.api.files(this.base().id).subscribe({
        next: files => this.reasons.set(files.filter(f => f.index?.embedding === 'failed')),
        error: () => this.reasons.set(null),
      });
    }
  }

  ngOnChanges() {
    this.showReasons(this.reasonsOpen && !!this.base().index.files?.failed);
    this.filesOnly.set(!this.base().notes && !!this.query.trim());
    if (!this.base().notes) this.filters = {};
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

  private setFiles(result?: SearchResult) {
    this.files.set(result?.files ?? []);
    this.filesNotice.set(result?.files_notice ?? null);
    this.pendingFiles.set(result?.pending_files ?? 0);
  }

  showAll() {
    this.expansion.set('busy');
    this.moreFiles = this.api.search(this.base().id, this.searchTerm, this.filters, {kind: ['file']}).subscribe({
      next: result => {
        this.setFiles(result);
        this.expansion.set('done');
      },
      error: () => this.expansion.set('error'),
    });
  }

  load(more = false) {
    this.request?.unsubscribe();
    this.moreFiles?.unsubscribe();
    this.setFiles();
    this.expansion.set('idle');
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
    if (!query && this.base().notes === 0 && this.index().files !== null) {
      this.request = this.api.files(base, 'links').pipe(
        catchError(err => [404, 422].includes(err.status) ? of([]) : throwError(() => err)),
      ).subscribe({
        next: entries => {
          this.filesOnly.set(entries.some(file => file.kind === 'file'));
          this.busy.set(false);
        },
        error: () => { this.busy.set(false); this.error.set(true); },
      });
      return;
    }
    const request = query ? this.api.search(base, query, this.filters).pipe(map(result => {
      this.setFiles(result);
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
