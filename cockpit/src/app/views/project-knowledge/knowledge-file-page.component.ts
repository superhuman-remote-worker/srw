import {
  afterNextRender, ChangeDetectionStrategy, Component, ElementRef, inject, Injector,
  Input, OnChanges, OnDestroy, signal,
} from '@angular/core';
import {RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {Subscription} from 'rxjs';
import {FileEntry, FileHit} from '../../core/models/knowledge.model';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {formatBytes} from '../../core/util/format-bytes';
import {AppButtonComponent} from '../../ui/button';
import {AppIconComponent} from '../../ui/icon';
import {KnowledgeDatePipe} from './knowledge-date.pipe';
import {canPreview, KnowledgeFile, KnowledgeFileQueue} from './knowledge-file';

@Component({
  selector: 'app-knowledge-file-page',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [RouterLink, TranslocoPipe, KnowledgeDatePipe, AppButtonComponent, AppIconComponent],
  styleUrl: './knowledge.scss',
  styles: `
    .content { display: grid; grid-template-columns: minmax(0, 1.65fr) minmax(17rem, 1fr); gap: 1.5rem; }
    .preview {
      display: grid; place-items: center; min-height: 12rem; align-self: start;
      background: var(--surface-0); border-radius: var(--radius-control); overflow: hidden;
    }
    img { display: block; max-width: 100%; max-height: 65vh; margin: auto; }
    .preview a { min-width: 0; }
    .preview a:focus-visible { outline-offset: -3px; }
    .facts { align-content: start; }
    dd { margin: 0; }
    dt:not(:first-child) { margin-top: .625rem; }
    .links { border-top: 1px solid var(--border-color); padding-top: 1rem; }
    .links a { display: block; width: fit-content; padding-block: .25rem; }
    @media (max-width: 760px) {
      .content { grid-template-columns: minmax(0, 1fr); gap: 1rem; }
      .links a { padding-block: .5rem; }
    }
  `,
  template: `
    @let current = page();
    <div class="stack">
      <div class="row">
        <a [routerLink]="['/projects', project]" [queryParams]="{tab:'knowledge', note:backNote}">
          {{ (backNote ? 'knowledge.backNote' : 'knowledge.backKnowledge') | transloco }}
        </a>
        @if (current && current.file.state() !== 'missing') {
          <app-button class="end" (clicked)="download(current.file)"
            [loading]="downloading && current.file.state() === 'loading'"
            [ariaLabel]="('projectDetail.knowledge.download' | transloco) + ' ' + current.file.name">
            <app-icon size="sm">download</app-icon>{{ 'projectDetail.knowledge.download' | transloco }}
          </app-button>
        }
      </div>
      @if (failed()) {
        <div class="row error" role="alert">
          {{ 'knowledge.failed' | transloco }}
          <app-button variant="secondary" (clicked)="load()">{{ 'knowledge.retry' | transloco }}</app-button>
        </div>
      } @else if (current === undefined) {
        <p role="status">{{ 'knowledge.loadingFile' | transloco }}</p>
      } @else if (!current || current.file.state() === 'missing') {
        <p role="alert">{{ 'knowledge.fileMissing' | transloco:{path} }}</p>
      } @else {
        @let entry = current.entry;
        @let file = current.file;
        @let state = file.state();
        <article class="panel stack">
          <h2 tabindex="-1">{{ file.name }}</h2>
          @if (state === 'failed') {
            <p class="error" role="alert">
              {{ (downloading ? 'projectDetail.knowledge.downloadFailed' : 'projectDetail.knowledge.pictureFailed') | transloco }}
            </p>
          }
          <div [class.content]="current.preview && state !== 'unsupported' && state !== 'failed'">
            @if (current.preview && state !== 'unsupported' && state !== 'failed') {
              <div class="preview">
                @if (state === 'ready') {
                  <a [href]="file.url" target="_blank" rel="noopener noreferrer"
                     [attr.aria-label]="('projectDetail.knowledge.openPicture' | transloco) + ' · ' + file.name">
                    <img [src]="file.url" [alt]="current.label || file.name" (error)="file.failed()" />
                  </a>
                } @else {
                  <span role="status">{{ 'projectDetail.knowledge.pictureLoading' | transloco }}</span>
                }
              </div>
            }
            <div class="stack facts">
              <dl>
                <dt class="quiet">{{ 'knowledge.path' | transloco }}</dt>
                <dd>{{ entry.path }}</dd>
                <dt class="quiet">{{ 'knowledge.type' | transloco }}</dt>
                <dd>{{ entry.media_type || file.name.split('.').pop() }}</dd>
                @if (entry.index; as index) {
                  <dt class="quiet">{{ 'knowledge.pictureSearch' | transloco }}</dt>
                  <dd>{{ ('knowledge.pictureState.' + index.embedding) | transloco }}
                    @if (index.error) { <p>{{ index.error }}</p> }
                  </dd>
                }
                <dt class="quiet">{{ 'knowledge.size' | transloco }}</dt>
                <dd>{{ formatBytes(entry.size, i18n.getActiveLang()) || ('knowledge.unknownValue' | transloco) }}</dd>
                <dt class="quiet">{{ 'knowledge.changed' | transloco }}</dt>
                <dd>{{ (entry.modified_at ?? null | knowledgeDate) || ('knowledge.unknownValue' | transloco) }}</dd>
              </dl>
              @if (entry.links; as links) {
                <section class="links">
                  <h3>{{ 'knowledge.shownIn' | transloco }}</h3>
                  @if (!links.in) {
                    <p class="quiet">{{ 'knowledge.noLinks' | transloco }}</p>
                  } @else if (links.in > links.incoming.length) {
                    <p class="quiet">{{ 'knowledge.page' | transloco:{current: links.incoming.length, total: links.in} }}</p>
                  }
                  @for (link of links.incoming; track $index) {
                    <a [routerLink]="['/projects', project]" [queryParams]="{tab:'knowledge', note:link.id}">
                      {{ link.title || link.id }}
                    </a>
                  }
                </section>
              }
            </div>
          </div>
        </article>
      }
    </div>
  `,
})
export class KnowledgeFilePageComponent implements OnChanges, OnDestroy {
  private readonly api = inject(KnowledgeService);
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef);
  private readonly injector = inject(Injector);
  private request?: Subscription;
  private queue?: KnowledgeFileQueue;
  readonly i18n = inject(TranslocoService);
  readonly formatBytes = formatBytes;
  @Input({required: true}) project!: string;
  @Input({required: true}) path!: string;
  @Input() hit?: FileHit;
  @Input() backNote?: string;
  readonly page = signal<{entry: FileEntry; file: KnowledgeFile; preview: boolean; label?: string | null} | null | undefined>(undefined);
  readonly failed = signal(false);
  downloading = false;

  ngOnChanges() {
    this.load();
  }

  load() {
    this.request?.unsubscribe();
    this.queue?.dispose();
    this.page.set(undefined);
    this.failed.set(false);
    this.downloading = false;
    this.request = this.api.fileEntry(this.project, this.path, this.hit).subscribe({
      next: entry => {
        if (!entry) {
          this.page.set(null);
          return;
        }
        this.queue = new KnowledgeFileQueue(this.api, this.project);
        const file = this.queue.get(entry.path);
        const preview = canPreview(entry);
        const label = entry.links?.incoming.find(note => note.label)?.label;
        this.page.set({entry, file, preview, label});
        if (preview) file.load();
      },
      error: err => err.status === 404 ? this.page.set(null) : this.failed.set(true),
    });
    afterNextRender(() => this.host.nativeElement.querySelector<HTMLElement>('.row a')?.focus(), {injector: this.injector});
  }

  download(file: KnowledgeFile) {
    this.downloading = true;
    file.download();
  }

  ngOnDestroy() {
    this.request?.unsubscribe();
    this.queue?.dispose();
  }
}
