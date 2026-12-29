import {
  ChangeDetectionStrategy, Component, ElementRef, inject, Input, OnChanges,
  OnDestroy, QueryList, SimpleChanges, ViewChildren,
} from '@angular/core';
import {RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {FileHit} from '../../core/models/knowledge.model';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {formatBytes} from '../../core/util/format-bytes';
import {AppIconComponent} from '../../ui/icon';
import {canPreview, KnowledgeFile, KnowledgeFileQueue} from './knowledge-file';

@Component({
  selector: 'app-knowledge-file-results',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [RouterLink, AppIconComponent, TranslocoPipe],
  styleUrl: './knowledge.scss',
  styles: `
    .pictures { display: grid; grid-template-columns: repeat(6, minmax(0, 1fr)); gap: .75rem; margin-bottom: .75rem; }
    a { color: inherit; text-decoration: none; }
    a:hover { text-decoration: underline; }
    .tile { font-size: .8125rem; line-height: 1.4; }
    .frame {
      display: grid; place-items: center; grid-template: minmax(0, 1fr) / minmax(0, 1fr); aspect-ratio: 4 / 3; margin-bottom: .375rem;
      border-radius: var(--radius-control); overflow: hidden;
      background: var(--surface-0); color: var(--text-secondary);
    }
    .tile:hover .frame { outline: 2px solid var(--accent-color); }
    img { width: 100%; height: 100%; min-height: 0; object-fit: contain; }
    .caption { display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden; }
    .document {
      display: grid; grid-template-columns: auto minmax(0, 1fr) auto; align-items: center;
      gap: .625rem; min-height: 2.75rem; border-top: 1px solid var(--border-color);
    }
    .name { white-space: nowrap; text-overflow: ellipsis; overflow: hidden; }
    @media (max-width: 900px) { .pictures { grid-template-columns: repeat(3, minmax(0, 1fr)); } }
    @media (max-width: 540px) { .pictures { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
  `,
  template: `
    @if (pictures.length) {
      <div class="pictures">
        @for (picture of pictures; track picture.file) {
          @let file = picture.file;
          @let state = file.state();
          @let label = picture.preview && state !== 'unsupported' && state !== 'failed' && state !== 'missing'
            ? picture.label || file.name : file.name;
          <a #tile class="tile" [routerLink]="['/projects', project]" [queryParams]="{tab:'knowledge', file:file.path}"
             [title]="file.path" [attr.aria-label]="label === file.name ? file.name : label + ' · ' + file.name">
            <span class="frame">
              @if (state === 'ready') {
                <img [src]="file.url" alt="" decoding="async" (error)="file.failed()" />
              } @else {
                <app-icon size="lg">{{ state === 'failed' || state === 'missing' ? 'broken_image' : 'image' }}</app-icon>
              }
            </span>
            <span class="caption">{{ label }}</span>
          </a>
        }
      </div>
    }
    @for (hit of documents; track hit.path) {
      <a class="document" [routerLink]="['/projects', project]" [queryParams]="{tab:'knowledge', file:hit.path}"
         [title]="hit.path">
        <app-icon>description</app-icon>
        <span class="name">{{ hit.path.split('/').pop() }}</span>
        <span class="quiet">{{ formatBytes(hit.size, i18n.getActiveLang()) || ('knowledge.unknownValue' | transloco) }}</span>
      </a>
    }
  `,
})
export class KnowledgeFileResultsComponent implements OnChanges, OnDestroy {
  private readonly api = inject(KnowledgeService);
  private queue!: KnowledgeFileQueue;
  readonly i18n = inject(TranslocoService);
  readonly formatBytes = formatBytes;
  @Input({required: true}) project!: string;
  @Input({required: true}) hits!: FileHit[];
  @Input({required: true}) expanded!: boolean;
  pictures: {file: KnowledgeFile; preview: boolean; label?: string | null}[] = [];
  documents: FileHit[] = [];

  ngOnChanges(changes: SimpleChanges) {
    if (changes['project']) {
      this.queue?.dispose();
      this.queue = new KnowledgeFileQueue(this.api, this.project);
    }
    const images = this.hits.filter(hit => hit.media_type.startsWith('image/'));
    this.pictures = (this.expanded ? images : images.slice(0, 6)).map(hit => ({
      file: this.queue.get(hit.path), preview: canPreview(hit),
      label: hit.links?.incoming.find(note => note.label)?.label,
    }));
    this.documents = this.hits.filter(hit => !hit.media_type.startsWith('image/'));
  }

  @ViewChildren('tile') set tiles(tiles: QueryList<ElementRef<HTMLElement>>) {
    tiles.forEach((tile, i) => {
      const {file, preview} = this.pictures[i];
      if (preview && file.state() === 'idle') this.queue.observe(tile.nativeElement, file);
    });
  }

  ngOnDestroy() {
    this.queue.dispose();
  }
}
