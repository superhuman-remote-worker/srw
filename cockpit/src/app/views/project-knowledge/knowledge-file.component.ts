import {RouterLink} from '@angular/router';
import {ChangeDetectionStrategy, Component, Input} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';
import {KnowledgeReference} from './knowledge-markdown';
import {AppButtonComponent} from '../../ui/button';
import {AppIconComponent} from '../../ui/icon';
import {KnowledgeFile} from './knowledge-file';

@Component({
  selector: 'app-knowledge-file',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [RouterLink, AppButtonComponent, AppIconComponent, TranslocoPipe],
  template: `
    @let state = file.state();
    @let name = file.name || reference.ref.split('/').pop();
    @if (heading) {
      <a [href]="heading.href" (click)="follow($event)">{{ reference.label || reference.fragment }}</a>
    } @else if (state === 'unavailable') {
      <span class="unavailable">{{ reference.label || reference.ref }}</span>
    } @else if (link) {
      <a [routerLink]="['/projects', link.project]"
        [queryParams]="{tab:'knowledge', note:link.id}">{{ reference.label || reference.ref }}</a>
    } @else if (!reference.embed && state === 'missing') {
      <span class="missing" [title]="'knowledge.missing' | transloco">{{ reference.label || reference.ref }}<span aria-hidden="true">?</span>
        <span class="sr-only">{{ 'knowledge.missing' | transloco }}</span>
      </span>
    } @else if (!reference.embed && !file.path) {
      <ng-content />
    } @else if (reference.embed) {
      <span class="picture" [style.--picture-width]="reference.width ? reference.width + 'px' : null">
        @if (state === 'ready') {
          <a class="open" [href]="file.url" target="_blank" rel="noopener noreferrer"
             [attr.aria-label]="('projectDetail.knowledge.openPicture' | transloco) + ' · ' + (reference.label || file.name)"
             [title]="'projectDetail.knowledge.openPicture' | transloco">
            <img [src]="file.url" [alt]="reference.label || file.name"
                 decoding="async" (error)="file.failed()" />
          </a>
        } @else {
          <span class="notice" role="status">
            <app-icon size="lg">{{ state === 'failed' || state === 'missing' ? 'broken_image' : 'image' }}</app-icon>
            <span class="description">
              <strong>{{ name }}</strong>
              @switch (state) {
                @case ('missing') { {{ 'projectDetail.knowledge.pictureMissing' | transloco }} }
                @case ('failed') { {{ 'projectDetail.knowledge.pictureFailed' | transloco }} }
                @case ('unsupported') { {{ 'projectDetail.knowledge.pictureUnsupported' | transloco }} }
                @default { {{ 'projectDetail.knowledge.pictureLoading' | transloco }} }
              }
            </span>
            @if (state === 'failed') {
              <app-button size="md" variant="secondary" (clicked)="file.load()"
                          [ariaLabel]="('projectDetail.knowledge.tryAgain' | transloco) + ' · ' + name">
                {{ 'projectDetail.knowledge.tryAgain' | transloco }}
              </app-button>
            } @else if (state === 'unsupported') {
              <app-button size="md" variant="secondary" (clicked)="file.download()"
                          [ariaLabel]="('projectDetail.knowledge.download' | transloco) + ' ' + name">
                <app-icon size="sm">download</app-icon>
                {{ 'projectDetail.knowledge.download' | transloco }}
              </app-button>
            }
          </span>
        }
        @if (project && (state === 'ready' || state === 'unsupported')) {
          <a class="details" [routerLink]="['/projects', project]" [queryParams]="{tab:'knowledge', file:file.path}"
             [attr.aria-label]="('knowledge.fileDetails' | transloco) + ' · ' + file.name">
            {{ 'knowledge.fileDetails' | transloco }}
          </a>
        }
      </span>
    } @else {
      <button type="button" class="workspace-file-link" [title]="file.name" (click)="file.download()"
              [attr.aria-busy]="state === 'loading' || null"
              [attr.aria-label]="('projectDetail.knowledge.download' | transloco) + ' ' + (reference.label || reference.ref)">
        {{ reference.label || reference.ref }}<app-icon size="sm">download</app-icon>
      </button>
      @if (state === 'failed' || state === 'missing') {
        <span role="status"> {{ 'projectDetail.knowledge.downloadFailed' | transloco }}</span>
      }
    }
    @if (!reference.embed && !file.path && state === 'failed') {
      <span role="status"> {{ 'projectDetail.knowledge.downloadFailed' | transloco }}</span>
      <app-button size="sm" variant="secondary" (clicked)="file.load()">
        {{ 'projectDetail.knowledge.tryAgain' | transloco }}
      </app-button>
    }
  `,
  styles: `
    :host { overflow-wrap: anywhere; }
    :host:has(.picture) { display: block; margin-block: .75rem; }
    :host:has(.picture):last-child { margin-bottom: 0; }
    .unavailable { color: var(--text-secondary); }
    .missing { border-bottom: 1px dotted var(--text-muted); }
    .missing > span:first-child { vertical-align: super; font-size: .75em; color: var(--text-secondary); }
    .sr-only { position: absolute; width: 1px; height: 1px; clip-path: inset(50%); overflow: hidden; }
    button { max-width: 100%; overflow-wrap: anywhere; }
    button app-icon { vertical-align: middle; margin-inline-start: 3px; }
    .picture {
      --preview-height: clamp(6.75rem, calc(var(--picture-width, 24rem) * 0.625), 17.5rem);

      display: grid;
      grid-template-columns: minmax(0, 1fr);
      align-items: center;
      max-width: 100%;
    }
    .picture:has(.notice) { min-height: var(--preview-height); }
    .details { justify-self: start; padding-block: .25rem; font-size: .8125rem; }
    .open {
      display: block;
      width: fit-content;
      max-width: min(100%, var(--picture-width, 100%));
      border-radius: min(8%, var(--radius-surface));
      cursor: zoom-in;
    }
    a:focus-visible {
      outline: 2px solid var(--accent-color);
      outline-offset: 3px;
    }
    img {
      display: block;
      max-width: 100%;
      max-height: 75vh;
      border-radius: inherit;
      object-fit: contain;
    }
    .notice {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 0.75rem;
      width: min(100%, 36rem);
      min-height: min(7.5rem, var(--preview-height));
      padding: 1rem;
      color: var(--text-secondary);
      background: var(--surface-0);
      border: 1px solid var(--border-color);
      border-radius: var(--radius-surface);
      line-height: 1.5;
    }
    .description { flex: 1 1 12rem; min-width: 0; }
    strong { display: block; color: var(--text-primary); }
  `,
})
export class KnowledgeFileComponent {
  @Input() reference!: KnowledgeReference;
  @Input() file!: KnowledgeFile;
  @Input() project?: string;
  @Input() link?: {project: string; id: string};
  @Input() heading?: {element: HTMLElement; href: string};

  follow(event: MouseEvent) {
    event.preventDefault();
    this.heading?.element.focus({preventScroll: true});
    this.heading?.element.scrollIntoView({block: 'start'});
  }
}
