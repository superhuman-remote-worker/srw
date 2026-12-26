import {ChangeDetectionStrategy, Component, computed, inject, input, output, signal} from '@angular/core';
import {DomSanitizer, SafeHtml, SafeResourceUrl} from '@angular/platform-browser';
import {TranslocoPipe} from '@jsverse/transloco';
import {AppButtonComponent} from '../../ui/button';
import {AppIconComponent} from '../../ui/icon';
import {AppSpinnerComponent} from '../../ui/spinner';
import {
  CanvasMarkdownRendererComponent,
  CanvasTextRendererComponent,
  canvasFrameColorScheme,
} from '../canvas/canvas-renderers.component';
import {buildCanvasFrameWrapper, renderCanvasInteractiveHtml} from '../canvas/canvas-rendering';
import {cssWidth, DeskItem, isLongCapture} from './job-result-presentation';
import {JobResultContentService} from './job-result-content.service';

/** The browser's own bar would show the object URL's id as the file name; the
 *  viewer's bar has the name and the download. */
const PDF_VIEW = '#toolbar=0&navpanes=0&view=FitH';

/**
 * Shows one item of a job's result by its own means: a picture, a rendered
 * document, a player, or a sentence saying why there is nothing to show.
 * HTML an agent wrote runs as the page it is, scripts included, in the Canvas's
 * opaque frame: no origin, no network, no way to reach the Cockpit.
 */
@Component({
  selector: 'app-job-result-view',
  standalone: true,
  imports: [
    TranslocoPipe,
    AppButtonComponent,
    AppIconComponent,
    AppSpinnerComponent,
    CanvasMarkdownRendererComponent,
    CanvasTextRendererComponent,
  ],
  changeDetection: ChangeDetectionStrategy.OnPush,
  host: {'[attr.data-flow]': 'flows() || null'},
  template: `
    @if (item().noteKey && !item().preview) {
      <div class="note" [attr.data-state]="item().state">
        <app-icon size="lg">{{ item().icon }}</app-icon>
        <p class="note-title">{{ 'jobResult.item.' + item().noteKey + '.title' | transloco: {name: item().name, count: item().fileCount ?? 0} }}</p>
        <p class="note-text">{{ 'jobResult.item.' + item().noteKey + '.text' | transloco: {path: item().path || item().name} }}</p>
        @if (item().downloadable) {
          <app-button variant="secondary" size="sm" (clicked)="download.emit()">{{ 'jobResult.viewer.download' | transloco }}</app-button>
        }
      </div>
    } @else {
      @switch (content().state) {
        @case ('loading') {
          <div class="note" role="status" [attr.aria-label]="'jobResult.viewer.loading' | transloco"><app-spinner size="md" tone="accent" /></div>
        }
        @case ('failed') {
          <div class="note" role="alert">
            <p class="note-title">{{ 'jobResult.viewer.failed' | transloco }}</p>
            <app-button variant="secondary" size="sm" (clicked)="retry()">{{ 'jobResult.viewer.retry' | transloco }}</app-button>
          </div>
        }
        @case ('ready') {
          @switch (item().preview) {
            @case ('image') {
              @if (damaged() === url()) {
                <div class="note">
                  <app-icon size="lg">broken_image</app-icon>
                  <p class="note-title">{{ 'jobResult.viewer.damaged' | transloco }}</p>
                  <app-button variant="secondary" size="sm" (clicked)="download.emit()">{{ 'jobResult.viewer.download' | transloco }}</app-button>
                </div>
              } @else {
              <div class="picture" [class.picture--long]="long()" [class.picture--full]="actualSize()" [attr.tabindex]="long() || actualSize() ? 0 : null">
                <button type="button" class="picture-button" [attr.aria-label]="(expanded() ? (actualSize() ? 'jobResult.viewer.fit' : 'jobResult.viewer.actualSize') : 'jobResult.viewer.expand') | transloco" (click)="pictureClicked()">
                  <img [src]="url()" [alt]="item().name" [style.width.px]="actualSize() ? null : phoneWidth()" (load)="measured($event)" (error)="damaged.set(url())" />
                </button>
              </div>
              }
            }
            @case ('markdown') {
              <div class="page" tabindex="0"><app-canvas-markdown-renderer [content]="text()" /></div>
            }
            @case ('text') {
              <app-canvas-text-renderer class="fill" [content]="text()" />
            }
            @case ('html') {
              @if (pageDocument(); as page) {
                <iframe class="fill frame" sandbox="allow-scripts" referrerpolicy="no-referrer"
                        allow="camera 'none'; microphone 'none'; geolocation 'none'; clipboard-read 'none'; clipboard-write 'none'"
                        [style.color-scheme]="colorScheme()" [title]="item().name" [srcdoc]="page"></iframe>
              } @else {
                <app-canvas-text-renderer class="fill" [content]="text()" />
              }
            }
            @case ('pdf') {
              @if (showsPdf) {
                <div class="pdf" [class.pdf--chromium]="chromium">
                  <div class="note" aria-hidden="true"><app-spinner size="md" tone="accent" /></div>
                  <iframe class="fill frame" [src]="frameUrl()" [title]="item().name"></iframe>
                </div>
              } @else {
                <div class="note">
                  <app-icon size="lg">picture_as_pdf</app-icon>
                  <p class="note-title">{{ 'jobResult.viewer.noPdf' | transloco }}</p>
                  <app-button variant="secondary" size="sm" (clicked)="download.emit()">{{ 'jobResult.viewer.download' | transloco }}</app-button>
                </div>
              }
            }
            @case ('audio') {
              <div class="note"><audio controls [src]="url()" [attr.aria-label]="item().name"></audio></div>
            }
            @case ('video') {
              <video class="fill" controls [src]="url()" [attr.aria-label]="item().name"></video>
            }
          }
        }
      }
    }
  `,
  styles: `
    :host { display: block; width: 100%; height: 100%; min-width: 0; min-height: 0; }
    .fill { display: block; width: 100%; height: 100%; }
    .frame { border: 0; background: var(--panel-bg); }
    /* Chromium's PDF viewer starts as a dark sheet and keeps a dark edge
       around the page: shown once it has drawn, and cut to the page. */
    .pdf { position: relative; height: 100%; overflow: hidden; }
    .pdf .note { position: absolute; inset: 0; }
    .pdf .frame { position: relative; }
    .pdf--chromium .frame { width: calc(100% + 14px); height: calc(100% + 6px); margin: -6px -7px 0; animation: appear 0s 600ms both; }
    /* Transparent, not hidden: a hidden frame would only start to draw then. */
    @keyframes appear { from { opacity: 0; } }
    video.fill { object-fit: contain; background: #000; }
    audio { width: min(480px, 100%); }

    .page { height: 100%; box-sizing: border-box; padding: 32px clamp(16px, 5%, 56px); overflow: auto; background: var(--panel-bg); font-size: 0.9375rem; }

    .page ::ng-deep :is(ul, ol) { padding-left: 1.4em; }
    /* A document's own headings stay below the page's title. */
    .page ::ng-deep h1 { font-size: 1.375rem; }
    .page ::ng-deep h2 { font-size: 1.125rem; }
    .page ::ng-deep h3 { font-size: 1rem; }

    /* A size container, so the picture is limited by the stage itself and its
       frame hugs it whatever its proportions. */
    .picture { display: grid; place-items: center; height: 100%; overflow: hidden; container-type: size; }
    .picture-button { display: block; padding: 0; border: 0; background: none; cursor: zoom-in; line-height: 0; }
    .picture-button:focus-visible { outline: 2px solid var(--accent-color); outline-offset: 3px; }
    .picture img { max-width: calc(100cqw - 32px); max-height: calc(100cqh - 32px); border-radius: var(--radius-tag); box-shadow: 0 0 0 1px var(--border-hairline), var(--shadow-md); }
    /* Behind a picture with transparent parts, whatever its colors. */
    .picture img { background: repeating-conic-gradient(#b9b9b9 0 25%, #cfcfcf 0 50%) 0 0 / 16px 16px; }
    .picture--long, .picture--full { place-items: start center; padding: 16px; box-sizing: border-box; overflow: auto; }
    .picture--long img { max-width: min(100%, 1100px); max-height: none; }
    .picture--full .picture-button { cursor: zoom-out; }
    .picture--full img { width: auto; max-width: none; max-height: none; }
    /* On a narrow page a picture sets the stage's height instead. */
    @container result (max-width: 860px) {
      :host([data-flow]) { height: auto; }
      :host([data-flow]) .picture { height: auto; padding: 12px; container-type: normal; }
      :host([data-flow]) .picture img { max-width: 100%; max-height: 62vh; }
      /* A wide table scrolls by itself instead of breaking its words apart. */
      .page ::ng-deep table { display: block; overflow-x: auto; }
      .page ::ng-deep :is(th, td) { overflow-wrap: normal; }
    }

    .note { display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 8px; height: 100%; box-sizing: border-box; padding: 24px; color: var(--text-secondary); text-align: center; }
    .note p { margin: 0; }
    .note-title { color: var(--text-primary); font-size: 0.9375rem; font-weight: 600; overflow-wrap: anywhere; }
    .note-text { max-width: 52ch; margin-bottom: 8px; line-height: 1.5; overflow-wrap: anywhere; }
    .note[data-state='missing'] app-icon, .note[data-state='empty'] app-icon, .note[data-state='unreadable'] app-icon { color: var(--danger); }
  `,
})
export class JobResultViewComponent {
  readonly item = input.required<DeskItem>();
  /** In the full-screen view a click on a picture zooms; on the page it opens that view. */
  readonly expanded = input(false);
  readonly download = output<void>();
  readonly expand = output<void>();

  private readonly contents = inject(JobResultContentService);
  private readonly sanitizer = inject(DomSanitizer);
  /** Phones and some embedded browsers have no PDF viewer and would show a blank frame. */
  readonly showsPdf = typeof navigator !== 'undefined' && navigator.pdfViewerEnabled !== false;

  readonly chromium = typeof navigator !== 'undefined' && 'userAgentData' in navigator;

  readonly actualSize = signal(false);
  /** The object URL of a picture the browser could not decode. */
  readonly damaged = signal<string | null>(null);
  private readonly natural = signal<{url: string; width: number; height: number} | null>(null);

  private readonly source = computed(() => this.contents.get(this.item(), true));
  readonly content = computed(() => this.source()());
  readonly url = computed(() => {
    const content = this.content();
    return content.state === 'ready' ? content.url : '';
  });
  readonly text = computed(() => {
    const content = this.content();
    return content.state === 'ready' ? (content.text ?? '') : '';
  });
  /** Our own object URL of a blob typed `application/pdf` by the content service. */
  readonly frameUrl = computed<SafeResourceUrl>(() =>
    this.sanitizer.bypassSecurityTrustResourceUrl(`${this.url()}${PDF_VIEW}`),
  );
  /** The agent's page with its own styles and scripts, two opaque frames deep. */
  readonly pageDocument = computed<SafeHtml | null>(() => {
    const page = renderCanvasInteractiveHtml(this.text());
    if (page.errorCode) return null;
    const frame = buildCanvasFrameWrapper(page.html, this.item().name, true);
    return frame.errorCode ? null : this.sanitizer.bypassSecurityTrustHtml(frame.html);
  });
  readonly colorScheme = canvasFrameColorScheme();
  readonly long = computed(() => {
    const natural = this.natural();
    return natural?.url === this.url()
      ? isLongCapture(natural.width, natural.height)
      : isLongCapture(this.item().width, this.item().height);
  });
  /** A phone's screen has more pixels than it is wide: shown pixel by pixel, one
   *  that scrolls would fill the stage with its first lines. */
  readonly phoneWidth = computed(() => {
    const natural = this.natural();
    const width = natural?.url === this.url() ? natural.width : this.item().width;
    const shown = cssWidth(width);
    return this.long() && shown !== width ? shown : null;
  });
  /** Whether the item sets the stage's height on a narrow page; a long one scrolls in it. */
  readonly flows = computed(() => !this.expanded() && this.item().preview === 'image' && !this.long());

  measured(event: Event): void {
    const image = event.target as HTMLImageElement;
    this.natural.set({url: this.url(), width: image.naturalWidth, height: image.naturalHeight});
  }

  pictureClicked(): void {
    if (this.expanded()) this.actualSize.update((value) => !value);
    else this.expand.emit();
  }

  retry(): void {
    this.contents.retry(this.item());
  }
}
