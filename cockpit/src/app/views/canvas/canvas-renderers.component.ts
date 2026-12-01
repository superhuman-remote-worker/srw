import {
  AfterViewInit,
  ChangeDetectionStrategy,
  Component,
  DestroyRef,
  ElementRef,
  ViewChild,
  computed,
  effect,
  inject,
  input,
  signal,
} from '@angular/core';
import {DomSanitizer, SafeHtml} from '@angular/platform-browser';
import {ThemeService} from '../../core/services/theme.service';
import {TranslocoPipe} from '@jsverse/transloco';
import {AppIconComponent} from '../../ui/icon';
import {AppIconButtonComponent} from '../../ui/icon-button';
import {
  CanvasImageSize,
  CanvasImageZoom,
  buildCanvasFrameWrapper,
  canvasImageFitScale,
  CANVAS_STAGE_FLUID_MIN_SCALE,
  canvasStageScale,
  nextCanvasImageZoom,
  renderCanvasInteractiveHtml,
  renderCanvasMarkdown,
  renderCanvasStaticHtml,
  shouldResetCanvasImageZoom,
} from './canvas-rendering';

function sameImageSize(a: CanvasImageSize | null, b: CanvasImageSize | null): boolean {
  return a === b || (!!a && !!b && a.width === b.width && a.height === b.height);
}

@Component({
  selector: 'app-canvas-markdown-renderer',
  standalone: true,
  imports: [TranslocoPipe],
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    @if (rendered().errorCode) {
      <div class="canvas-render-limit" role="alert">{{ 'canvas.contentTooComplex' | transloco }}</div>
    } @else {
      <article class="canvas-markdown" [innerHTML]="html()" (click)="openLink($event)"></article>
    }
  `,
  styles: `
    :host { display: block; min-width: 0; }
    .canvas-markdown { max-width: 78ch; margin: 0 auto; color: var(--text-primary); line-height: 1.65; }
    .canvas-render-limit { padding: 20px; color: var(--text-muted); }
  `,
})
export class CanvasMarkdownRendererComponent {
  readonly content = input('');
  private readonly sanitizer = inject(DomSanitizer);
  readonly rendered = computed(() => renderCanvasMarkdown(this.content()));
  readonly html = computed<SafeHtml>(() =>
    this.sanitizer.bypassSecurityTrustHtml(this.rendered().html),
  );

  openLink(event: MouseEvent): void {
    const target = event.target;
    if (!(target instanceof Element)) return;
    const link = target.closest<HTMLAnchorElement>('a[data-canvas-external]');
    const href = link?.dataset['canvasExternal'];
    if (!href) return;
    event.preventDefault();
    window.open(href, '_blank', 'noopener,noreferrer');
  }
}

@Component({
  selector: 'app-canvas-text-renderer',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `<pre class="canvas-text" tabindex="0"><code>{{ content() }}</code></pre>`,
  styles: `
    :host { display: block; min-width: 0; }
    .canvas-text {
      min-height: 100%;
      margin: 0;
      padding: 20px;
      box-sizing: border-box;
      color: var(--text-primary);
      background: var(--code-bg, var(--surface-0));
      font: 13px/1.6 var(--font-mono, ui-monospace, monospace);
      white-space: pre;
      tab-size: 4;
      overflow: auto;
    }
  `,
})
export class CanvasTextRendererComponent {
  readonly content = input('');
}

@Component({
  selector: 'app-canvas-image-renderer',
  standalone: true,
  imports: [TranslocoPipe, AppIconComponent, AppIconButtonComponent],
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    <div class="image-toolbar">
      <app-icon-button size="sm" [ariaLabel]="'canvas.image.zoomOut' | transloco"
                       [tooltip]="'canvas.image.zoomOut' | transloco"
                       [disabled]="zoomOutTarget() === null" (clicked)="zoomOut()">
        <app-icon size="sm">zoom_out</app-icon>
      </app-icon-button>
      <span class="zoom-value">
        <span class="zoom-value-widest" aria-hidden="true">
          {{ 'canvas.image.fitValue' | transloco:{percent: 100} }}
        </span>
        <span class="zoom-value-text">
          @if (zoom() !== 'fit') {
            {{ percent() }}%
          } @else if (percent() !== null) {
            {{ 'canvas.image.fitValue' | transloco:{percent: percent()} }}
          } @else {
            {{ 'canvas.image.fitPending' | transloco }}
          }
        </span>
      </span>
      <app-icon-button size="sm" [ariaLabel]="'canvas.image.zoomIn' | transloco"
                       [tooltip]="'canvas.image.zoomIn' | transloco"
                       [disabled]="zoomInTarget() === null" (clicked)="zoomIn()">
        <app-icon size="sm">zoom_in</app-icon>
      </app-icon-button>
      <app-icon-button size="sm" [ariaLabel]="'canvas.image.fit' | transloco"
                       [tooltip]="'canvas.image.fit' | transloco"
                       [disabled]="zoom() === 'fit'" (clicked)="fit()">
        <app-icon size="sm">fit_screen</app-icon>
      </app-icon-button>
    </div>
    <div #stage class="image-stage" [class.image-stage--fit]="zoom() === 'fit'">
      <img [src]="src()" [alt]="alt()" [style.width.px]="explicitWidth()"
           (load)="onImageLoad($event)" />
    </div>
  `,
  styles: `
    /* The stage takes what the toolbar leaves of the pane and scrolls inside
       itself, so "fit" has a width and a height to fit into. */
    :host { display: flex; flex-direction: column; height: 100%; min-width: 0; min-height: 0; }
    .image-toolbar {
      display: flex;
      flex: 0 0 auto;
      align-items: center;
      justify-content: center;
      gap: 6px;
      padding: 6px;
      background: color-mix(in srgb, var(--panel-bg) 92%, transparent);
      border-bottom: 1px solid var(--border-color);
    }
    /* The readout keeps the width of its longest text, so the buttons do not
       move under the pointer when it changes between "Fit (27%)" and "50%". */
    .zoom-value {
      display: inline-grid;
      text-align: center;
      font-size: 11px;
      font-variant-numeric: tabular-nums;
      white-space: nowrap;
      color: var(--text-muted);
    }
    .zoom-value > * { grid-area: 1 / 1; }
    .zoom-value-widest { visibility: hidden; }
    /* One grid cell the size of the stage. It grows with an image zoomed past
       the stage, so the padding stays around the image's far edges too. */
    .image-stage {
      display: grid;
      flex: 1 1 0;
      grid-template: 1fr / 1fr;
      min-width: 0;
      min-height: 0;
      padding: 20px;
      box-sizing: border-box;
      overflow: auto;
    }
    /* Auto side margins centre an image that is narrower than the stage and
       leave a wider one at the left edge, where scrolling reaches all of it. */
    img { display: block; margin: 0 auto; max-width: none; height: auto; }
    /* Fit: the cell never grows, and the image keeps its natural size unless
       the tighter of the cell's two sides scales it down. */
    .image-stage--fit { grid-template: minmax(0, 1fr) / minmax(0, 1fr); }
    .image-stage--fit img { width: auto; max-width: 100%; max-height: 100%; }
  `,
})
export class CanvasImageRendererComponent implements AfterViewInit {
  readonly src = input('');
  readonly alt = input('');
  readonly sourceKey = input('');
  readonly zoom = signal<CanvasImageZoom>('fit');
  private readonly natural = signal<CanvasImageSize | null>(null, {equal: sameImageSize});
  /** The stage without its padding: the box a fitted image is scaled into. */
  private readonly stageSize = signal<CanvasImageSize | null>(null, {equal: sameImageSize});
  /** The scale the image is drawn at; null while a fitted image is unmeasured. */
  readonly scale = computed(() => {
    const zoom = this.zoom();
    if (zoom !== 'fit') return zoom;
    const natural = this.natural();
    const stage = this.stageSize();
    return natural && stage ? canvasImageFitScale(natural, stage) : null;
  });
  readonly percent = computed(() => {
    const scale = this.scale();
    return scale === null ? null : Math.round(scale * 100);
  });
  readonly zoomInTarget = computed(() => this.zoomTarget(1));
  readonly zoomOutTarget = computed(() => this.zoomTarget(-1));
  /** An explicit zoom is a width in pixels; the stylesheet sizes a fitted image. */
  readonly explicitWidth = computed(() => {
    const zoom = this.zoom();
    const natural = this.natural();
    return zoom === 'fit' || !natural ? null : natural.width * zoom;
  });
  @ViewChild('stage', {static: true})
  private stage!: ElementRef<HTMLElement>;
  private readonly destroyRef = inject(DestroyRef);
  private lastSourceKey: string | null = null;

  constructor() {
    effect(() => {
      const key = this.sourceKey();
      if (shouldResetCanvasImageZoom(this.lastSourceKey, key)) this.zoom.set('fit');
      this.lastSourceKey = key;
    });
  }

  ngAfterViewInit(): void {
    if (typeof ResizeObserver !== 'function') return;
    const observer = new ResizeObserver(entries => {
      const box = entries[entries.length - 1]?.contentRect;
      // A hidden pane reports an empty box; the last real size stays valid.
      if (box && box.width > 0 && box.height > 0) {
        this.stageSize.set({width: box.width, height: box.height});
      }
    });
    observer.observe(this.stage.nativeElement);
    this.destroyRef.onDestroy(() => observer.disconnect());
  }

  onImageLoad(event: Event): void {
    const image = event.target as HTMLImageElement;
    if (image.naturalWidth > 0 && image.naturalHeight > 0) {
      this.natural.set({width: image.naturalWidth, height: image.naturalHeight});
    }
  }

  zoomIn(): void {
    const target = this.zoomInTarget();
    if (target !== null) this.zoom.set(target);
  }

  zoomOut(): void {
    const target = this.zoomOutTarget();
    if (target !== null) this.zoom.set(target);
  }

  fit(): void {
    this.zoom.set('fit');
  }

  private zoomTarget(direction: 1 | -1): number | null {
    const scale = this.scale();
    return scale === null ? null : nextCanvasImageZoom(scale, direction);
  }
}

/**
 * CSS `color-scheme` for a Canvas frame, from the resolved Cockpit theme. Set
 * on the Cockpit-side iframe, it becomes the frame chain's preferred scheme, so
 * a page that declares `color-scheme: light dark` follows the Cockpit
 * (canvas_native_visuals part 4). Call in an injection context.
 */
export function canvasFrameColorScheme() {
  const theme = inject(ThemeService);
  return computed(() => (theme.resolved() === 'senate' ? 'dark' : 'light'));
}

@Component({
  selector: 'app-canvas-html-renderer',
  standalone: true,
  imports: [TranslocoPipe],
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    @if (rendered().errorCode) {
      <div class="canvas-render-limit" role="alert">{{ 'canvas.contentTooComplex' | transloco }}</div>
    } @else if (srcdoc(); as frameDocument) {
      <iframe sandbox loading="lazy" referrerpolicy="no-referrer"
              [style.color-scheme]="colorScheme()"
              [title]="title()" [srcdoc]="frameDocument"></iframe>
    }
  `,
  styles: `
    :host { display: block; width: 100%; height: 100%; min-height: 320px; }
    iframe { display: block; width: 100%; height: 100%; min-height: 320px; border: 0; }
    .canvas-render-limit { padding: 20px; color: var(--text-muted); }
  `,
})
export class CanvasHtmlRendererComponent {
  readonly content = input('');
  readonly title = input('');
  private readonly sanitizer = inject(DomSanitizer);
  /** The frame's scheme follows the Cockpit theme, live and without a reload. */
  readonly colorScheme = canvasFrameColorScheme();
  readonly rendered = computed(() => {
    const content = renderCanvasStaticHtml(this.content());
    return content.errorCode
      ? content
      : buildCanvasFrameWrapper(content.html, this.title(), false);
  });
  readonly srcdoc = computed<SafeHtml | null>(() => {
    const rendered = this.rendered();
    return rendered.errorCode
      ? null
      : this.sanitizer.bypassSecurityTrustHtml(rendered.html);
  });
}

@Component({
  selector: 'app-canvas-interactive-html-renderer',
  standalone: true,
  imports: [TranslocoPipe],
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    @if (rendered().errorCode) {
      <div class="canvas-render-limit" role="alert">{{ 'canvas.contentTooComplex' | transloco }}</div>
    } @else if (srcdoc(); as frameDocument) {
      @if (activeStage(); as stage) {
        <!-- A fixed stage: laid out at its own size, scaled to fit, centred. -->
        <div class="stage-room" data-canvas-stage>
          <div class="stage" [style.width.px]="stage.width * stageScale()"
               [style.height.px]="stage.height * stageScale()">
            <iframe sandbox="allow-scripts" loading="lazy" referrerpolicy="no-referrer"
                    class="stage-frame"
                    allow="camera 'none'; microphone 'none'; geolocation 'none';
                           clipboard-read 'none'; clipboard-write 'none'"
                    [style.color-scheme]="colorScheme()"
                    [style.width.px]="stage.width" [style.height.px]="stage.height"
                    [style.transform]="'scale(' + stageScale() + ')'"
                    [title]="title()" [srcdoc]="frameDocument"></iframe>
          </div>
        </div>
      } @else {
        <iframe sandbox="allow-scripts" loading="lazy" referrerpolicy="no-referrer"
                allow="camera 'none'; microphone 'none'; geolocation 'none';
                       clipboard-read 'none'; clipboard-write 'none'"
                [style.color-scheme]="colorScheme()"
                [title]="title()" [srcdoc]="frameDocument"></iframe>
      }
    }
  `,
  styles: `
    :host { display: block; width: 100%; height: 100%; min-height: 320px; }
    iframe { display: block; width: 100%; height: 100%; min-height: 320px; border: 0; }
    .canvas-render-limit { padding: 20px; color: var(--text-muted); }
    .stage-room {
      display: flex; align-items: center; justify-content: center;
      width: 100%; height: 100%; min-height: 320px; overflow: hidden;
    }
    .stage {
      position: relative; flex: none; overflow: hidden;
      border-radius: var(--radius-md);
      box-shadow: 0 0 0 1px var(--border-hairline), 0 2px 16px rgba(0, 0, 0, 0.35);
    }
    iframe.stage-frame {
      position: absolute; top: 0; left: 0; min-height: 0; transform-origin: 0 0;
    }
  `,
})
export class CanvasInteractiveHtmlRendererComponent {
  readonly content = input('');
  readonly title = input('');
  private readonly sanitizer = inject(DomSanitizer);
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef);
  /** The page's prefers-color-scheme follows the Cockpit theme, live, without
   *  a reload (the srcdoc stays the same). Safari keeps the OS's scheme. */
  readonly colorScheme = canvasFrameColorScheme();
  private readonly page = computed(() => renderCanvasInteractiveHtml(this.content()));
  /** The fixed stage the page declares (`<meta name="srw-canvas-stage">`). */
  readonly stage = computed(() => this.page().stage ?? null);
  private readonly room = signal({width: 0, height: 0});
  readonly stageScale = computed(() => {
    const stage = this.stage();
    return stage ? canvasStageScale(stage, this.room()) : 1;
  });
  /** The stage in use: a fluid one gives way to the plain frame on a small pane. */
  readonly activeStage = computed(() => {
    const stage = this.stage();
    if (!stage) return null;
    return stage.fluid && this.stageScale() < CANVAS_STAGE_FLUID_MIN_SCALE ? null : stage;
  });
  readonly rendered = computed(() => {
    const content = this.page();
    return content.errorCode
      ? content
      : buildCanvasFrameWrapper(content.html, this.title(), true);
  });

  constructor() {
    if (typeof ResizeObserver !== 'function') return;
    const observer = new ResizeObserver(entries => {
      const box = entries[entries.length - 1]?.contentRect;
      if (box) this.room.set({width: box.width, height: box.height});
    });
    observer.observe(this.host.nativeElement);
    inject(DestroyRef).onDestroy(() => observer.disconnect());
  }
  readonly srcdoc = computed<SafeHtml | null>(() => {
    const rendered = this.rendered();
    return rendered.errorCode
      ? null
      : this.sanitizer.bypassSecurityTrustHtml(rendered.html);
  });
}
