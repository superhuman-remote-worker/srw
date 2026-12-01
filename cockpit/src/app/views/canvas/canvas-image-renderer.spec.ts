import {
  Component,
  EventEmitter,
  Input,
  Output,
  WritableSignal,
  signal,
  ɵresolveComponentResources,
} from '@angular/core';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {CanvasImageRendererComponent} from './canvas-renderers.component';

@Component({
  selector: 'app-icon-button',
  standalone: true,
  template: '<button type="button" [attr.aria-label]="ariaLabel" [disabled]="disabled" (click)="clicked.emit($event)"><ng-content /></button>',
})
class IconButtonStubComponent {
  @Input() size = '';
  @Input() ariaLabel = '';
  @Input() tooltip = '';
  @Input() disabled = false;
  @Output() readonly clicked = new EventEmitter<MouseEvent>();
}

@Component({selector: 'app-icon', standalone: true, template: '<ng-content />'})
class IconStubComponent {
  @Input() size = '';
}

const translations = {
  canvas: {
    image: {
      zoomIn: 'Zoom in',
      zoomOut: 'Zoom out',
      fit: 'Fit to pane',
      fitValue: 'Fit ({{percent}}%)',
      fitPending: 'Fit',
    },
  },
};

describe('Canvas image renderer', () => {
  let fixture: ComponentFixture<CanvasImageRendererComponent>;
  let src: WritableSignal<string>;
  let sourceKey: WritableSignal<string>;
  let resizeCallbacks: ResizeObserverCallback[];
  let observed: Element[];
  let disconnects: number;

  beforeEach(async () => {
    resizeCallbacks = [];
    observed = [];
    disconnects = 0;
    vi.stubGlobal('ResizeObserver', class {
      constructor(callback: ResizeObserverCallback) {
        resizeCallbacks.push(callback);
      }
      observe(element: Element): void {
        observed.push(element);
      }
      disconnect(): void {
        disconnects++;
      }
    });
    await ɵresolveComponentResources(() => Promise.resolve(''));
    TestBed.configureTestingModule({
      imports: [
        CanvasImageRendererComponent,
        TranslocoTestingModule.forRoot({
          langs: {en: translations},
          translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
        }),
      ],
    });
    TestBed.overrideComponent(CanvasImageRendererComponent, {
      set: {imports: [IconButtonStubComponent, IconStubComponent, TranslocoPipe]},
    });
    await TestBed.compileComponents();
    fixture = TestBed.createComponent(CanvasImageRendererComponent);
    // Signal inputs carry no metadata in this pipeline, so a binding cannot
    // set them: the fields are replaced before the first change detection.
    src = signal('/content/chart.png?v=1');
    sourceKey = signal('workspace_file:output/chart.png');
    const inputs = fixture.componentInstance as unknown as Record<string, WritableSignal<string>>;
    inputs['src'] = src;
    inputs['alt'] = signal('A chart');
    inputs['sourceKey'] = sourceKey;
    fixture.detectChanges();
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    TestBed.resetTestingModule();
  });

  function root(): HTMLElement {
    return fixture.nativeElement as HTMLElement;
  }

  function image(): HTMLImageElement {
    return root().querySelector('img') as HTMLImageElement;
  }

  function stage(): HTMLElement {
    return root().querySelector('.image-stage') as HTMLElement;
  }

  function readout(): string {
    return (root().querySelector('.zoom-value-text')?.textContent ?? '').trim();
  }

  function button(label: string): HTMLButtonElement {
    return root().querySelector(`button[aria-label="${label}"]`) as HTMLButtonElement;
  }

  function press(label: string): void {
    button(label).click();
    fixture.detectChanges();
  }

  /** The stage's content box, as the browser reports it. */
  function resizeStage(width: number, height: number): void {
    const entry = {contentRect: {width, height}} as unknown as ResizeObserverEntry;
    for (const callback of resizeCallbacks) callback([entry], {} as ResizeObserver);
    fixture.detectChanges();
  }

  function loadImage(naturalWidth: number, naturalHeight: number): void {
    const element = image();
    Object.defineProperty(element, 'naturalWidth', {configurable: true, value: naturalWidth});
    Object.defineProperty(element, 'naturalHeight', {configurable: true, value: naturalHeight});
    element.dispatchEvent(new Event('load'));
    fixture.detectChanges();
  }

  it('opens fitted: the stylesheet sizes the image and nothing sets a width', () => {
    expect(observed).toEqual([stage()]);
    expect(stage().classList.contains('image-stage--fit')).toBe(true);
    expect(image().style.width).toBe('');
    expect(readout()).toBe('Fit');
    expect(button('Fit to pane').disabled).toBe(true);
    // Unmeasured, there is no scale to step from.
    expect(button('Zoom in').disabled).toBe(true);
    expect(button('Zoom out').disabled).toBe(true);
  });

  it('reads the fitted percent once the image and the stage are measured', () => {
    resizeStage(545, 750);
    loadImage(2000, 1100);

    expect(readout()).toBe('Fit (27%)');
    expect(image().style.width).toBe('');
    expect(button('Zoom in').disabled).toBe(false);
    expect(button('Zoom out').disabled).toBe(false);
  });

  it('follows the stage when the pane is resized, by width or by height', () => {
    loadImage(2000, 1100);
    resizeStage(545, 750);
    expect(readout()).toBe('Fit (27%)');

    // The split divider is dragged: a wider pane.
    resizeStage(1000, 750);
    expect(readout()).toBe('Fit (50%)');

    // A wide, short window: the height is the tighter side.
    resizeStage(2520, 770);
    expect(readout()).toBe('Fit (70%)');

    // More room than the image needs: natural size, never larger.
    resizeStage(2520, 1400);
    expect(readout()).toBe('Fit (100%)');
  });

  it('keeps a small image at its natural size', () => {
    resizeStage(545, 750);
    loadImage(300, 200);

    expect(readout()).toBe('Fit (100%)');
    expect(image().style.width).toBe('');
  });

  it('zooms from the fitted scale in fractions of the natural size', () => {
    resizeStage(545, 750);
    loadImage(2000, 1100);

    press('Zoom in');
    expect(readout()).toBe('50%');
    expect(image().style.width).toBe('1000px');
    expect(stage().classList.contains('image-stage--fit')).toBe(false);
    expect(button('Fit to pane').disabled).toBe(false);

    press('Zoom in');
    press('Zoom in');
    expect(readout()).toBe('100%');
    expect(image().style.width).toBe('2000px');

    press('Zoom out');
    expect(readout()).toBe('75%');
    expect(image().style.width).toBe('1500px');
  });

  it('steps down from the fitted scale to the stop below it', () => {
    resizeStage(545, 750);
    loadImage(2000, 1100);

    press('Zoom out');
    expect(readout()).toBe('25%');
    expect(image().style.width).toBe('500px');
    expect(button('Zoom out').disabled).toBe(true);
  });

  it('returns to the fitted size with the Fit button', () => {
    resizeStage(545, 750);
    loadImage(2000, 1100);
    press('Zoom in');

    press('Fit to pane');
    expect(readout()).toBe('Fit (27%)');
    expect(image().style.width).toBe('');
    expect(stage().classList.contains('image-stage--fit')).toBe(true);
    expect(button('Fit to pane').disabled).toBe(true);
  });

  it('keeps an explicit zoom while the pane is resized', () => {
    resizeStage(545, 750);
    loadImage(2000, 1100);
    press('Zoom in');

    resizeStage(1200, 900);
    expect(readout()).toBe('50%');
    expect(image().style.width).toBe('1000px');
  });

  it('keeps the zoom when the same file is refreshed and refits a replacement', () => {
    resizeStage(545, 750);
    loadImage(2000, 1100);
    press('Zoom in');

    src.set('/content/chart.png?v=2');
    fixture.detectChanges();
    loadImage(2400, 1100);
    expect(readout()).toBe('50%');
    expect(image().style.width).toBe('1200px');

    sourceKey.set('workspace_file:output/other.png');
    src.set('/content/other.png?v=1');
    fixture.detectChanges();
    loadImage(800, 400);
    expect(readout()).toBe('Fit (68%)');
    expect(image().style.width).toBe('');
  });

  it('reserves the width of the longest readout', () => {
    const widest = root().querySelector('.zoom-value-widest') as HTMLElement;
    expect(widest.textContent?.trim()).toBe('Fit (100%)');
    expect(widest.getAttribute('aria-hidden')).toBe('true');
  });

  it('ignores the empty box a hidden pane reports', () => {
    resizeStage(545, 750);
    loadImage(2000, 1100);

    resizeStage(0, 0);
    expect(readout()).toBe('Fit (27%)');
  });

  it('stops observing the stage when it is destroyed', () => {
    fixture.destroy();
    expect(disconnects).toBe(1);
  });
});
