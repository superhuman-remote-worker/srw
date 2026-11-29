import {Component, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoTestingModule} from '@jsverse/transloco';
import {afterEach, describe, expect, it} from 'vitest';
import {ThemeService} from '../../core/services/theme.service';
import {
  CanvasHtmlRendererComponent,
  CanvasInteractiveHtmlRendererComponent,
} from './canvas-renderers.component';
import {buildCanvasFrameWrapper} from './canvas-rendering';

const PAGE = '<!doctype html><html><head></head><body><p>Hi</p></body></html>';

@Component({
  standalone: true,
  imports: [CanvasHtmlRendererComponent, CanvasInteractiveHtmlRendererComponent],
  template: `
    <app-canvas-html-renderer [content]="page" title="Strict" />
    <app-canvas-interactive-html-renderer [content]="page" title="Interactive" />
  `,
})
class Host {
  page = PAGE;
}

describe('Canvas HTML frames follow the Cockpit theme (canvas_native_visuals part 4)', () => {
  afterEach(() => TestBed.resetTestingModule());

  function setup() {
    const resolved = signal<'senate' | 'travertine'>('travertine');
    TestBed.configureTestingModule({
      imports: [
        Host,
        TranslocoTestingModule.forRoot({
          langs: {en: {}},
          translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
        }),
      ],
      providers: [{provide: ThemeService, useValue: {resolved}}],
    });
    const fixture = TestBed.createComponent(Host);
    fixture.detectChanges();
    const frames = () =>
      Array.from(fixture.nativeElement.querySelectorAll('iframe')) as HTMLIFrameElement[];
    return {fixture, resolved, frames};
  }

  it('sets the frames colour scheme from the resolved theme, live, without a new srcdoc', () => {
    const {fixture, resolved, frames} = setup();
    expect(frames()).toHaveLength(2);
    const before = frames().map(frame => frame.getAttribute('srcdoc'));
    for (const frame of frames()) expect(frame.style.colorScheme).toBe('light');

    resolved.set('senate');
    fixture.detectChanges();

    for (const frame of frames()) expect(frame.style.colorScheme).toBe('dark');
    expect(frames().map(frame => frame.getAttribute('srcdoc'))).toEqual(before);
  });

  it('paints the wrapper with the system canvas colour, never white', () => {
    for (const allowScripts of [true, false]) {
      const result = buildCanvasFrameWrapper(PAGE, 'Page', allowScripts);
      expect(result.errorCode).toBeNull();
      expect(result.html).not.toMatch(/#fff|white/i);
      expect(result.html).toContain(':root{color-scheme:light dark}');
      expect(result.html).toContain('background:Canvas');
    }
  });
});
