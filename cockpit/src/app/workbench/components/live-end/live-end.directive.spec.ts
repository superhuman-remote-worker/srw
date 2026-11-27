import {beforeEach, describe, expect, it} from 'vitest';
import {ElementRef, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {LiveEndDirective, LiveEndSource} from './live-end.directive';
import type {LiveEdge, LiveEndProbe} from '../../../core/services/keyset-trace';

/** A list source that records what the directive asks of it. */
class FakeSource implements LiveEndSource {
  readonly rows = signal<number[]>([1, 2, 3]);
  readonly liveEdge = signal<LiveEdge>('bottom');
  probe: LiveEndProbe | null = null;
  shown = 0;
  setLiveEndProbe(probe: LiveEndProbe | null): void {
    this.probe = probe;
  }
  showNew(): void {
    this.shown++;
  }
}

/**
 * jsdom lays nothing out, so the list's scroll metrics are set by hand:
 * 1000px of rows in a 200px window.
 */
function metrics(el: HTMLElement, scrollTop: number, scrollHeight = 1000): void {
  Object.defineProperty(el, 'scrollHeight', {configurable: true, value: scrollHeight});
  Object.defineProperty(el, 'clientHeight', {configurable: true, value: 200});
  el.scrollTop = scrollTop;
}

describe('LiveEndDirective', () => {
  let source: FakeSource;
  let list: HTMLElement;
  let directive: LiveEndDirective;

  /** Run the directive's effects and the render hooks they asked for. */
  const render = () => TestBed.tick();

  beforeEach(() => {
    source = new FakeSource();
    list = document.createElement('div');
    TestBed.configureTestingModule({
      providers: [{provide: ElementRef, useValue: new ElementRef(list)}],
    });
    directive = TestBed.runInInjectionContext(() => new LiveEndDirective());
    // Signal inputs cannot be bound in this pipeline (see
    // ui/expander/expander.component.spec.ts), so the input is put on the
    // instance before its effects first run, and the scroll listener is
    // called directly.
    Object.defineProperty(directive, 'source', {value: signal<LiveEndSource | null>(source)});
    render();
  });

  it('answers the source from the scroll position, per edge', () => {
    expect(source.probe).not.toBeNull();
    metrics(list, 800); // 1000 - 800 - 200 = 0 from the bottom
    expect(source.probe!()).toBe(true);
    metrics(list, 400);
    expect(source.probe!()).toBe(false);

    source.liveEdge.set('top');
    expect(source.probe!()).toBe(false);
    metrics(list, 10);
    expect(source.probe!()).toBe(true);
  });

  it('a reader at the bottom stays at the bottom when rows render', () => {
    metrics(list, 800);
    expect(source.probe!()).toBe(true); // the tail asks, then adds rows
    source.rows.set([1, 2, 3, 4, 5]);
    metrics(list, 800, 1400); // the list grew under them
    render();
    expect(list.scrollTop).toBe(1400);
  });

  it('a reader who scrolled away is not moved when rows render', () => {
    metrics(list, 300);
    expect(source.probe!()).toBe(false);
    source.rows.set([1, 2, 3, 4, 5]);
    metrics(list, 300, 1400);
    render();
    expect(list.scrollTop).toBe(300);
  });

  it('a reader who leaves the live end after being asked is not pulled back', () => {
    metrics(list, 800);
    expect(source.probe!()).toBe(true);
    metrics(list, 300);
    directive.onScroll();
    source.rows.set([1, 2, 3, 4]);
    metrics(list, 300, 1300);
    render();
    expect(list.scrollTop).toBe(300);
    expect(source.shown).toBe(0);
  });

  it('scrolling back to the live end shows what waited there', () => {
    metrics(list, 300);
    directive.onScroll();
    expect(source.shown).toBe(0);
    metrics(list, 790);
    directive.onScroll();
    expect(source.shown).toBe(1);
  });

  it('jump() shows the new rows and goes to the live end, top or bottom', () => {
    metrics(list, 300);
    directive.jump();
    expect(source.shown).toBe(1);
    expect(list.scrollTop).toBe(1000);

    source.liveEdge.set('top');
    metrics(list, 500);
    directive.jump();
    expect(list.scrollTop).toBe(0);
    // The held rows render above the reader; the list stays pinned to the top.
    source.rows.set([9, 8, 7, 3, 2, 1]);
    metrics(list, 400, 1600); // as if the browser had kept the old rows in view
    render();
    expect(list.scrollTop).toBe(0);
  });

  it('gives the probe back when the list goes away', () => {
    TestBed.resetTestingModule();
    expect(source.probe).toBeNull();
  });

  it('does nothing before its source is bound', () => {
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({
      providers: [{provide: ElementRef, useValue: new ElementRef(list)}],
    });
    const unbound = TestBed.runInInjectionContext(() => new LiveEndDirective());
    expect(() => {
      render();
      unbound.onScroll();
      unbound.jump();
    }).not.toThrow();
  });
});
