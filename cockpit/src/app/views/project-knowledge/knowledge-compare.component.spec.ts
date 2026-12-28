import {NO_ERRORS_SCHEMA, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {afterEach, describe, expect, it} from 'vitest';
import en from '../../../assets/i18n/en.json';
import {KnowledgeCompareComponent} from './knowledge-compare.component';

describe('Note comparison', () => {
  afterEach(() => TestBed.resetTestingModule());

  it('shows only differences until the limit requires both full texts', async () => {
    TestBed.configureTestingModule({
      imports: [TranslocoTestingModule.forRoot({
        langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true,
      })],
    }).overrideComponent(KnowledgeCompareComponent, {set: {
      imports: [TranslocoPipe], styleUrl: undefined, schemas: [NO_ERRORS_SCHEMA],
    }});
    const fixture = TestBed.createComponent(KnowledgeCompareComponent);
    const before = signal('Soup');
    Object.assign(fixture.componentInstance, {before, after: signal('Broth')});
    fixture.detectChanges();
    await fixture.whenStable();
    const host: HTMLElement = fixture.nativeElement;
    expect(host.querySelectorAll('pre')).toHaveLength(0);
    expect(host.querySelectorAll('.diff .line')).toHaveLength(2);
    before.set('Soup'.repeat(31000));
    fixture.detectChanges();
    expect(host.querySelector('.diff')).toBeNull();
    expect(Array.from(host.querySelectorAll('pre'), el => el.textContent)).toEqual([before(), 'Broth']);
    expect(host.textContent).toContain(en.knowledge.diffLimit);
    before.set('Broth');
    fixture.detectChanges();
    expect(host.querySelector('pre, .diff')).toBeNull();
    expect(host.textContent).toContain(en.knowledge.sameText);
    before.set('Broth\n');
    fixture.detectChanges();
    expect(host.textContent).toContain('Only the final line break differs.');
    before.set('Broth\r\n');
    fixture.detectChanges();
    expect(host.textContent).toContain('Only the final line break differs.');
  });

  it('keeps three lines on both sides, expands one fold and resets on a new comparison', () => {
    const view = TestBed.runInInjectionContext(() => new KnowledgeCompareComponent());
    const text = (change: string) => Array.from({length: 37}, (_, i) =>
      i === 9 || i === 28 ? change : i === 8 ? '' : String(i)).join('\n');
    const before = signal(text('cold'));
    Object.assign(view, {before, after: signal(text('warm'))});
    const rows = () => view.diff()?.map(row => row.type === 'fold' ? row.lines.length : row.text);
    expect(rows()).toEqual([6, '6', '7', '', 'cold', 'warm', '10', '11', '12', 12,
      '25', '26', '27', 'cold', 'warm', '29', '30', '31', 5]);
    view.expand(9);
    expect(rows()?.slice(8, 22)).toEqual(Array.from({length: 14}, (_, i) => String(i + 12)));
    expect(rows()?.at(-1)).toBe(5);
    before.set(text('hot'));
    expect(rows()?.[9]).toBe(12);
    before.set(text('warm'));
    expect(rows()).toEqual([]);
    before.set('soup'.repeat(50000));
    expect(rows()).toBeUndefined();
    expect(view.diff()).toBeNull();
  });
});
