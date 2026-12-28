import {JsonPipe} from '@angular/common';
import {provideHttpClient} from '@angular/common/http';
import {NO_ERRORS_SCHEMA, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {RouterLink, provideRouter} from '@angular/router';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {provideTranslocoLocale} from '@jsverse/transloco-locale';
import {afterEach, describe, expect, it} from 'vitest';
import en from '../../../assets/i18n/en.json';
import {KnowledgeDatePipe} from './knowledge-date.pipe';
import {KnowledgeNoteComponent} from './knowledge-note.component';

describe('Note actions', () => {
  afterEach(() => TestBed.resetTestingModule());

  it.each([[false, false], [true, false], [false, true], [true, true]])(
    'uses independent edit and delete rights (%s, %s), including on a charter',
    async (can_edit, can_delete) => {
      TestBed.configureTestingModule({
        imports: [TranslocoTestingModule.forRoot({
          langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true,
        })],
        providers: [provideTranslocoLocale(), provideRouter([]), provideHttpClient()],
      }).overrideComponent(KnowledgeNoteComponent, {set: {
        imports: [TranslocoPipe, RouterLink, JsonPipe, KnowledgeDatePipe],
        styleUrl: undefined, schemas: [NO_ERRORS_SCHEMA],
      }});
      const fixture = TestBed.createComponent(KnowledgeNoteComponent);
      const note = signal({
        id: 'soup', kb_id: 'garden', type: 'charter', status: 'active', tags: ['peas'],
        title: 'Soup', path: 'knowledge/recipes/soup.md', modified_at: '2026-12-28T11:01:00', description: 'Lunch', properties: {season: 'summer'},
        index: {text: 'pending'}, access: {can_edit, can_delete}, links: {
          incoming: [{id: 'herbs', title: 'Herbs'}], outgoing: [{id: 'mint', title: 'Mint'}],
        },
      });
      Object.assign(fixture.componentInstance, {note});
      fixture.detectChanges();
      await fixture.whenStable();
      fixture.detectChanges();
      const host: HTMLElement = fixture.nativeElement;
      expect(!!host.querySelector('.edit')).toBe(can_edit);
      expect(!!host.querySelector('app-select')).toBe(can_edit);
      expect(!!host.querySelector('app-menu')).toBe(can_edit || can_delete);
      expect(host.textContent?.includes(en.knowledge.move)).toBe(can_edit);
      expect(host.textContent?.includes(en.knowledge.delete)).toBe(can_delete);
      expect(host.textContent).toContain(en.knowledge.history);
      expect(host.textContent).toContain('Links and search will follow in a moment');
      expect(host.querySelector('.location')?.textContent).toContain('knowledge/recipes/soup.md');
      expect(host.querySelector('time')?.textContent).toContain('28 Dec 2026, 11:01');
      expect(host.querySelector('td')?.textContent).toContain('summer');
      expect(Array.from(host.querySelectorAll('.links a'), a => a.getAttribute('href'))).toEqual([
        '/projects/garden?tab=knowledge&note=herbs', '/projects/garden?tab=knowledge&note=mint',
      ]);
    });
});
