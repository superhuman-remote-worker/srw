import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import {of, Subject, throwError} from 'rxjs';
import en from '../../../../assets/i18n/en.json';
import de from '../../../../assets/i18n/de-DE.json';
import {AdminProvidersService, EmbeddingChoice} from '../../../core/services/admin-providers.service';
import {DefaultEmbeddingComponent} from './default-embedding.component';

const rows = [
  {id: 'n', model_id: 'text', display_label: 'Notes', capabilities: ['embedding']},
  {id: 'p', model_id: 'pics', display_label: 'Pictures', capabilities: ['media_embedding']},
  {id: 's', model_id: 'shared', display_label: 'Both', capabilities: ['media_embedding', 'embedding']},
].map(r => ({...r, provider_kind: 'endpoint', provider_ref: 'ep'}));

function choice(text = 'text', pictures: string | null = null): EmbeddingChoice {
  return {
    text, pictures, mode: !pictures ? 'text' : text === pictures ? 'one' : 'two',
    pictures_outside: pictures ? true : null,
    notes: {notes: 2140, knowledge_bases: 12, waiting: 0},
  };
}

function setup(language = 'en', initial = choice()) {
  const request = (text?: string, pictures?: string | null) => of(choice(text, pictures));
  const admin = {
    embeddingChoice: vi.fn(request).mockReturnValueOnce(of(initial)),
    saveEmbeddingChoice: vi.fn(request),
    systemEndpoints: signal([{id: 'ep', base_url: 'https://photos.example.org/v1'}]),
    helmManaged: signal(null),
  };
  TestBed.configureTestingModule({
    imports: [
      DefaultEmbeddingComponent,
      TranslocoTestingModule.forRoot({
        langs: {en, 'de-DE': de},
        translocoConfig: {availableLangs: ['en', 'de-DE'], defaultLang: language},
      }),
    ],
    providers: [{provide: AdminProvidersService, useValue: admin}],
  });
  TestBed.overrideComponent(DefaultEmbeddingComponent, {
    set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]},
  });
  const fixture = TestBed.createComponent(DefaultEmbeddingComponent);
  const component = fixture.componentInstance;
  const catalog = signal(rows);
  Object.assign(component, {rows: catalog});
  fixture.detectChanges();
  const el = fixture.nativeElement as HTMLElement;
  const clickMode = (i: number) => {
    component.mode.set(component.modes[i]);
    fixture.detectChanges();
  };
  const pick = (kind: string, value: string) => {
    if (kind === 'text') component.chooseText(value);
    else component.separate.set(value);
    fixture.detectChanges();
  };
  return {fixture, el, clickMode, pick, admin, catalog, save: el.querySelector<HTMLButtonElement>('app-button')!};
}

describe('Search in notes and pictures', () => {
  beforeAll(async () => { await ɵresolveComponentResources(() => Promise.resolve('')); });

  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it('refreshes both queues for a saved choice until all vectors are current', () => {
    vi.useFakeTimers();
    const saved = {...choice('shared', 'shared'), pictures_waiting: 120,
      notes: {notes: 1040, knowledge_bases: 12, waiting: 550}};
    const {fixture, el, admin} = setup('en', saved);
    const tick = () => { vi.advanceTimersByTime(30_000); fixture.detectChanges(); };
    expect(el.textContent).toContain('1,590 notes and 120 pictures are still waiting for new vectors');
    const visible = vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('hidden');
    tick();
    expect(admin.embeddingChoice).toHaveBeenCalledOnce();
    visible.mockReturnValue('visible');
    const ready = {...saved, pictures_waiting: 0, notes: {notes: 0, knowledge_bases: 0, waiting: 0}};
    admin.embeddingChoice.mockReturnValueOnce(of({...ready, pictures_waiting: 12})).mockReturnValueOnce(of(ready));
    tick();
    expect(el.textContent).toContain('12 pictures');
    expect(el.textContent).not.toContain('1,590');
    tick();
    expect(el.textContent).not.toContain('waiting');
    tick();
    expect(admin.embeddingChoice).toHaveBeenCalledTimes(3);
  });

  it('only offers shared models for one and shows both consequences before the write', () => {
    const {fixture, el, clickMode, pick, admin, save} = setup();
    clickMode(2);
    expect(Array.from(el.querySelectorAll('option'), o => o.value)).toEqual(['', 'shared']);
    pick('text', 'shared');
    expect(el.textContent).toContain('2,140 notes in 12 knowledge bases');
    expect(el.textContent).toContain('Every picture is sent to photos.example.org, outside your network.');
    expect(admin.saveEmbeddingChoice).not.toHaveBeenCalled();
    save.dispatchEvent(new CustomEvent('clicked'));
    fixture.detectChanges();
    expect(admin.saveEmbeddingChoice).toHaveBeenCalledExactlyOnceWith('shared', 'shared');
    expect(el.textContent).not.toContain('2,140 notes in 12');
    expect(el.textContent).toContain('2,140 notes');
    clickMode(0);
    save.dispatchEvent(new CustomEvent('clicked'));
    expect(admin.saveEmbeddingChoice).toHaveBeenLastCalledWith('shared', null);
  });

  it('leaves the notes alone, shows the destination in German, and reports a refusal', () => {
    const {fixture, el, clickMode, pick, admin, save} = setup('de-DE');
    clickMode(1);
    pick('pictures', 'pics');
    expect(el.textContent).toContain('Jedes Bild wird an photos.example.org');
    expect(el.textContent).not.toContain('2.140');
    admin.saveEmbeddingChoice.mockReturnValueOnce(throwError(() => ({error: {detail: 'Wrong model'}})));
    save.dispatchEvent(new CustomEvent('clicked'));
    fixture.detectChanges();
    expect(admin.saveEmbeddingChoice).toHaveBeenCalledExactlyOnceWith('text', 'pics');
    expect(el.textContent).toContain('Wrong model');
    expect(save.disabled).toBe(false);
  });

  it('cancels the old preview and cannot save while a newer one is pending', () => {
    const {el, fixture, clickMode, pick, admin, save} = setup();
    const first = new Subject<EmbeddingChoice>();
    const second = new Subject<EmbeddingChoice>();
    admin.embeddingChoice.mockReturnValueOnce(first).mockReturnValueOnce(second);
    clickMode(1);
    pick('pictures', 'pics');
    pick('pictures', 'shared');
    first.next(choice('text', 'pics'));
    fixture.detectChanges();
    expect(save.disabled).toBe(true);
    second.next({...choice('text', 'shared'), pictures_outside: false});
    fixture.detectChanges();
    expect(el.textContent).not.toContain('outside your network');
    save.dispatchEvent(new CustomEvent('clicked'));
    expect(admin.saveEmbeddingChoice).toHaveBeenCalledExactlyOnceWith('text', 'shared');
  });

  it('links to the catalog when no picture model is available', () => {
    const {el, fixture, catalog} = setup();
    catalog.set(rows.slice(0, 1));
    fixture.detectChanges();
    expect(el.querySelector('a')?.getAttribute('href')).toBe('/admin/models?tab=catalog');
    expect(fixture.componentInstance.unavailable('two')).toBe(true);
    expect(fixture.componentInstance.unavailable('one')).toBe(true);
  });
});
