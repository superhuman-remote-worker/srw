import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import de from '../../../assets/i18n/de-DE.json';
import en from '../../../assets/i18n/en.json';
import {VoiceTextFieldComponent} from './voice-text-field.component';

describe('VoiceTextFieldComponent', () => {
  beforeAll(() => ɵresolveComponentResources(() => Promise.resolve('')));
  afterEach(() => TestBed.resetTestingModule());

  function mount(value: string, {error = '', locale = 'en', disabled = false} = {}) {
    TestBed.configureTestingModule({imports: [VoiceTextFieldComponent, TranslocoTestingModule.forRoot({
      langs: {en, 'de-DE': de}, translocoConfig: {availableLangs: ['en', 'de-DE'], defaultLang: locale}})]});
    TestBed.overrideComponent(VoiceTextFieldComponent, {set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]}});
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setTranslation(de, 'de-DE');
    transloco.setActiveLang(locale);
    const fixture = TestBed.createComponent(VoiceTextFieldComponent);
    const inputs = {label: 'How it speaks', info: 'Tone and length.', placeholder: 'For example: calm', value, error, disabled};
    for (const [name, given] of Object.entries(inputs)) Object.defineProperty(fixture.componentInstance, name, {value: signal(given)});
    const edited = vi.fn();
    fixture.componentInstance.edited.subscribe(edited);
    fixture.detectChanges();
    const root = fixture.nativeElement as HTMLElement;
    return {
      fixture, root, edited,
      field: root.querySelector('app-form-field') as unknown as {hint: string; error: string},
      area: root.querySelector('app-textarea') as HTMLElement & {invalid: boolean; placeholder: string},
    };
  }

  it('counts what is typed in the language of the page', () => {
    expect(mount('x'.repeat(1234)).field).toMatchObject({hint: '1,234 of 48,000 characters. All texts of a talk share them.', error: ''});
    TestBed.resetTestingModule();
    expect(mount('x'.repeat(1234), {locale: 'de-DE'}).field.hint)
      .toBe('1.234 von 48.000 Zeichen. Alle Texte eines Gesprächs teilen sie sich.');
  });

  it('says how much is too much, and lets the server speak first', () => {
    const long = mount('x'.repeat(48_012));
    expect(long.field.error).toBe('48,012 of 48,000 characters: 12 too many. All texts of a talk share them.');
    expect(long.area.invalid).toBe(true);
    TestBed.resetTestingModule();
    expect(mount('x'.repeat(48_012), {error: '700 characters too long.'}).field.error).toBe('700 characters too long.');
    TestBed.resetTestingModule();
    expect(mount('x'.repeat(48_000)).area.invalid).toBe(false);
  });

  it('gives an example only to somebody who can write one', () => {
    expect(mount('').area.placeholder).toBe('For example: calm');
    TestBed.resetTestingModule();
    expect(mount('', {disabled: true}).area.placeholder).toBe('');
  });

  it('opens what belongs here with the info button, and hands every key stroke on', () => {
    const {fixture, root, area, edited} = mount('');
    const button = root.querySelector<HTMLButtonElement>('button')!;
    const info = root.querySelector<HTMLElement>(`#${button.getAttribute('aria-controls')}`)!;
    expect([button.getAttribute('aria-expanded'), info.hidden]).toEqual(['false', true]);
    expect(button.getAttribute('aria-label')).toBe('About “How it speaks”');
    button.click();
    fixture.detectChanges();
    expect([button.getAttribute('aria-expanded'), info.hidden]).toEqual(['true', false]);
    expect(info.textContent).toBe('Tone and length.');
    area.dispatchEvent(Object.assign(new Event('valueChange'), {detail: 'a'}));
    expect(edited).toHaveBeenCalledOnce();
  });
});
