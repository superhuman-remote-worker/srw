import {CUSTOM_ELEMENTS_SCHEMA, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {expect, it} from 'vitest';
import de from '../../../assets/i18n/de-DE.json';
import {VoiceUse} from '../../core/models/voice.model';
import {VoiceUsesComponent} from './voice-uses.component';

it('names what speaks with a voice, a default as its row in Admin → Defaults', () => {
  TestBed.configureTestingModule({
    imports: [VoiceUsesComponent, TranslocoTestingModule.forRoot({langs: {de}, translocoConfig: {availableLangs: ['de'], defaultLang: 'de'}})],
  });
  TestBed.overrideComponent(VoiceUsesComponent, {set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]}});
  TestBed.inject(TranslocoService).setTranslation(de, 'de');
  const fixture = TestBed.createComponent(VoiceUsesComponent);
  const uses: VoiceUse[] = [
    {type: 'automation', id: 'a-1', label: 'Empfang'}, {type: 'default', id: 'live_voice_fallback', label: 'Backup voice'},
    {type: 'default', id: 'a_later_one', label: 'Something later'}, {type: 'a_later_type', id: 'x', label: 'Seestraße'},
  ];
  Object.defineProperty(fixture.componentInstance, 'uses', {value: signal(uses)});
  fixture.detectChanges();
  const lines = Array.from((fixture.nativeElement as HTMLElement).querySelectorAll('li')).map((li) => {
    const type = li.querySelector('.type')!.textContent!;
    return [type, li.textContent!.trim().slice(type.length).trim()];
  });
  expect(lines).toEqual([['Automation', 'Empfang'], ['Systemstandard', 'Ersatzstimme'], ['Systemstandard', 'Something later'], ['a_later_type', 'Seestraße']]);
});
