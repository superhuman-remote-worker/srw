import { CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources } from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { TranslocoModule, TranslocoService, TranslocoTestingModule } from '@jsverse/transloco';
import { readFileSync } from 'node:fs';
import { afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import de from '../../../assets/i18n/de-DE.json';
import en from '../../../assets/i18n/en.json';
import { liveSessionEventFixture as event } from '../../core/models/fixtures/live-session.fixture';
import { LiveSessionEvent } from '../../core/models/live-session.model';
import { projectCallTimeline } from './live-session-timeline';
import { LiveTranscriptComponent } from './live-transcript.component';

const TEMPLATE = readFileSync('src/app/views/jobs/live-transcript.component.html', 'utf8');

describe('LiveTranscriptComponent', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources((url) =>
      Promise.resolve(url.endsWith('.html') ? TEMPLATE : ''),
    );
  });
  beforeEach(() => {
    TestBed.overrideComponent(LiveTranscriptComponent, {
      set: {
        template: TEMPLATE,
        templateUrl: undefined,
        styleUrl: undefined,
        styleUrls: [],
        styles: [],
        imports: [TranslocoModule],
        schemas: [CUSTOM_ELEMENTS_SCHEMA],
      },
    });
  });
  afterEach(() => TestBed.resetTestingModule());

  function mount(rows: LiveSessionEvent[] = [], { locale = 'en', ownTalk = false, emptyText = '' } = {}) {
    TestBed.configureTestingModule({
      imports: [
        LiveTranscriptComponent,
        TranslocoTestingModule.forRoot({
          langs: { en, 'de-DE': de },
          translocoConfig: { availableLangs: ['en', 'de-DE'], defaultLang: locale },
        }),
      ],
    });
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setTranslation(de, 'de-DE');
    transloco.setActiveLang(locale);
    const fixture = TestBed.createComponent(LiveTranscriptComponent);
    const component = fixture.componentInstance;
    const timeline = signal(projectCallTimeline(rows).timeline);
    // Vitest JIT cannot bind initializer-based inputs and queries.
    Object.defineProperty(component, 'timeline', { value: timeline });
    Object.defineProperty(component, 'ownTalk', { value: signal(ownTalk) });
    Object.defineProperty(component, 'emptyText', { value: signal(emptyText) });
    fixture.detectChanges();
    const root = fixture.nativeElement as HTMLElement;
    Object.defineProperty(component, 'transcript', {
      value: signal({ nativeElement: root.querySelector('.session-transcript') }),
    });
    const show = (next: LiveSessionEvent[]) => {
      timeline.set(projectCallTimeline(next).timeline);
      fixture.detectChanges();
    };
    return { fixture, component, root, show };
  }

  it('renders consecutive fragments as one bubble and labels both speakers', () => {
    const { root } = mount([
      event(1, { text: 'Haben Sie ein Schwimm' }),
      event(2, { text: 'bad?' }),
      event(3, { speaker: 'assistant', text: 'Ich frage nach.' }),
    ]);
    const bubbles = root.querySelectorAll('.transcript-bubble');
    expect(bubbles).toHaveLength(2);
    expect(bubbles[0].textContent).toContain('Haben Sie ein Schwimmbad?');
    expect(bubbles[0].textContent).toContain('Caller');
    expect(root.querySelector('.transcript-bubble--assistant')?.textContent).toContain(
      'Voice assistant',
    );
    expect([...bubbles].map((bubble) => bubble.classList.contains('transcript-bubble--right'))).toEqual(
      [false, true],
    );
  });

  it("shows one's own talk like a chat: You on the right", () => {
    const { root } = mount(
      [event(1, { text: 'Ist das Bad offen?' }), event(2, { speaker: 'assistant', text: 'Ja.' })],
      { ownTalk: true, locale: 'de-DE' },
    );
    const bubbles = [...root.querySelectorAll('.transcript-bubble')];
    expect(bubbles[0].querySelector('.speaker-label')?.textContent).toBe('Sie');
    expect(bubbles[1].querySelector('.speaker-label')?.textContent).toBe('Sprachassistent');
    expect(bubbles.map((bubble) => bubble.classList.contains('transcript-bubble--right'))).toEqual([
      true,
      false,
    ]);
  });

  it('updates the inline back-office card when a linked answer arrives', () => {
    const rows = [
      event(1, { kind: 'delegation', delegation_id: 'd-1' }),
      event(2, { kind: 'question', delegation_id: 'd-1', payload: { request: 'Therapiebecken?' } }),
    ];
    const { root, show } = mount(rows);
    expect(root.querySelectorAll('.backoffice-card')).toHaveLength(1);
    expect(root.querySelector('.backoffice-card')?.getAttribute('data-state')).toBe('pending');
    show([...rows, event(3, { kind: 'answer', delegation_id: 'd-1', text: 'Ja, täglich geöffnet.' })]);
    expect(root.querySelectorAll('.backoffice-card')).toHaveLength(1);
    expect(root.querySelector('.backoffice-card')?.getAttribute('data-state')).toBe('answered');
    expect(root.querySelector('.backoffice-response')?.textContent).toContain('Ja, täglich geöffnet.');
  });

  it('renders fallback, follow-up and steering text in German', () => {
    const { root } = mount(
      [
        event(1, { kind: 'question', delegation_id: 'a', text: 'Termin?' }),
        event(2, { kind: 'fallback', delegation_id: 'a', text: 'Wir rufen zurück.' }),
        event(3, { kind: 'question', delegation_id: 'b', payload: { request: 'Kosten?' } }),
        event(4, { kind: 'follow_up', delegation_id: 'b', text: 'Kosten ermitteln' }),
        event(5, { kind: 'instruction', speaker: 'job', text: 'Höflich bleiben.' }),
      ],
      { locale: 'de-DE' },
    );
    expect(root.textContent).toContain('Rückfrage an das Backoffice');
    expect(root.textContent).toContain('Notiert');
    expect(root.textContent).toContain('Follow-up');
    expect(root.querySelector('.system-line')?.textContent).toContain('Steuerung:');
  });

  it('pauses scroll following when the reader scrolls up, then jumps to latest', () => {
    const { fixture, component, root, show } = mount([event(1)]);
    const transcript = root.querySelector('.session-transcript') as HTMLElement;
    Object.defineProperty(transcript, 'scrollHeight', { value: 1000, configurable: true });
    Object.defineProperty(transcript, 'clientHeight', { value: 200 });
    transcript.scrollTop = 300;
    transcript.dispatchEvent(new Event('scroll'));
    expect(component.following()).toBe(false);
    show([event(1), event(2)]);
    expect(transcript.scrollTop).toBe(300);
    expect(root.querySelector('.jump-latest')).not.toBeNull();
    root.querySelector('.jump-latest app-button')?.dispatchEvent(new CustomEvent('clicked'));
    fixture.detectChanges();
    expect(component.following()).toBe(true);
    expect(transcript.scrollTop).toBe(1000);
    expect(root.querySelector('.jump-latest')).toBeNull();
  });

  it('automatically follows new transcript text while the reader is at the bottom', () => {
    const { root, show } = mount([event(1)]);
    const transcript = root.querySelector('.session-transcript') as HTMLElement;
    Object.defineProperty(transcript, 'scrollHeight', { value: 1000 });
    show([event(1), event(2)]);
    expect(transcript.scrollTop).toBe(1000);
  });

  it('renders transcript text as text, including untrusted markup', () => {
    const { root } = mount([event(1, { text: '<img src=x onerror=alert(1)>' })]);
    expect(root.querySelector('.transcript-bubble')?.textContent).toContain(
      '<img src=x onerror=alert(1)>',
    );
    expect(root.querySelector('img')).toBeNull();
  });

  it('says why there is nothing to read', () => {
    const { root } = mount([], { emptyText: 'Nothing was said yet.' });
    expect(root.querySelector('.transcript-empty')?.textContent).toBe('Nothing was said yet.');
  });
});
