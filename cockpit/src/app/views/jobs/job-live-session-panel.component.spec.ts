import { readFileSync } from 'node:fs';
import { CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources } from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { TranslocoModule, TranslocoService, TranslocoTestingModule } from '@jsverse/transloco';
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { LiveSession, LiveSessionEvent } from '../../core/models/live-session.model';
import {
  liveSessionEventFixture as event,
  liveSessionFixture as session,
} from '../../core/models/fixtures/live-session.fixture';
import { of } from 'rxjs';
import { ApiService } from '../../core/services/api.service';
import { LiveSessionService } from '../../core/services/live-session.service';
import { ViewportService } from '../../core/services/viewport.service';
import { JobLiveSessionCardComponent, JobLiveSessionPanelComponent } from './job-live-session-panel.component';
import { CallTimelineEntry, sessionDuration, projectCallTimeline } from './live-session-timeline';
import en from '../../../assets/i18n/en.json';
import de from '../../../assets/i18n/de-DE.json';

describe('session timeline projection', () => {
  it('orders/deduplicates deltas, merges partial words and separates speakers', () => {
    const rows = [
      event(3, { speaker: 'assistant', text: 'Ja.' }),
      event(2, { text: 'bad?' }),
      event(1, { text: 'Haben Sie ein Schwimm' }),
      event(2, { text: 'bad?' }),
    ];
    expect(projectCallTimeline(rows).timeline).toEqual([
      { type: 'transcript', id: 1, speaker: 'caller', text: 'Haben Sie ein Schwimmbad?' },
      { type: 'transcript', id: 3, speaker: 'assistant', text: 'Ja.' },
    ]);
  });

  it('puts the late end of a sentence to its sentence, also behind the question it became', () => {
    const at = (start_ms: number) => ({ start_ms, end_ms: start_ms + 200 });
    const rows = [
      event(1, { text: 'Was steht heute noch', ...at(8200) }),
      event(2, { kind: 'delegation', delegation_id: 'd-1', text: 'Was steht heute noch' }),
      event(3, { speaker: 'assistant', text: 'Die Müll', ...at(8400) }),
      event(4, { text: ' an?', ...at(8400) }),
      event(5, { speaker: 'assistant', text: 'tonne.', ...at(8600) }),
      event(6, { text: 'Danke.', ...at(12000) }),
    ];
    expect(projectCallTimeline(rows).timeline.map((item) => ('text' in item ? item.text : item.type))).toEqual([
      'Was steht heute noch an?', 'backoffice', 'Die Mülltonne.', 'Danke.',
    ]);
  });

  it('links a question and answer to the delegation in its original transcript position', () => {
    const rows = [
      event(1, { text: 'Schwimmbad?' }),
      event(2, { kind: 'delegation', delegation_id: 'd-1', text: 'Frage prüfen' }),
      event(3, {
        kind: 'question',
        delegation_id: 'd-1',
        text: 'Envelope',
        payload: { request: 'Haben Sie ein Schwimmbad?' },
      }),
      event(4, { speaker: 'assistant', text: 'Ich frage nach.' }),
      event(5, { kind: 'answer', delegation_id: 'd-1', text: 'Ja, ein Therapiebecken.' }),
    ];
    const result = projectCallTimeline(rows);
    expect(result.timeline.map((item) => item.id)).toEqual([1, 2, 4]);
    expect(result.timeline[1]).toMatchObject({
      type: 'backoffice',
      state: 'answered',
      request: 'Haben Sie ein Schwimmbad?',
      response: 'Ja, ein Therapiebecken.',
    });
    expect(result.followUps).toEqual([]);
  });

  it('keeps independent delegations separate even when answers arrive in reverse order', () => {
    const result = projectCallTimeline([
      event(1, { kind: 'question', delegation_id: 'a', text: 'Becken?' }),
      event(2, { kind: 'question', delegation_id: 'b', text: 'Termin?' }),
      event(3, { kind: 'answer', delegation_id: 'b', text: 'Dienstag.' }),
      event(4, { kind: 'answer', delegation_id: 'a', text: 'Ja.' }),
    ]);
    expect(result.timeline[0]).toMatchObject({ request: 'Becken?', response: 'Ja.' });
    expect(result.timeline[1]).toMatchObject({ request: 'Termin?', response: 'Dienstag.' });
  });

  it('includes every explicit follow-up and unanswered requests without duplicating linked questions', () => {
    const result = projectCallTimeline([
      event(1, { kind: 'question', delegation_id: 'a', text: 'Termin?' }),
      event(2, { kind: 'fallback', delegation_id: 'a', text: 'Wir rufen zurück.' }),
      event(3, {
        kind: 'follow_up',
        delegation_id: 'a',
        text: '',
        payload: { request: 'Termin vereinbaren' },
      }),
      event(4, { kind: 'follow_up', delegation_id: 'a', text: 'Unterlagen zusenden' }),
      event(5, { kind: 'question', delegation_id: 'b', text: 'Kosten?' }),
      event(6, { kind: 'question', delegation_id: null, text: 'Anreise?' }),
    ]);
    expect(result.followUps).toEqual([
      { id: 3, text: 'Termin vereinbaren' },
      { id: 4, text: 'Unterlagen zusenden' },
      { id: 5, text: 'Kosten?' },
      { id: 6, text: 'Anreise?' },
    ]);
    expect(result.timeline[0]).toMatchObject({ state: 'followUp' });
  });

  it('shows unanswered fallback requests in the post-session summary', () => {
    const result = projectCallTimeline([
      event(1, { kind: 'question', delegation_id: 'a', text: 'Termin?' }),
      event(2, { kind: 'fallback', delegation_id: 'a', text: 'Wir rufen zurück.' }),
    ]);
    expect(result.timeline[0]).toMatchObject({ state: 'noted', response: 'Wir rufen zurück.' });
    expect(result.followUps).toEqual([{ id: 1, text: 'Termin?' }]);
  });

  it('does not merge caller bubbles across steering or hidden thinking rows', () => {
    const result = projectCallTimeline([
      event(1),
      event(2, { kind: 'instruction', speaker: 'job', text: 'Kurz antworten.' }),
      event(3),
      event(4, { kind: 'thinking', text: '' }),
      event(5),
    ]);
    expect(result.timeline.filter((item) => item.type === 'transcript')).toHaveLength(3);
    expect(result.timeline[1]).toMatchObject({ type: 'system', kind: 'instruction' });
  });

  it('formats live, final, long and missing durations', () => {
    expect(sessionDuration(session(), Date.parse('2026-10-12T08:01:07Z'))).toBe('1:02');
    expect(sessionDuration(session({ status: 'ended', ended_at: '2026-10-12T08:00:47Z' }), 0)).toBe(
      '0:42',
    );
    expect(sessionDuration(session({ status: 'ended', accepted_at: null }), 0)).toBe('0:42');
    expect(sessionDuration(session({ status: 'ended', accepted_at: null, usage_seconds: 3661 }), 0)).toBe(
      '1:01:01',
    );
    expect(sessionDuration(session({ status: 'ringing' }), 0)).toBeNull();
    expect(sessionDuration(session({ accepted_at: null }), 0)).toBeNull();
    expect(sessionDuration(session({ accepted_at: 'invalid' }), 0)).toBeNull();
    expect(sessionDuration(session(), 0)).toBe('0:00');
  });
});

describe('JobLiveSessionPanelComponent / JobLiveSessionCardComponent', () => {
  beforeAll(async () => {
    const template = readFileSync('src/app/views/jobs/job-live-session-card.component.html', 'utf8');
    await ɵresolveComponentResources((url) =>
      Promise.resolve(url.endsWith('.html') ? template : ''),
    );
  });
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date('2026-10-12T08:00:47Z'));
    TestBed.overrideComponent(JobLiveSessionCardComponent, {
      set: {
        template: readFileSync('src/app/views/jobs/job-live-session-card.component.html', 'utf8'),
        templateUrl: undefined,
        styleUrl: undefined,
        styleUrls: [],
        styles: [],
        imports: [TranslocoModule],
        schemas: [CUSTOM_ELEMENTS_SCHEMA],
      },
    });
  });
  afterEach(() => {
    TestBed.resetTestingModule();
    vi.useRealTimers();
  });

  function mount(rows: LiveSessionEvent[] = [], initial: LiveSession = session(), locale = 'en') {
    const watch = {
      session: signal(initial),
      events: signal(rows),
      connected: signal(true),
      loading: signal(false),
      error: signal(false),
      updateSession: vi.fn(),
      refresh: vi.fn().mockResolvedValue(true),
      destroy: vi.fn(),
    };
    const watchSession = vi.fn().mockReturnValue(watch);
    const mobile = signal(false);
    TestBed.configureTestingModule({
      imports: [
        JobLiveSessionCardComponent,
        TranslocoTestingModule.forRoot({
          langs: { en, 'de-DE': de },
          translocoConfig: { availableLangs: ['en', 'de-DE'], defaultLang: locale },
        }),
      ],
      providers: [
        { provide: ApiService, useValue: {getDatasource: vi.fn().mockReturnValue(of({name: 'Empfang'}))} },
        { provide: LiveSessionService, useValue: { watchSession } },
        { provide: ViewportService, useValue: { isMobile: mobile } },
      ],
    });
    // Vitest JIT cannot bind initializer-based inputs of design-system
    // children. Render the real feature template with custom element shells;
    // the production AOT build validates the primitive bindings.
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setTranslation(de, 'de-DE');
    transloco.setActiveLang(locale);
    const fixture = TestBed.createComponent(JobLiveSessionCardComponent);
    const initialInput = signal(initial);
    Object.defineProperty(fixture.componentInstance, 'initialSession', { value: initialInput });
    Object.defineProperty(fixture.componentInstance, 'jobId', { value: signal('job-1') });
    fixture.detectChanges();
    return {
      fixture,
      component: fixture.componentInstance,
      root: fixture.nativeElement as HTMLElement,
      /** What the card gives to the shared transcript, rendered by its own spec. */
      transcript: () =>
        (fixture.nativeElement as HTMLElement).querySelector('app-live-transcript') as unknown as {
          timeline: readonly CallTimelineEntry[];
          emptyText: string;
        },
      watch,
      watchSession,
      mobile,
      initialInput,
    };
  }

  it('shows the number, the line and the usage, and hands its transcript on', () => {
    const { root, transcript } = mount([
      event(1, { text: 'Haben Sie ein Schwimm' }),
      event(2, { text: 'bad?' }),
    ]);
    expect(root.querySelector('h3')?.textContent).toBe('+4917600000000');
    expect(root.textContent).toContain('Empfang');
    expect(root.textContent).toContain('Usage: 42 s');
    expect(transcript().timeline).toMatchObject([
      { type: 'transcript', speaker: 'caller', text: 'Haben Sie ein Schwimmbad?' },
    ]);
  });

  it.each([
    ['while it is read', session(), true, 'Loading transcript…'],
    ['while nobody spoke', session(), false, 'Waiting for the conversation…'],
    ['after an end without words', session({ status: 'ended' }), false, 'No transcript recorded.'],
  ])('says what an empty transcript means %s', (_, initial, loading, words) => {
    const { fixture, transcript, watch } = mount([], initial);
    watch.loading.set(loading);
    fixture.detectChanges();
    expect(transcript().emptyText).toBe(words);
  });

  it('names the place of a talk from a page, which has no numbers', () => {
    const talk = session({ from_number: null, to_number: null, place: 'Lobby display' });
    const { root } = mount([], talk);
    expect(root.querySelector('h3')?.textContent).toBe('Lobby display');
    expect(root.querySelector('.session-route')?.textContent?.trim()).toBe('Started from a page');
    expect(root.querySelector('.direction-icon')?.textContent?.trim()).toBe('web');
  });

  it.each([
    [undefined, session()],
    ['Voice: Evening voice', session({ voice: { name: 'Evening voice' } })],
  ])('names the voice only when the server says it: %s', (words, initial) => {
    const { root } = mount([], initial);
    expect(root.querySelector('.session-voice')?.textContent?.replace(/\s+/g, ' ').trim()).toBe(words);
  });

  it.each([
    [undefined, null],
    [
      'The backup voice Spare desk spoke from the start, because the first one failed: its model is switched off',
      { since: null, stage: null, reason: 'its model is switched off', voice: { id: null, name: 'Spare desk' } },
    ],
    [
      'The backup voice Spare desk spoke from 14:03, because the first one failed: talking model: 401',
      {
        since: new Date(2026, 11, 24, 14, 3, 20).toISOString(),
        stage: 'llm',
        reason: 'talking model: 401',
        voice: { id: 'v2', name: 'Spare desk' },
      },
    ],
  ])('says that the backup voice had to speak, since when and why: %s', (words, backup) => {
    const { root } = mount([], session({ voice: { id: 'v1', name: 'Night desk' }, backup }));
    expect(root.querySelector('.session-backup')?.textContent?.replace(/\s+/g, ' ').trim()).toBe(words);
  });

  it('has a heading without a number and without a place', () => {
    const { root } = mount([], session({ from_number: null, to_number: null }));
    expect(root.querySelector('h3')?.textContent).toBe(en.jobs.liveSessions.title);
  });

  it('lists the follow-ups after the talk in German', () => {
    const { root } = mount(
      [
        event(1, { kind: 'question', delegation_id: 'a', text: 'Termin?' }),
        event(2, { kind: 'fallback', delegation_id: 'a', text: 'Wir rufen zurück.' }),
        event(3, { kind: 'question', delegation_id: 'b', payload: { request: 'Kosten?' } }),
        event(4, { kind: 'follow_up', delegation_id: 'b', text: 'Kosten ermitteln' }),
        event(5, { kind: 'instruction', speaker: 'job', text: 'Höflich bleiben.' }),
      ],
      session({ status: 'ended', ended_at: '2026-10-12T08:00:47Z' }),
      'de-DE',
    );
    expect(root.querySelector('.session-follow-ups')?.textContent).toContain('Termin?');
    expect(root.querySelectorAll('.session-follow-ups li')).toHaveLength(2);
  });

  it('keeps post-session follow-ups out of the active-session footer', () => {
    const { root, transcript } = mount([event(1, { kind: 'follow_up', text: 'Termin vereinbaren' })]);
    expect(transcript().timeline).toMatchObject([{ type: 'backoffice', state: 'followUp' }]);
    expect(root.querySelector('.session-follow-ups')).toBeNull();
  });

  it('renders a live status, direction and advancing duration, then freezes after hang-up', async () => {
    const { fixture, component, root, watch } = mount();
    expect(root.querySelector('.session-state')?.textContent).toContain('Live');
    expect(root.querySelector('.live-dot')).not.toBeNull();
    expect(root.querySelector('.direction-icon')?.textContent).toContain('call_received');
    expect(root.querySelector('.session-duration')?.textContent).toBe('0:42');
    expect(component.tone()).toBe('success');
    await vi.advanceTimersByTimeAsync(1000);
    fixture.detectChanges();
    expect(root.querySelector('.session-duration')?.textContent).toBe('0:43');
    watch.session.set(
      session({ status: 'ended', ended_at: '2026-10-12T08:00:48Z', close_reason: 'remote_hangup' }),
    );
    fixture.detectChanges();
    await vi.advanceTimersByTimeAsync(5000);
    fixture.detectChanges();
    expect(root.querySelector('.live-dot')).toBeNull();
    expect(root.querySelector('.session-state')?.textContent).toContain('Ended');
    expect(root.querySelector('.close-reason')?.textContent).toContain('Caller hung up');
    expect(root.querySelector('.session-duration')?.textContent).toBe('0:43');
  });

  it.each([
    ['en', 'Ended because nobody spoke any more'],
    ['de-DE', 'Beendet, weil niemand mehr sprach'],
  ])('says in %s that a line ended after silence', (locale, text) => {
    const ended = session({ status: 'ended', ended_at: '2026-10-12T08:00:47Z', close_reason: 'idle' });
    const { root } = mount([], ended, locale);
    expect(root.querySelector('.close-reason')?.textContent).toContain(text);
  });

  it.each(['ringing', 'failed', 'rejected'] as const)(
    'renders the %s pill without the live pulse',
    (status) => {
      const { root } = mount([], session({ status, direction: 'outbound' }));
      expect(root.querySelector('.session-state')?.textContent).toContain(
        en.jobs.liveSessions.status[status],
      );
      expect(root.querySelector('.live-dot')).toBeNull();
      expect(root.querySelector('.direction-icon')?.textContent).toContain('call_made');
      if (status === 'ringing') expect(root.querySelector('.session-duration')).toBeNull();
    },
  );

  it('keeps the same stream owner on a job-detail refresh and disposes it on close', () => {
    const { fixture, watchSession, initialInput, watch } = mount();
    initialInput.set(session({ usage_seconds: 45 }));
    fixture.detectChanges();
    expect(watchSession).toHaveBeenCalledOnce();
    expect(watch.updateSession).toHaveBeenLastCalledWith(session({ usage_seconds: 45 }));
    fixture.destroy();
    expect(watch.destroy).toHaveBeenCalledOnce();
    expect(vi.getTimerCount()).toBe(0);
  });

  it('uses ViewportService for the same responsive card', () => {
    const { fixture, root, mobile } = mount();
    mobile.set(true);
    fixture.detectChanges();
    expect(root.querySelector('.session-card--mobile')).not.toBeNull();
    expect(root.querySelectorAll('app-live-transcript')).toHaveLength(1);
  });

  it('hides the panel when the job has no sessions', () => {
    TestBed.configureTestingModule({ imports: [JobLiveSessionPanelComponent] });
    const fixture = TestBed.createComponent(JobLiveSessionPanelComponent);
    Object.defineProperty(fixture.componentInstance, 'sessions', { value: signal([]) });
    fixture.detectChanges();
    expect((fixture.nativeElement as HTMLElement).querySelector('.job-live-session-panel')).toBeNull();
    expect((fixture.nativeElement as HTMLElement).querySelector('app-job-live-session-card')).toBeNull();
  });
});
