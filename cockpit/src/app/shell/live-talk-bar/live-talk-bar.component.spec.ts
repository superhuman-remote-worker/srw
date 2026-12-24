import { CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources } from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { Router, RouterLink, provideRouter } from '@angular/router';
import { TranslocoPipe, TranslocoService, TranslocoTestingModule } from '@jsverse/transloco';
import { readFileSync } from 'node:fs';
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import de from '../../../assets/i18n/de-DE.json';
import en from '../../../assets/i18n/en.json';
import { LiveTalkLine, LiveTalkState } from '../../core/audio/live-talk-client';
import { LiveTalk, LiveTalkService } from '../../core/services/live-talk.service';
import { LiveTalkBarComponent } from './live-talk-bar.component';

const TEMPLATE = readFileSync('src/app/shell/live-talk-bar/live-talk-bar.component.html', 'utf8');

function talk(change: Partial<LiveTalk> = {}): LiveTalk {
  return {
    automationId: 'auto-1',
    name: 'Front desk',
    phase: 'talking',
    jobId: 'job-1',
    startedAt: Date.now(),
    endedAt: null,
    outcome: '',
    ...change,
  };
}

describe('LiveTalkBarComponent', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources((url) => Promise.resolve(url.endsWith('.html') ? TEMPLATE : ''));
  });
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date('2026-12-24T12:00:00Z'));
  });
  afterEach(() => {
    TestBed.resetTestingModule();
    vi.useRealTimers();
  });

  function mount(current: LiveTalk | null, locale = 'en') {
    const live = {
      talk: signal(current),
      active: () => ['connecting', 'talking'].includes(live.talk()?.phase ?? ''),
      state: signal<LiveTalkState>('listening'),
      muted: signal(false),
      lines: signal<LiveTalkLine[]>([]),
      level: signal({ input: 0, voice: 0 }),
      problem: signal(''),
      end: vi.fn(),
      interrupt: vi.fn(),
      toggleMute: vi.fn(),
      dismiss: vi.fn(),
      again: vi.fn(),
    };
    TestBed.configureTestingModule({
      imports: [
        LiveTalkBarComponent,
        TranslocoTestingModule.forRoot({
          langs: { en, 'de-DE': de },
          translocoConfig: { availableLangs: ['en', 'de-DE'], defaultLang: locale },
        }),
      ],
      providers: [provideRouter([]), { provide: LiveTalkService, useValue: live }],
    });
    // The design system's parts are shells here; the e2e lane renders them.
    TestBed.overrideComponent(LiveTalkBarComponent, {
      set: {
        template: TEMPLATE,
        templateUrl: undefined,
        styleUrl: undefined,
        styleUrls: [],
        styles: [],
        imports: [TranslocoPipe, RouterLink],
        schemas: [CUSTOM_ELEMENTS_SCHEMA],
      },
    });
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setTranslation(de, 'de-DE');
    transloco.setActiveLang(locale);
    const fixture = TestBed.createComponent(LiveTalkBarComponent);
    fixture.detectChanges();
    const root = fixture.nativeElement as HTMLElement;
    const part = (selector: string) => root.querySelector(selector) as (HTMLElement & Record<string, unknown>) | null;
    const tap = (selector: string) => {
      part(selector)!.dispatchEvent(new CustomEvent('clicked'));
      fixture.detectChanges();
    };
    const text = (selector: string) => part(selector)?.textContent?.replace(/\s+/g, ' ').trim();
    return { fixture, live, root, part, tap, text, component: fixture.componentInstance };
  }

  it('is not there without a talk', () => {
    expect(mount(null).root.querySelector('section')).toBeNull();
  });

  it('says before the talk that it is an AI and what is kept', () => {
    const { text, part, live, fixture, tap } = mount(talk({ phase: 'connecting', jobId: null, startedAt: null }));
    expect(text('.assistant')).toBe('AI assistant');
    expect(text('.note')).toBe(en.liveTalk.notice);
    expect(text('.state')).toBe('Connecting…');
    expect(part('.mute')).toBeNull();
    expect(text('.end')).toContain('Cancel');
    tap('.end');
    expect(live.end).toHaveBeenCalledOnce();

    // It stays until there is something to read, then stands with the transcript.
    live.talk.set(talk());
    fixture.detectChanges();
    expect(text('.note')).toBe(en.liveTalk.notice);
    live.lines.set([{ id: '1', speaker: 'assistant', text: 'Hello.', final: true }]);
    fixture.detectChanges();
    expect(part('.note')).toBeNull();
    tap('.transcript-toggle');
    expect(text('.panel .note')).toBe(en.liveTalk.notice);
  });

  it.each([
    ['listening', false, 'Listening', 'hearing'],
    ['thinking', false, 'Thinking', 'more_horiz'],
    ['speaking', false, 'Speaking', 'graphic_eq'],
    ['listening', true, 'Your microphone is off', 'mic_off'],
    ['speaking', true, 'Speaking', 'graphic_eq'],
  ] as const)('shows %s (muted: %s) as "%s"', (state, muted, words, icon) => {
    const { live, fixture, text } = mount(talk());
    live.state.set(state);
    live.muted.set(muted);
    fixture.detectChanges();
    expect(text('.state')).toBe(words);
    expect(text('.level')).toBe(icon);
  });

  it('says it before the next talk too, when the transcript of the last one was left open', () => {
    const { text, part, live, fixture, tap } = mount(talk());
    tap('.transcript-toggle');
    live.talk.set(talk({ phase: 'connecting', jobId: null, startedAt: null }));
    fixture.detectChanges();
    expect(part('.panel')).toBeNull();
    expect(text('.note')).toBe(en.liveTalk.notice);
  });

  it('says it only while one talks', () => {
    const { part, live, fixture, tap } = mount(talk());
    live.lines.set([{ id: '1', speaker: 'assistant', text: 'Hello.', final: true }]);
    tap('.transcript-toggle');
    live.talk.set(talk({ phase: 'ended', endedAt: Date.now(), outcome: 'The talk is over.' }));
    fixture.detectChanges();
    expect(part('app-live-transcript')).not.toBeNull();
    expect(part('.note')).toBeNull();
  });

  it('gets out of the way of the job it opens', () => {
    const { part, tap, fixture } = mount(talk());
    tap('.transcript-toggle');
    const go = vi.spyOn(TestBed.inject(Router), 'navigateByUrl').mockResolvedValue(true);
    part('.panel .job-link')!.click();
    fixture.detectChanges();
    expect(String(go.mock.calls[0][0])).toBe('/jobs/job-1');
    expect(part('.panel')).toBeNull();
  });

  it('mutes, interrupts only while the voice speaks, and ends', () => {
    const { live, fixture, part, tap, text } = mount(talk(), 'de-DE');
    expect(part('.interrupt')!['disabled']).toBe(true);
    live.state.set('speaking');
    fixture.detectChanges();
    expect(part('.interrupt')!['disabled']).toBe(false);
    tap('.interrupt');
    expect(live.interrupt).toHaveBeenCalledOnce();

    expect(text('.mute .label')).toBe('Stummschalten');
    tap('.mute');
    expect(live.toggleMute).toHaveBeenCalledOnce();
    live.muted.set(true);
    fixture.detectChanges();
    expect(text('.mute .label')).toBe('Mikrofon einschalten');
    // A phone shows no label, so the name is on the button itself.
    expect(part('.mute')!['ariaLabel']).toBe('Mikrofon einschalten');

    tap('.end');
    expect(live.end).toHaveBeenCalledOnce();
  });

  it('counts the time, and stops with the talk', async () => {
    const { live, fixture, text } = mount(talk());
    expect(text('.time')).toBe('0:00');
    await vi.advanceTimersByTimeAsync(65_000);
    fixture.detectChanges();
    expect(text('.time')).toBe('1:05');
    live.talk.set(talk({ startedAt: Date.now() - 65_000, endedAt: Date.now(), phase: 'ended', outcome: 'x' }));
    fixture.detectChanges();
    await vi.advanceTimersByTimeAsync(5_000);
    fixture.detectChanges();
    expect(text('.time')).toBe('1:05');
    expect(vi.getTimerCount()).toBe(0);
  });

  it("joins sentences that go on, and starts a bubble where the speaker or the thought changes", () => {
    const { live, fixture, tap, part } = mount(talk());
    live.lines.set([
      { id: '1', speaker: 'user', text: 'Is the pool open?', final: true },
      { id: '2', speaker: 'assistant', text: 'Yes.', final: true },
      { id: '3', speaker: 'assistant', text: ' Until ten.', final: true },
      { id: '4', speaker: 'assistant', text: 'Anything else?', final: true },
    ]);
    fixture.detectChanges();
    expect(part('app-live-transcript')).toBeNull();
    tap('.transcript-toggle');
    const transcript = part('app-live-transcript')!;
    expect(transcript['ownTalk']).toBe(true);
    expect(transcript['timeline']).toEqual([
      { type: 'transcript', id: 0, speaker: 'caller', text: 'Is the pool open?' },
      { type: 'transcript', id: 1, speaker: 'assistant', text: 'Yes. Until ten.' },
      { type: 'transcript', id: 3, speaker: 'assistant', text: 'Anything else?' },
    ]);
    tap('.transcript-toggle');
    expect(part('app-live-transcript')).toBeNull();
  });

  it('says what failed while the talk goes on', () => {
    const { live, fixture, part, text } = mount(talk());
    expect(part('.problem')).toBeNull();
    live.problem.set('Your microphone is gone.');
    fixture.detectChanges();
    expect(part('.problem')!.getAttribute('role')).toBe('alert');
    expect(text('.problem')).toContain('Your microphone is gone.');
  });

  it('ends with the reason, a way to the job and a way to put it away', () => {
    const { live, part, text, tap } = mount(talk({ phase: 'ended', endedAt: Date.now(), outcome: 'The connection was lost.' }));
    expect(text('.outcome')).toContain('The connection was lost.');
    expect(text('[role="status"]')).toBe('The connection was lost.');
    expect(part('.job-link')!.getAttribute('href')).toBe('/jobs/job-1');
    expect(part('.end')).toBeNull();
    expect(part('.mute')).toBeNull();
    tap('.close');
    expect(live.dismiss).toHaveBeenCalledOnce();
  });

  it('a start that failed names no job when there is none', () => {
    const { part, text } = mount(talk({ phase: 'failed', jobId: null, startedAt: null, outcome: 'No microphone was found.' }));
    expect(text('.outcome')).toBe('No microphone was found.');
    expect(part('.job-link')).toBeNull();
    expect(part('.transcript-toggle')).toBeNull();
    expect(part('section')!.dataset['phase']).toBe('failed');
  });

  it('offers to try again when a call did not come about', () => {
    const { live, part, tap, fixture } = mount(talk({ phase: 'failed', jobId: null, startedAt: null, outcome: 'x' }));
    tap('.again');
    expect(live.again).toHaveBeenCalledOnce();
    for (const other of [talk({ phase: 'ended', outcome: 'x' }), talk({ phase: 'failed', automationId: null, jobId: null })]) {
      live.talk.set(other);
      fixture.detectChanges();
      expect(part('.again')).toBeNull();
    }
  });

  it("a voice's test: it says that nothing is kept, and leaves the words to the form", () => {
    const { live, fixture, part, text } = mount(talk({ automationId: null, jobId: null, name: 'Test of this voice' }));
    expect(text('.note')).toBe(en.voicePipelines.talk.notice);
    expect(text('.name')).toBe('Test of this voice');
    expect(part('.mute')).not.toBeNull();
    live.lines.set([{ id: '1', speaker: 'assistant', text: 'Hello.', final: true }]);
    fixture.detectChanges();
    expect(part('.note')).toBeNull();
    expect(part('.transcript-toggle')).toBeNull();
  });

  it('the ring follows the one whose turn it is', () => {
    const { live, component } = mount(talk());
    live.level.set({ input: 0.1, voice: 0 });
    expect(component.loudness()).toBeCloseTo(0.506, 2);
    live.state.set('speaking');
    expect(component.loudness()).toBe(0);
    live.level.set({ input: 0, voice: 0.9 });
    expect(component.loudness()).toBe(1);
  });
});
