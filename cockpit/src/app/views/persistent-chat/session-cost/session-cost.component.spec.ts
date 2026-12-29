import {afterEach, beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import {signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {provideRouter} from '@angular/router';
import {TranslocoTestingModule} from '@jsverse/transloco';
import {type Observable, of} from 'rxjs';
import en from '../../../../assets/i18n/en.json';
import {AdminUsageService, type UsageReading} from '../../../core/services/admin-usage.service';
import {PersistentChatService} from '../../../core/services/persistent-chat.service';
import {SessionCostComponent, sessionCostText, sessionCostView} from './session-cost.component';

const row = (category: string, events: number, priced: number) =>
  ({category, unit: 'x', quantity: 1, cost_usd: 0, events, priced_events: priced});
const reading = (usd: number | null, ...rows: ReturnType<typeof row>[]): UsageReading => ({
  available: true, by_category: rows,
  cost: {usd, complete: rows.every((r) => r.events === r.priced_events), priced_events: 0, events: 0},
});

describe('sessionCostView', () => {
  it.each<[string, UsageReading | null, string]>([
    ['the read failed', null, 'chat.cost.failed'],
    ['metering is off', {available: false, by_category: []}, 'chat.cost.meteringOff'],
    ['an older server, whose 0 can mean "not priced"', {available: true, by_category: [row('llm', 3, 0)]}, 'chat.cost.failed'],
    ['no price for the model', reading(null, row('compute', 1, 0), row('llm', 3, 0)), 'chat.cost.noPrice'],
    ['no call recorded yet', reading(null, row('compute', 1, 0)), 'chat.cost.nothingYet'],
    ['nothing at all', reading(null), 'chat.cost.nothingYet'],
  ])('has no amount and a reason when %s', (_name, usage, reasonKey) => {
    expect(sessionCostView(usage)).toEqual({amount: null, isFloor: false, workspaceUnpriced: false, reasonKey});
  });

  it('keeps a price apart from a floor, and the workspace’s unpriced time apart from both', () => {
    expect(sessionCostView(reading(1.1, row('llm', 3, 3), row('compute', 2, 0))))
      .toEqual({amount: 1.1, isFloor: false, workspaceUnpriced: true, reasonKey: null});
    expect(sessionCostView(reading(1.1, row('llm', 3, 2))))
      .toEqual({amount: 1.1, isFloor: true, workspaceUnpriced: false, reasonKey: null});
    // A model priced at 0 really is free.
    expect(sessionCostView(reading(0, row('llm', 3, 3))).amount).toBe(0);
  });

  it('never rounds a cost to nothing', () => {
    expect([0, 0.00001, 0.0042, 0.05, 1.096].map(sessionCostText)).toEqual(['$0.00', '<$0.0001', '$0.0042', '$0.05', '$1.10']);
  });
});

describe('SessionCostComponent', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => {
    TestBed.resetTestingModule();
    vi.useRealTimers();
  });

  function setup(sessionUsage: (id: string) => Observable<UsageReading | null>, thread: string | null = 't-1') {
    const chat = {threadId: signal(thread), isDraftSession: signal(thread === null), isStreaming: signal(false)};
    const usage = {sessionUsage: vi.fn(sessionUsage)};
    TestBed.overrideComponent(SessionCostComponent, {set: {styleUrl: undefined, styleUrls: []}});
    TestBed.configureTestingModule({
      imports: [SessionCostComponent, TranslocoTestingModule.forRoot({
        langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true,
      })],
      providers: [
        provideRouter([]),
        {provide: PersistentChatService, useValue: chat},
        {provide: AdminUsageService, useValue: usage},
      ],
    });
    const fixture = TestBed.createComponent(SessionCostComponent);
    fixture.detectChanges();
    const el = fixture.nativeElement as HTMLElement;
    const chip = () => el.querySelector<HTMLButtonElement>('[data-testid="session-cost"]');
    return {fixture, chat, usage, el, chip, text: () => chip()?.textContent?.replace(/\s+/g, ' ').trim()};
  }

  it('shows the cost, and says what it covers with a way to the usage page', () => {
    const {fixture, el, chip, text} = setup(() => of(reading(1.1, row('llm', 3, 3), row('compute', 1, 0))));
    expect(text()).toBe('Cost$1.10');
    chip()!.click();
    fixture.detectChanges();
    const detail = el.querySelector('[role="status"]')!;
    expect(detail.textContent).toContain(en.chat.cost.covers);
    expect(detail.textContent).toContain(en.chat.cost.workspaceUnpriced);
    expect(detail.querySelector('a')!.getAttribute('href')).toBe('/settings/usage');
  });

  it('shows a dash and the reason when no price is known', () => {
    const {fixture, el, chip, text} = setup(() => of(reading(null, row('llm', 3, 0))));
    expect(text()).toBe('Cost–');
    chip()!.click();
    fixture.detectChanges();
    expect(el.querySelector('[role="status"]')!.textContent).toContain(en.chat.cost.noPrice);
  });

  it('reads again when a turn ends and once more when the ledger has it, and keeps the figure through a failed read', () => {
    const answers: (UsageReading | null)[] = [reading(1), reading(1), reading(1), null, reading(2)];
    const {fixture, chat, usage, text} = setup(() => of(answers.shift()!));
    expect(usage.sessionUsage).toHaveBeenCalledTimes(1);
    for (const streaming of [true, false, true]) {
      chat.isStreaming.set(streaming);
      fixture.detectChanges();
    }
    expect(usage.sessionUsage).toHaveBeenCalledTimes(4);
    expect(text()).toBe('Cost$1.00');
    vi.advanceTimersByTime(180_000);
    fixture.detectChanges();
    expect(usage.sessionUsage).toHaveBeenCalledTimes(5);
    expect(text()).toBe('Cost$2.00');
  });

  it('shows nothing on a new chat, and never another session’s figure', () => {
    expect(setup(() => of(reading(1)), null).chip()).toBeNull();
    TestBed.resetTestingModule();
    let first = true;
    const {fixture, chat, chip} = setup(() => {
      if (!first) return of();
      first = false;
      return of(reading(1));
    });
    expect(chip()).not.toBeNull();
    chat.threadId.set('t-2');
    fixture.detectChanges();
    expect(chip()).toBeNull();
  });
});
