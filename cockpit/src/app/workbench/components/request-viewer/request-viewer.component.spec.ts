import {afterEach, beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import {ElementRef, signal, ɵresolveComponentResources} from '@angular/core';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import {RequestViewerComponent} from './request-viewer.component';
import {RequestService} from '../../services/request.service';
import {ApiService} from '../../../core/services/api.service';
import {LiveTailService} from '../../../core/services/live-tail.service';
import {TraceViewService} from '../../../core/services/trace-view.service';
import {LLMMessage, LLMRequest} from '../../request.model';
import type {TraceOrder} from '../../../core/services/keyset-trace';

// `<app-id>` has a required signal input, which this vitest pipeline cannot
// bind (see id.stub.ts). Nothing here asserts on the id's own markup.
vi.mock('../../../ui/id', () => import('../../../ui/id/id.stub'));

function message(role: string, content: string): LLMMessage {
  return {type: role, role, content};
}

const REQUEST: LLMRequest = {
  _id: '141',
  job_id: 'job-1',
  agent_type: 'universal',
  timestamp: '2026-11-27T10:00:00Z',
  model: 'm',
  request: {
    messages: [message('system', 'rules'), message('human', 'task'), message('tool', 'result')],
    message_count: 3,
  },
  response: message('assistant', 'answer'),
};

describe('RequestViewerComponent', () => {
  // The order Agent Activity and Chat History share, set to newest first: the
  // Request Viewer must not follow it.
  const listOrder = signal<TraceOrder>('desc');
  const detach = vi.fn();
  const liveTail = {attach: vi.fn(() => detach)};
  let fixture: ComponentFixture<RequestViewerComponent>;
  let requests: RequestService;

  beforeAll(async () => {
    // The spinner and button declare `styleUrl`, which jsdom cannot fetch.
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(() => {
    TestBed.configureTestingModule({
      imports: [RequestViewerComponent],
      providers: [
        {provide: ApiService, useValue: {}},
        {provide: TraceViewService, useValue: {order: listOrder, toggleOrder: vi.fn()}},
        {provide: LiveTailService, useValue: liveTail},
      ],
    });
    requests = TestBed.inject(RequestService);
    requests.request.set(REQUEST);
    fixture = TestBed.createComponent(RequestViewerComponent);
    fixture.detectChanges();
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    TestBed.resetTestingModule();
  });

  const el = (): HTMLElement => fixture.nativeElement as HTMLElement;
  const buttons = (): HTMLButtonElement[] => Array.from(el().querySelectorAll('button'));
  const responseButton = (): HTMLButtonElement | undefined =>
    buttons().find((b) => b.textContent?.includes('Response'));
  const responseHeader = (): HTMLElement =>
    Array.from(el().querySelectorAll<HTMLElement>('.section-header')).find(
      (h) => h.textContent?.trim() === 'Response',
    )!;
  const panel = (): HTMLElement => el().querySelector<HTMLElement>('.content-area')!;

  /**
   * This vitest pipeline does not compile `viewChild()` (see
   * select.component.spec.ts), so the component's two refs are pointed at the
   * rendered elements here. The k3d browser check covers the template refs.
   */
  function pointRefsAtTheRenderedPanel(): void {
    Object.assign(fixture.componentInstance, {
      contentArea: () => new ElementRef(panel()),
      responseSection: () => new ElementRef(responseHeader()),
    });
  }

  it('shows the request as the model was sent it, then the response, while the lists are newest first', () => {
    const shown = Array.from(el().querySelectorAll('.message-content')).map((c) => c.textContent?.trim());
    expect(shown).toEqual(['rules', 'task', 'result', 'answer']);
  });

  it('numbers the messages of the request from 1', () => {
    const roles = Array.from(el().querySelectorAll('.message-role')).map((r) => r.textContent?.trim());
    expect(roles.slice(0, 3).map((role) => role?.split(' · ')[0])).toEqual(['1', '2', '3']);
    // The response is not one of them.
    expect(roles[3]).not.toContain('·');
  });

  it('has no Oldest/Newest button: a stored request does not grow', () => {
    expect(buttons().some((b) => /Oldest|Newest/.test(b.textContent ?? ''))).toBe(false);
  });

  it('offers the Response button only once a request is shown', () => {
    expect(responseButton()).toBeDefined();
    requests.request.set(null);
    fixture.detectChanges();
    expect(responseButton()).toBeUndefined();
  });

  it('the Response button scrolls the panel, and only the panel, to where the Response section starts', () => {
    pointRefsAtTheRenderedPanel();
    const area = panel();
    // The section is 800 px below the panel's top edge, the panel is scrolled
    // 50 px down already, and keeps its 12 px padding above the section.
    area.getBoundingClientRect = () => ({top: 100}) as DOMRect;
    responseHeader().getBoundingClientRect = () => ({top: 900}) as DOMRect;
    Object.defineProperty(area, 'scrollTop', {value: 50, configurable: true});
    area.style.paddingTop = '12px';
    area.scrollTo = vi.fn() as typeof area.scrollTo;

    responseButton()!.click();

    expect(area.scrollTo).toHaveBeenCalledWith({top: 838, behavior: 'smooth'});
  });

  it('jumps without the smooth scroll when the reader asks for reduced motion', () => {
    vi.stubGlobal('matchMedia', (query: string) => ({matches: query.includes('prefers-reduced-motion: reduce')}));
    pointRefsAtTheRenderedPanel();
    const area = panel();
    area.scrollTo = vi.fn() as typeof area.scrollTo;

    responseButton()!.click();

    expect(area.scrollTo).toHaveBeenCalledWith(expect.objectContaining({behavior: 'auto'}));
  });

  it('answers the picker\'s refresh while it is on screen', () => {
    expect(liveTail.attach).toHaveBeenCalledWith(requests);
  });
});
