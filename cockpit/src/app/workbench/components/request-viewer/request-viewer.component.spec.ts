import {beforeEach, describe, expect, it, vi} from 'vitest';
import {signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {RequestViewerComponent} from './request-viewer.component';
import {RequestService} from '../../services/request.service';
import {LiveTailService} from '../../../core/services/live-tail.service';
import {TraceViewService} from '../../../core/services/trace-view.service';
import {LLMMessage, LLMRequest} from '../../request.model';
import type {TraceOrder} from '../../../core/services/keyset-trace';

function message(role: string, content: string): LLMMessage {
  return {type: role, role, content};
}

describe('RequestViewerComponent', () => {
  const order = signal<TraceOrder>('asc');
  const request = signal<LLMRequest | null>(null);
  const detach = vi.fn();
  const liveTail = {attach: vi.fn(() => detach)};
  let viewer: RequestViewerComponent;

  beforeEach(() => {
    order.set('asc');
    request.set({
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
    });
    TestBed.configureTestingModule({
      providers: [
        {provide: RequestService, useValue: {request}},
        {provide: TraceViewService, useValue: {order, toggleOrder: vi.fn()}},
        {provide: LiveTailService, useValue: liveTail},
      ],
    });
    // The class, not its template: the order of the messages is what is tested.
    viewer = TestBed.runInInjectionContext(() => new RequestViewerComponent());
  });

  it('lists the messages as the model was sent them, oldest first', () => {
    expect(viewer.messages().map((m) => m.message.content)).toEqual(['rules', 'task', 'result']);
  });

  it('newest first starts with the last message, the one that led to the response', () => {
    order.set('desc');
    expect(viewer.messages().map((m) => m.message.content)).toEqual(['result', 'task', 'rules']);
    // Each message keeps its place in the request as its identity.
    expect(viewer.messages().map((m) => m.index)).toEqual([2, 1, 0]);
  });

  it('follows the order the other panels set: there is one for the workbench', () => {
    expect(viewer.view.order).toBe(order);
  });

  it('has no messages without a request', () => {
    request.set(null);
    expect(viewer.messages()).toEqual([]);
  });

  it('answers the picker\'s refresh while it is on screen', () => {
    expect(liveTail.attach).toHaveBeenCalledWith(TestBed.inject(RequestService));
  });
});
