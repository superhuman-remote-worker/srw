import {describe, expect, it, vi} from 'vitest';
import {Injector, runInInjectionContext, signal} from '@angular/core';
import {Router} from '@angular/router';
import {of, throwError} from 'rxjs';
import {TranslocoService} from '@jsverse/transloco';

import {NotificationActEvent, NotificationActionsComponent} from './notification-actions.component';
import {NotificationDetailComponent} from './notification-detail.component';
import {ActionCenterService} from '../../core/services/action-center.service';
import {NotificationService} from '../../core/services/notification.service';
import {SudoService} from '../../core/services/sudo.service';
import {NotificationAction} from '../../core/models/notification.model';

/**
 * A typed answer stays in its box until the server has taken it. No
 * TestBed.createComponent, as in inbox-page.component.spec.ts: the spec drives
 * the members the template binds.
 */

const REPLY: NotificationAction = {
  type: 'reply',
  label_key: 'notifications.actions.reply',
  style: 'primary',
  params: {},
  input: 'textarea',
  input_name: 'message',
} as NotificationAction;

function createActions() {
  const component = runInInjectionContext(
    Injector.create({providers: []}),
    () => new NotificationActionsComponent(),
  );
  const rowId = signal('row-a');
  Object.defineProperty(component, 'rowId', {value: rowId});
  const sent: NotificationActEvent[] = [];
  component.act.subscribe((event) => sent.push(event));
  return {component, rowId, sent};
}

describe('NotificationActionsComponent — a typed answer', () => {
  it('stays in the box until the server has taken it', () => {
    const {component, sent} = createActions();
    component.setValue(REPLY, ' Use a comma. ');
    component.run(REPLY);
    expect(sent).toHaveLength(1);
    expect(sent[0]).toMatchObject({type: 'reply', params: {message: 'Use a comma.'}});
    expect(component.valueFor(REPLY)).toBe(' Use a comma. ');
    sent[0].accepted();
    expect(component.valueFor(REPLY)).toBe('');
  });

  it('is not cleared when it was changed while the first one was on its way', () => {
    const {component, sent} = createActions();
    component.setValue(REPLY, 'Use a comma.');
    component.run(REPLY);
    component.setValue(REPLY, 'And no header.');
    sent[0].accepted();
    expect(component.valueFor(REPLY)).toBe('And no header.');
  });

  it('belongs to its row and never shows up under another question', () => {
    const {component, rowId, sent} = createActions();
    component.setValue(REPLY, 'Use a comma.');
    component.run(REPLY);
    rowId.set('row-b');
    expect(component.valueFor(REPLY)).toBe('');
    component.setValue(REPLY, 'Yes.');
    sent[0].accepted();
    expect(component.valueFor(REPLY)).toBe('Yes.');
    rowId.set('row-a');
    expect(component.valueFor(REPLY)).toBe('');
  });
});

describe('NotificationDetailComponent — the answer of the server', () => {
  function createDetail(act: ReturnType<typeof vi.fn>) {
    const injector = Injector.create({
      providers: [
        {provide: ActionCenterService, useValue: {act}},
        {provide: NotificationService, useValue: {getNotification: vi.fn(() => of(null))}},
        {provide: SudoService, useValue: {loadRules: vi.fn(), rules: signal([])}},
        {provide: Router, useValue: {navigateByUrl: vi.fn()}},
        {provide: TranslocoService, useValue: {translate: (key: string) => key}},
      ],
    });
    const component = Object.create(NotificationDetailComponent.prototype) as NotificationDetailComponent;
    Object.assign(component, {
      acting: signal(false),
      error: signal<string | null>(null),
      replyDelivery: signal(null),
      n: signal({id: 'row-a'}),
      messageThread: signal(null),
      actionCenter: injector.get(ActionCenterService),
      router: injector.get(Router),
      transloco: injector.get(TranslocoService),
    });
    return component;
  }

  it('confirms a taken answer', () => {
    const accepted = vi.fn();
    const detail = createDetail(vi.fn(() => of({status: 'ok', result: {}})));
    detail.onAct({type: 'reply', params: {message: 'Use a comma.'}, accepted});
    expect(accepted).toHaveBeenCalledOnce();
    expect(detail.acting()).toBe(false);
  });

  it('does not confirm a refused answer, and shows why', () => {
    const accepted = vi.fn();
    const detail = createDetail(
      vi.fn(() => throwError(() => ({error: {detail: 'Job changed'}}))),
    );
    detail.onAct({type: 'reply', params: {message: 'Use a comma.'}, accepted});
    expect(accepted).not.toHaveBeenCalled();
    expect(detail.error()).toBe('Job changed');
    expect(detail.acting()).toBe(false);
  });
});
