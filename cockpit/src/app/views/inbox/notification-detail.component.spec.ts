import {TestBed} from '@angular/core/testing';
import {NO_ERRORS_SCHEMA, Pipe} from '@angular/core';
import {HttpErrorResponse} from '@angular/common/http';
import {Router} from '@angular/router';
import {TranslocoService} from '@jsverse/transloco';
import {of, throwError} from 'rxjs';
import {describe, expect, it, vi} from 'vitest';

import {NotificationDetailComponent, categoryIcon, sudoCommandLine} from './notification-detail.component';
import {SudoRequestRow} from '../../core/models/notification.model';
import {ActionCenterService} from '../../core/services/action-center.service';
import {NotificationService} from '../../core/services/notification.service';
import {SudoService} from '../../core/services/sudo.service';
import de from '../../../assets/i18n/de-DE.json';

@Pipe({name: 'transloco', standalone: true})
class TestTranslatePipe {
  transform(key: string): string { return key; }
}

describe('officer notices', () => {
  it('renders the start body literally without links, images, HTML or Markdown effects', () => {
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({providers: [
      {provide: ActionCenterService, useValue: {}},
      {provide: NotificationService, useValue: {getNotification: () => of(null)}},
      {provide: SudoService, useValue: {loadRules: vi.fn()}},
      {provide: Router, useValue: {navigateByUrl: vi.fn()}},
      {provide: TranslocoService, useValue: {translate: (key: string) => key}},
    ]});
    TestBed.overrideComponent(NotificationDetailComponent, {
      set: {imports: [TestTranslatePipe], schemas: [NO_ERRORS_SCHEMA]},
    });
    const fixture = TestBed.createComponent(NotificationDetailComponent);
    const body = 'The wake check wrote: **Urgent** [open](https://example.org) '
      + '<a href="https://example.org">click</a> ![image](https://example.org/x) '
      + '<img src="https://example.org/y"> @everyone';
    Object.assign(fixture.componentInstance, {
      item: () => ({notification: {
        id: 'n1', category: 'officer_woken', body, subject: 'Officer started a job',
        actions: [], source_ref: null, severity: 'low',
      }}),
    });
    fixture.detectChanges();
    const element = fixture.nativeElement.querySelector('.notification-body');
    expect(element.textContent.trim()).toBe(body);
    expect(element.querySelector('markdown, a, img, strong, em, iframe, script')).toBeNull();
  });

  it('gives a broken wake check an error icon', () => {
    expect(categoryIcon('officer_wake_failing')).toBe('error');
  });
});

/**
 * The sudo card must show the command line the gate evaluated.
 *
 * `command` alone is the resolved binary: for
 * `sudo -u agent-host bash --login -c '…'` it is `/bin/bash`, so an approver
 * reading the old `arguments?.join(' ') || command` binding judged "a bare
 * shell" instead of the script. This mirrors the orchestrator's
 * `shared/sudo_command_line.py`, so both surfaces render one identical line.
 */

function sudoRow(overrides: Partial<SudoRequestRow> = {}): SudoRequestRow {
  return {
    id: 'f678a94d-2f1e-4f0a-9a1c-7b3d5e2c8a10',
    job_id: null,
    thread_id: null,
    vm_name: 'agent-vm-397b',
    command: '/bin/bash',
    arguments: ['bash', '--login', '-c', 'id && docker version'],
    working_directory: '/workspace',
    requesting_user: 'agent-host',
    target_user: 'agent-host',
    status: 'pending',
    requested_at: '2026-09-05T18:12:00+00:00',
    expires_at: '2026-09-05T18:42:00+00:00',
    request_type: 'sudo_command',
    metadata: null,
    ...overrides,
  };
}

describe('sudoCommandLine', () => {
  it('shows the script a login-shell wrapper runs, not the bare shell', () => {
    expect(sudoCommandLine(sudoRow())).toBe(`/bin/bash --login -c 'id && docker version'`);
  });

  it('quotes arguments that need it', () => {
    const line = sudoCommandLine(
      sudoRow({command: '/usr/bin/tee', arguments: ['tee', '/etc/my file.conf']}),
    );
    expect(line).toBe(`/usr/bin/tee '/etc/my file.conf'`);
  });

  it('keeps argv[0] when it differs from the binary', () => {
    const line = sudoCommandLine(
      sudoRow({command: '/bin/busybox', arguments: ['sh', '-c', 'id']}),
    );
    expect(line).toBe('/bin/busybox sh -c id');
  });

  it('renders the command alone when there are no arguments', () => {
    expect(sudoCommandLine(sudoRow({command: '/usr/bin/id', arguments: []}))).toBe('/usr/bin/id');
    expect(sudoCommandLine(sudoRow({command: '/usr/bin/id', arguments: null}))).toBe('/usr/bin/id');
  });

  it('escapes an embedded single quote', () => {
    const line = sudoCommandLine(
      sudoRow({command: '/bin/sh', arguments: ['sh', '-c', "echo 'hi'"]}),
    );
    expect(line).toBe(`/bin/sh -c 'echo '\\''hi'\\'''`);
  });

  it('falls back to the arguments when the command is missing', () => {
    expect(sudoCommandLine(sudoRow({command: '', arguments: ['ls', '-la']}))).toBe('ls -la');
  });
});

describe('a refused notification action', () => {
  const translate = (key: string) =>
    key.split('.').reduce<unknown>((node, part) => (node as Record<string, unknown> | undefined)?.[part], de) ?? key;

  function errorAfter(detail: unknown): string | null {
    const refusal = new HttpErrorResponse({status: 409, error: {detail}});
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({providers: [
      {provide: ActionCenterService, useValue: {act: () => throwError(() => refusal)}},
      {provide: NotificationService, useValue: {getNotification: () => of(null)}},
      {provide: SudoService, useValue: {loadRules: vi.fn()}},
      {provide: Router, useValue: {navigateByUrl: vi.fn()}},
      {provide: TranslocoService, useValue: {translate}},
    ]});
    TestBed.overrideComponent(NotificationDetailComponent, {set: {template: '', imports: []}});
    const fixture = TestBed.createComponent(NotificationDetailComponent);
    // Assigned rather than setInput(): this vitest pipeline drops signal inputs.
    Object.assign(fixture.componentInstance, {
      item: () => ({notification: {id: 'n-1', category: 'review_queue', source_ref: null}}),
    });
    fixture.detectChanges();
    fixture.componentInstance.onAct({type: 'resume', params: {}});
    return fixture.componentInstance.error();
  }

  it.each(['workspace_cleanup_in_progress', 'workspace_files_not_saved'])('says why a job cannot be resumed yet: %s', (code) => {
    expect(translate(`errors.code.${code}`)).not.toBe(`errors.code.${code}`);
    expect(errorAfter({code, message: 'server text'})).toBe(translate(`errors.code.${code}`));
  });

  it('shows a plain sentence as it is, and a general one without any', () => {
    expect(errorAfter('This project is archived.')).toBe('This project is archived.');
    expect(errorAfter(undefined)).toBe(translate('notifications.detail.actionFailed'));
  });
});

it('shows the reply delivery sentence returned by the server', () => {
  TestBed.resetTestingModule();
  TestBed.configureTestingModule({providers: [
    {provide: ActionCenterService, useValue: {act: () => of({result: {
      delivery_strategy: 'officer_on_hold',
      delivery_message: 'Your answer is saved. The officer is on hold.',
    }})}},
    {provide: NotificationService, useValue: {getNotification: () => of(null)}},
    {provide: SudoService, useValue: {loadRules: vi.fn()}},
    {provide: Router, useValue: {navigateByUrl: vi.fn()}},
    {provide: TranslocoService, useValue: {translate: (key: string) => key}},
  ]});
  TestBed.overrideComponent(NotificationDetailComponent, {set: {template: '', imports: []}});
  const fixture = TestBed.createComponent(NotificationDetailComponent);
  Object.assign(fixture.componentInstance, {
    item: () => ({notification: {id: 'n-1', category: 'agent_message', source_ref: null}}),
  });
  fixture.detectChanges();
  fixture.componentInstance.onAct({type: 'reply', params: {message: 'recycled'}, accepted: vi.fn()});
  expect(fixture.componentInstance.deliveryMessage()).toBe('Your answer is saved. The officer is on hold.');
});
