import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {Subject, of} from 'rxjs';

import {VM_IDE_WAIT_MS, VmIdeTab, reserveVmIdeTab} from './vm-ide-tab';

const lease = 'lease-1';
const url = 'https://example.test/ide';
const waking: any = {status: 'restoring', access_lease_id: lease};
const stopped: any = {status: 'ready', requires_activation: true, access_lease_id: lease};
const active: any = {status: 'active', access_lease_id: lease, code_server_url: url};

describe('VmIdeTab', () => {
  let tab: any;
  let calls: any;
  let onEnd: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    vi.useFakeTimers();
    tab = {closed: false, location: {href: ''}, close: vi.fn(() => { tab.closed = true; })};
    calls = {
      open: vi.fn(() => of(waking)), start: vi.fn(() => of(active)),
      status: vi.fn(() => of(waking)), close: vi.fn(() => of(void 0)),
    };
    onEnd = vi.fn();
  });

  afterEach(() => vi.useRealTimers());

  function waitFor(accept?: () => boolean): VmIdeTab {
    const ide = new VmIdeTab('owner', tab, calls, onEnd as any, accept);
    ide.start();
    return ide;
  }

  function expectEnded(messageKey: string | null) {
    expect(onEnd).toHaveBeenCalledExactlyOnceWith(messageKey);
    expect(calls.close).toHaveBeenCalledExactlyOnceWith(lease);
    expect(tab.closed).toBe(true);
    expect(tab.location.href).toBe('');
  }

  it('starts the IDE of the woken VM on its own lease and shows it', async () => {
    waitFor();
    await vi.advanceTimersByTimeAsync(6000);
    calls.status.mockReturnValue(of(stopped));
    await vi.advanceTimersByTimeAsync(3000);
    expect(calls.start).toHaveBeenCalledExactlyOnceWith(lease);
    expect(tab.location.href).toBe(url);
    expect(onEnd).toHaveBeenCalledExactlyOnceWith(null);
    // The IDE has the tab and the lease now.
    await vi.advanceTimersByTimeAsync(VM_IDE_WAIT_MS);
    window.dispatchEvent(new Event('pagehide'));
    expect(tab.close).not.toHaveBeenCalled();
    expect(calls.close).not.toHaveBeenCalled();
  });

  it('waits 15 minutes by the clock, however seldom a hidden page polls', async () => {
    waitFor();
    // A hidden page: 14 polls, one each minute.
    for (let minute = 1; minute < 15; minute++) {
      vi.setSystemTime(Date.now() + 57_000);
      await vi.advanceTimersByTimeAsync(3000);
    }
    expect(calls.status).toHaveBeenCalledTimes(14);
    expect(tab.closed).toBe(false);
    vi.setSystemTime(Date.now() + 57_000);
    await vi.advanceTimersByTimeAsync(3000);
    expectEnded('jobs.lifecycle.wakeTimedOut');
  });

  it.each(['open', 'status', 'start'])('ends at the limit when the answer to %s never comes', async hung => {
    calls.status.mockReturnValue(of(stopped));
    const never = new Subject<any>();
    calls[hung].mockReturnValue(never);
    waitFor();
    await vi.advanceTimersByTimeAsync(VM_IDE_WAIT_MS);
    expect(calls[hung]).toHaveBeenCalledTimes(1);
    // The lease of a first start becomes known only with its answer.
    if (hung === 'open') never.next(active);
    expectEnded('jobs.lifecycle.wakeTimedOut');
  });

  it('polls on while a started IDE is not ready, and shows it when it is', async () => {
    calls.status.mockReturnValue(of(stopped));
    calls.start.mockReturnValue(of(waking));
    waitFor();
    await vi.advanceTimersByTimeAsync(9000);
    expect(tab.closed).toBe(false);
    calls.status.mockReturnValue(of(active));
    await vi.advanceTimersByTimeAsync(3000);
    expect(tab.location.href).toBe(url);
    expect(calls.close).not.toHaveBeenCalled();
  });

  it.each([null, {status: 'unavailable'}, {status: 'failed'}])('outlives one failed poll, not two in a row (%o)', async failed => {
    waitFor();
    for (const answer of [failed, waking, failed]) {
      calls.status.mockReturnValue(of(answer));
      await vi.advanceTimersByTimeAsync(3000);
      expect(tab.closed).toBe(false);
    }
    calls.status.mockReturnValue(of(failed));
    await vi.advanceTimersByTimeAsync(3000);
    expectEnded('jobs.lifecycle.ideUnavailable');
  });

  it.each([null, {status: 'unavailable'}, {...active, access_lease_id: 'another'}])('does not repeat a start that failed (%o)', async answer => {
    calls.status.mockReturnValue(of(stopped));
    calls.start.mockReturnValue(of(answer));
    waitFor();
    await vi.advanceTimersByTimeAsync(9000);
    expect(calls.start).toHaveBeenCalledTimes(1);
    expectEnded('jobs.lifecycle.ideUnavailable');
  });

  it('ends without a message when the person closed the tab', async () => {
    waitFor();
    tab.closed = true;
    await vi.advanceTimersByTimeAsync(3000);
    expectEnded(null);
  });

  it.each(['abandon', 'leave the site', 'show another owner'])('closes the tab and its lease once on %s', async way => {
    let current = true;
    const ide = waitFor(() => current);
    if (way === 'abandon') ide.abandon();
    if (way === 'leave the site') window.dispatchEvent(new Event('pagehide'));
    if (way === 'show another owner') current = false;
    await vi.advanceTimersByTimeAsync(3000);
    ide.abandon();
    expectEnded(null);
  });

  it('closes a lease that is admitted after the wait was given up', () => {
    const late = new Subject<any>();
    calls.open.mockReturnValue(late);
    waitFor().abandon();
    expect(calls.close).not.toHaveBeenCalled();
    late.next(active);
    expectEnded(null);
  });

  it('reserves the tab with the waiting text, cut off from this page', () => {
    const opened: any = {opener: window, document: {title: '', body: {textContent: ''}}};
    const open = vi.spyOn(window, 'open').mockReturnValueOnce(opened).mockReturnValueOnce(null);
    expect(reserveVmIdeTab('Starting')).toBe(opened);
    expect(opened).toEqual({opener: null, document: {title: 'Starting', body: {textContent: 'Starting'}}});
    expect(reserveVmIdeTab('Starting')).toBeNull();
    open.mockRestore();
  });
});
