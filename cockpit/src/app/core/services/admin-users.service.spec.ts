import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import {
  CUSTOM_ELEMENTS_SCHEMA,
  Injector,
  Input,
  Output,
  runInInjectionContext,
  signal,
  Type,
  ViewChild,
  ɵresolveComponentResources,
} from '@angular/core';
import {HttpClient} from '@angular/common/http';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {NEVER, of, Subject, throwError} from 'rxjs';
import {AdminUsersService} from './admin-users.service';
import {NotificationService} from './notification.service';
import {McpServerQuestionsSetting, SnapshotRetentionSettings, User} from '../models/api.model';
import {AppButtonComponent} from '../../ui/button';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppInputComponent} from '../../ui/input';
import {AdminUsersComponent} from '../../views/admin/users/admin-users.component';
import en from '../../../assets/i18n/en.json';
import de from '../../../assets/i18n/de-DE.json';

function createService(mockHttp?: any) {
  const http = mockHttp ?? {
    get: vi.fn().mockReturnValue(of([])),
    put: vi.fn().mockReturnValue(of({})),
    post: vi.fn().mockReturnValue(of({})),
    patch: vi.fn().mockReturnValue(of({})),
    delete: vi.fn().mockReturnValue(of({})),
  };

  const injector = Injector.create({
    providers: [{provide: HttpClient, useValue: http}],
  });

  const service = runInInjectionContext(injector, () => new AdminUsersService());
  return {service, http};
}

describe('AdminUsersService', () => {
  it('loads users (incl. approval status) from /admin/users', () => {
    const rows: Partial<User>[] = [
      {id: '1', display_name: 'A', is_approved: true},
      {id: '2', display_name: 'B', is_approved: false},
    ];
    const http = {
      get: vi.fn().mockReturnValue(of(rows)),
      put: vi.fn(),
      post: vi.fn(),
      patch: vi.fn(),
      delete: vi.fn(),
    };
    const {service} = createService(http);
    service.loadUsers();
    expect(http.get).toHaveBeenCalledWith(
      expect.stringContaining('/admin/users'),
    );
    expect(service.users()).toHaveLength(2);
    expect(service.users()[1].is_approved).toBe(false);
  });

  it('PATCHes a flag and updates the row in place (no full reload)', () => {
    const http = {
      get: vi.fn().mockReturnValue(of([])),
      patch: vi.fn().mockReturnValue(of({status: 'updated'})),
      put: vi.fn(),
      post: vi.fn(),
      delete: vi.fn(),
    };
    const {service} = createService(http);
    service.users.set([
      {id: 'u-1', display_name: 'A', is_approved: true},
      {id: 'u-2', display_name: 'B', is_approved: true},
    ] as User[]);
    service.patchUser('u-1', {is_approved: false}).subscribe();
    expect(http.patch).toHaveBeenCalledWith(
      expect.stringContaining('/admin/users/u-1'),
      {is_approved: false},
    );
    // No full reload: the changed row is patched in place so the list does not
    // re-fetch and visibly "jump"; only the targeted row changes.
    expect(http.get).not.toHaveBeenCalled();
    expect(service.users()[0].is_approved).toBe(false);
    expect(service.users()[1].is_approved).toBe(true);
  });

  it('POSTs bulk approval to /admin/users/approve with user_ids and reloads', () => {
    const http = {
      get: vi.fn().mockReturnValue(of([])),
      post: vi.fn().mockReturnValue(
        of({
          approved_count: 2,
          results: [
            {id: 'a', status: 'approved'},
            {id: 'b', status: 'approved'},
          ],
        }),
      ),
      put: vi.fn(),
      patch: vi.fn(),
      delete: vi.fn(),
    };
    const {service} = createService(http);
    let got: any = null;
    service.approveUsers(['a', 'b']).subscribe((r) => (got = r));
    expect(http.post).toHaveBeenCalledWith(
      expect.stringContaining('/admin/users/approve'),
      {user_ids: ['a', 'b']},
    );
    expect(got.approved_count).toBe(2);
    expect(http.get).toHaveBeenCalled(); // tap reloads the list
  });
});

describe('AdminUsersService — MCP server questions default', () => {
  const PATH = '/admin/system-settings/mcp_server_questions';

  it('reads the default from its system setting', () => {
    const row = {default: 'accept', updated_at: '2026-11-17T10:00:00Z', updated_by: 'admin'};
    const {service, http} = createService({get: vi.fn().mockReturnValue(of(row)), put: vi.fn()});
    expect(service.mcpServerQuestions()).toBeNull();
    service.loadMcpServerQuestions();
    expect(http.get).toHaveBeenCalledWith(expect.stringMatching(new RegExp(`${PATH}$`)));
    expect(service.mcpServerQuestions()).toEqual(row);
  });

  it('keeps what it knew when the read fails (the endpoint is admin-only)', () => {
    const {service} = createService({
      get: vi.fn().mockReturnValue(throwError(() => ({status: 403}))),
      put: vi.fn(),
    });
    service.loadMcpServerQuestions();
    expect(service.mcpServerQuestions()).toBeNull();
  });

  it('PUTs a new default and keeps the answer', () => {
    const row = {default: 'decline', updated_at: '2026-11-17T11:00:00Z', updated_by: 'root'};
    const http = {get: vi.fn(), put: vi.fn().mockReturnValue(of(row))};
    const {service} = createService(http);
    let answered: McpServerQuestionsSetting | null = null;
    service.setMcpServerQuestionsDefault('decline').subscribe((r) => (answered = r));
    expect(http.put).toHaveBeenCalledWith(expect.stringMatching(new RegExp(`${PATH}$`)), {
      default: 'decline',
    });
    expect(answered).toEqual(row);
    expect(service.mcpServerQuestions()).toEqual(row);
  });
});

describe('AdminUsersComponent — MCP server questions default', () => {
  function create(put: ReturnType<typeof vi.fn>) {
    const admin = {
      users: signal([]),
      vmWorkspaces: signal({enabled: true, updated_at: null, updated_by: null}),
      mcpServerQuestions: signal<McpServerQuestionsSetting | null>({
        default: 'decline',
        updated_at: null,
        updated_by: null,
      }),
      loadUsers: vi.fn(),
      loadVmWorkspaces: vi.fn(),
      loadMcpServerQuestions: vi.fn(),
      setMcpServerQuestionsDefault: put,
      snapshotRetention: signal<SnapshotRetentionSettings | null>(null),
      loadSnapshotRetention: vi.fn(),
      saveSnapshotRetention: vi.fn(),
    };
    // TestBed's injector: the page's effect needs a change-detection scheduler.
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({
      providers: [
        {provide: AdminUsersService, useValue: admin},
        {provide: NotificationService, useValue: {adminUserRegistered: signal(null)}},
      ],
    });
    const component = TestBed.runInInjectionContext(() => new AdminUsersComponent());
    return {admin, component};
  }

  it('loads the default with the page and saves a new choice', () => {
    const put = vi.fn().mockReturnValue(of({default: 'accept', updated_at: null, updated_by: null}));
    const {admin, component} = create(put);
    component.ngOnInit();
    expect(admin.loadMcpServerQuestions).toHaveBeenCalled();
    expect(component.mcpQuestionsDefault()).toBe('decline');
    component.setMcpQuestionsDefault('accept');
    expect(put).toHaveBeenCalledWith('accept');
    expect(component.mcpQuestionsFailed()).toBe(false);
  });

  it('springs back to the stored choice when the save is refused', () => {
    const put = vi.fn().mockReturnValue(throwError(() => ({status: 500})));
    const {admin, component} = create(put);
    component.setMcpQuestionsDefault('accept');
    expect(component.mcpQuestionsDefault()).toBe('decline');
    expect(component.mcpQuestionsFailed()).toBe(true);
    expect(admin.loadMcpServerQuestions).toHaveBeenCalled();
  });

  it('has every string in both languages', () => {
    expect(Object.keys(de.admin.mcpQuestions).sort()).toEqual(
      Object.keys(en.admin.mcpQuestions).sort(),
    );
  });
});

const RETENTION_PATH = '/admin/system-settings/snapshot_retention';
const RETENTION: SnapshotRetentionSettings = {
  ended_job_days: 90,
  ended_session_days: 0,
  updated_at: null,
  updated_by: null,
};

describe('AdminUsersService — how long saved workspaces are kept', () => {
  it('reads and saves the retention setting', () => {
    const saved = {...RETENTION, ended_session_days: 30, updated_by: 'root'};
    const http = {
      get: vi.fn().mockReturnValue(of(RETENTION)),
      put: vi.fn().mockReturnValue(of(saved)),
    };
    const {service} = createService(http);
    expect(service.snapshotRetention()).toBeNull();
    service.loadSnapshotRetention();
    expect(http.get).toHaveBeenCalledWith(expect.stringMatching(new RegExp(`${RETENTION_PATH}$`)));
    expect(service.snapshotRetention()).toEqual(RETENTION);

    let answered: SnapshotRetentionSettings | null = null;
    service.saveSnapshotRetention({ended_session_days: 30}).subscribe((r) => (answered = r));
    expect(http.put).toHaveBeenCalledWith(
      expect.stringMatching(new RegExp(`${RETENTION_PATH}$`)),
      {ended_session_days: 30},
    );
    expect(answered).toEqual(saved);
    expect(service.snapshotRetention()).toEqual(saved);
  });

  it('leaves null when the first read fails, and what it knew when a later one does', () => {
    const http = {get: vi.fn().mockReturnValue(throwError(() => ({status: 403}))), put: vi.fn()};
    const {service} = createService(http);
    service.loadSnapshotRetention();
    expect(service.snapshotRetention()).toBeNull();
    service.snapshotRetention.set(RETENTION);
    service.loadSnapshotRetention();
    expect(service.snapshotRetention()).toEqual(RETENTION);
  });

  it('tells a caller that a read failed, and goes on with the next request', () => {
    const http = {
      get: vi.fn()
        .mockReturnValueOnce(throwError(() => ({status: 500})))
        .mockReturnValueOnce(of(RETENTION)),
    };
    const {service} = createService(http);
    const failed = vi.fn();
    service.readSnapshotRetention().subscribe({error: failed});
    expect(failed).toHaveBeenCalledTimes(1);
    const row = vi.fn();
    service.readSnapshotRetention().subscribe(row);
    expect(row).toHaveBeenCalledWith(RETENTION);
  });

  /** A server whose answers wait for `answer()`. It reads and writes when a
   *  request arrives, so an answer that is held back is an old one. */
  function slowServer() {
    let row = RETENTION;
    const waiting: {name: string; send: () => void}[] = [];
    const reply = (name: string) => {
      const answer = new Subject<SnapshotRetentionSettings>();
      const read = row;
      waiting.push({name, send: () => (answer.next(read), answer.complete())});
      return answer;
    };
    const http = {
      get: vi.fn(() => reply('GET')),
      put: vi.fn((_url: string, body: Partial<SnapshotRetentionSettings>) => {
        row = {...row, ...body};
        return reply(`PUT ${Object.keys(body)[0]}`);
      }),
    };
    /** Answer the newest request first, until none is left. */
    const answerNewestFirst = () => {
      const order: string[] = [];
      for (let next = waiting.pop(); next; next = waiting.pop()) {
        order.push(next.name);
        next.send();
      }
      return order;
    };
    return {http, answerNewestFirst, stored: () => row};
  }

  it('is not put back by a read that began before the save', () => {
    const {http, answerNewestFirst, stored} = slowServer();
    const {service} = createService(http);
    service.loadSnapshotRetention();
    service.saveSnapshotRetention({ended_job_days: 120}).subscribe();
    expect(answerNewestFirst()).toHaveLength(2);
    expect(stored().ended_job_days).toBe(120);
    expect(service.snapshotRetention()).toEqual(stored());
  });

  it('shows both numbers after two saves at once', () => {
    const {http, answerNewestFirst, stored} = slowServer();
    const {service} = createService(http);
    service.saveSnapshotRetention({ended_job_days: 120}).subscribe();
    service.saveSnapshotRetention({ended_session_days: 30}).subscribe();
    expect(answerNewestFirst()).toHaveLength(2);
    expect(stored()).toMatchObject({ended_job_days: 120, ended_session_days: 30});
    expect(service.snapshotRetention()).toEqual(stored());
  });
});

/**
 * The page on the real service and the real ui components, with a store behind
 * HttpClient. This pipeline does not compile signal inputs (see ui/multi-select
 * spec), so they are declared here the way Angular's compiler does it. A
 * stand-in would hide what the field does to a text that is typed into it.
 */
function declareSignals(type: Type<unknown>, inputs: string[], outputs: string[] = []): void {
  for (const name of inputs) {
    Input({isSignal: true, alias: name, required: false} as Input)(type.prototype, name);
  }
  for (const name of outputs) Output(name)(type.prototype, name);
}
declareSignals(AppFormFieldComponent, ['label', 'forId', 'hint', 'error']);
declareSignals(AppButtonComponent, ['variant', 'size'], ['clicked']);
declareSignals(
  AppInputComponent,
  ['value', 'type', 'inputId', 'inputmode', 'readonly', 'invalid', 'min', 'max', 'step'],
  ['changed', 'blurred'],
);
Output('valueChange')(AppInputComponent.prototype, 'value'); // its other half: `value` is a model()
ViewChild('inputEl', {isSignal: true} as never)(AppInputComponent.prototype, 'inputEl');

describe('AdminUsersComponent — how long saved workspaces are kept', () => {
  beforeAll(async () => {
    // The ui components use external styleUrls.
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => vi.useRealTimers());

  function render(stored: SnapshotRetentionSettings | null = RETENTION, lang: 'en' | 'de' = 'en') {
    let row = stored;
    const get = vi.fn((url: string) => {
      if (url.endsWith(RETENTION_PATH)) return row ? of(row) : throwError(() => ({status: 500}));
      return url.endsWith('/admin/users') ? of([]) : throwError(() => ({status: 404}));
    });
    const put = vi.fn((_url: string, body: Partial<SnapshotRetentionSettings>) => {
      row = {...row!, ...body, updated_at: '2026-12-24T03:00:00Z', updated_by: 'root'};
      return of(row);
    });
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({
      imports: [
        AdminUsersComponent,
        TranslocoTestingModule.forRoot({
          langs: {en, de},
          translocoConfig: {availableLangs: ['en', 'de'], defaultLang: lang},
          preloadLangs: true,
        }),
      ],
      providers: [
        {provide: HttpClient, useValue: {get, put}},
        {provide: NotificationService, useValue: {adminUserRegistered: signal(null)}},
      ],
    });
    TestBed.overrideComponent(AdminUsersComponent, {
      set: {
        imports: [TranslocoPipe, AppFormFieldComponent, AppInputComponent, AppButtonComponent],
        schemas: [CUSTOM_ELEMENTS_SCHEMA],
      },
    });
    const fixture = TestBed.createComponent(AdminUsersComponent);
    fixture.detectChanges();
    const root = fixture.nativeElement as HTMLElement;
    const card = () => root.querySelector<HTMLElement>('[data-testid="snapshot-retention"]');
    const text = () => card()!.textContent!.replace(/\s+/g, ' ');
    const field = (key: 'job' | 'session') =>
      root.querySelector<HTMLInputElement>(`#retention-ended-${key}`)!;
    const fire = (key: 'job' | 'session', event: string) => {
      field(key).dispatchEvent(new Event(event));
      fixture.detectChanges();
    };
    /** Key by key over the selected text, as a person types. The browser sends
     *  `change` only when the field is left. */
    const type = (key: 'job' | 'session', value: string) => {
      field(key).value = value.slice(0, 1);
      fire(key, 'input');
      for (const char of value.slice(1)) {
        field(key).value += char;
        fire(key, 'input');
      }
    };
    const enter = (key: 'job' | 'session', value: string) => {
      type(key, value);
      fire(key, 'change');
      fire(key, 'blur');
    };
    const confirms = () =>
      Array.from(root.querySelectorAll<HTMLElement>('[data-testid^="snapshot-retention-confirm"]'));
    const press = (label: string) => {
      const buttons = Array.from(card()!.querySelectorAll('button'));
      buttons.find((b) => b.textContent!.trim() === label)!.click();
      fixture.detectChanges();
    };
    /** Another admin saves, on another page. */
    const storedElsewhere = (change: Partial<SnapshotRetentionSettings>) => {
      row = {...row!, ...change};
    };
    const component = fixture.componentInstance;
    return {
      fixture, component, get, put, card, text, field, fire, type, enter, confirms, press, storedElsewhere,
    };
  }

  const bodies = (put: {mock: {calls: unknown[][]}}) => put.mock.calls.map((call) => call[1]);

  it('loads the retention setting with the page', () => {
    const {get, card, field, text} = render();
    expect(get).toHaveBeenCalledWith(expect.stringMatching(new RegExp(`${RETENTION_PATH}$`)));
    expect(card()).not.toBeNull();
    for (const [key, days] of [['job', '90'], ['session', '0']] as const) {
      expect(field(key).value).toBe(days);
      expect(field(key).inputMode ?? field(key).getAttribute('inputmode')).toBe('numeric');
      expect(card()!.querySelector(`label[for="${field(key).id}"]`)).not.toBeNull();
    }
    expect(text()).not.toContain('Last changed');
  });

  it('shows no card until the setting was read', () => {
    expect(render(null).card()).toBeNull();
  });

  it('comes directly after the default for MCP server questions', () => {
    const {card} = render();
    expect(card()!.previousElementSibling?.getAttribute('data-testid')).toBe('mcp-questions-default');
  });

  // '1.000' is a thousand to a person who writes German, and 1 to Number(). A
  // number field empties itself at '1.', and the rest, '000', is saved as 0.
  it.each([
    '', ' ', '-1', '-120', '3651', '1.5', '1,5', '1.000', '1,000', '2.500', '1 000', '1e2', '1e3', 'abc', '30d',
  ])(
    'does not save %j, and leaves it in the field with the reason',
    (raw) => {
      const {enter, put, confirms, field, card} = render();
      enter('job', raw);
      expect(bodies(put)).toEqual([]);
      expect(confirms()).toEqual([]);
      expect(field('job').value).toBe(raw);
      expect(field('job').getAttribute('aria-invalid')).toBe('true');
      const errors = Array.from(card()!.querySelectorAll('[role="alert"]'));
      expect(errors.map((e) => e.textContent!.trim())).toEqual([en.admin.snapshotRetention.invalid]);
      expect(errors[0].closest('app-form-field')?.contains(field('job'))).toBe(true);
    },
  );

  it('asks when the stored number is no longer the one on the page', () => {
    const {enter, put, confirms, press, field, storedElsewhere} = render();
    storedElsewhere({ended_job_days: 0});
    enter('job', '120');
    expect(put).not.toHaveBeenCalled();
    expect(confirms()[0].textContent).toContain('older than 120 days');
    press('Cancel');
    expect(field('job').value).toBe('0');
    enter('job', '120');
    press('Save');
    expect(bodies(put)).toEqual([{ended_job_days: 120}]);
  });

  it('sends nothing when the stored number cannot be read again', () => {
    const {enter, get, put, field, text} = render();
    get.mockReturnValueOnce(throwError(() => ({status: 500})) as never);
    enter('job', '120');
    expect(put).not.toHaveBeenCalled();
    expect(text()).toContain(en.admin.snapshotRetention.saveFailed);
    expect(field('job').value).toBe('90');
  });

  it('saves 0 as 0 and a longer period at once, each with its own key only', () => {
    const {enter, put, confirms, field, text} = render({...RETENTION, ended_session_days: 30});
    enter('job', '0');
    enter('session', '365');
    expect(bodies(put)).toEqual([{ended_job_days: 0}, {ended_session_days: 365}]);
    expect(confirms()).toEqual([]);
    expect([field('job').value, field('session').value]).toEqual(['0', '365']);
    expect(text()).toContain('by root');
  });

  it('names the consequence of a shorter period and saves only after the confirm', () => {
    const {enter, put, confirms, press, field} = render();
    enter('job', '30');
    expect(put).not.toHaveBeenCalled();
    expect(confirms()).toHaveLength(1);
    expect(confirms()[0].textContent).toContain(
      'At the next cleanup, saved workspaces of ended Jobs that are older than 30 days are deleted.',
    );
    press('Save');
    expect(bodies(put)).toEqual([{ended_job_days: 30}]);
    expect(confirms()).toEqual([]);
    expect(field('job').value).toBe('30');
    // The pressed button is gone; the keyboard goes on from the field.
    expect(document.activeElement).toBe(field('job'));
  });

  it('asks before a period replaces "for ever", which is the number 0', () => {
    const {enter, put, confirms} = render();
    enter('session', '3650');
    expect(put).not.toHaveBeenCalled();
    expect(confirms()[0].textContent).toContain('of ended Sessions that are older than 3650 days');
    enter('session', '1');
    expect(confirms()[0].textContent).toContain('of ended Sessions that are older than 1 day are');
    enter('job', '1');
    expect(confirms()[0].textContent).toContain('of ended Jobs that are older than 1 day are');
  });

  it('goes back to the saved number when the confirm is refused', () => {
    const {enter, put, confirms, press, field} = render();
    enter('job', '30');
    press('Cancel');
    expect(put).not.toHaveBeenCalled();
    expect(confirms()).toEqual([]);
    expect(field('job').value).toBe('90');
    expect(document.activeElement).toBe(field('job'));
  });

  it('never confirms a number that is being edited, and asks again when the field is left', () => {
    const {enter, type, fire, put, confirms, press} = render();
    enter('job', '30');
    type('job', '3');
    expect(confirms()).toEqual([]);
    // Back to the text of the last `change`: the browser sends no new one.
    type('job', '30');
    fire('job', 'blur');
    expect(confirms()).toHaveLength(1);
    press('Save');
    expect(bodies(put)).toEqual([{ended_job_days: 30}]);
  });

  it('keeps the two fields apart', () => {
    const {enter, put, confirms, field, text} = render();
    enter('job', '30');
    enter('session', '');
    expect(confirms()).toHaveLength(1);
    expect(field('session').getAttribute('aria-invalid')).toBe('true');
    expect(field('job').getAttribute('aria-invalid')).toBeNull();
    // The other field is saved; the empty one still says that it is not.
    enter('job', '120');
    expect(bodies(put)).toEqual([{ended_job_days: 120}]);
    expect(text()).toContain(en.admin.snapshotRetention.invalid);
    enter('session', '0');
    expect(put).toHaveBeenCalledTimes(1);
    expect(text()).not.toContain(en.admin.snapshotRetention.invalid);
  });

  it('shows a failed save and reads the setting again', () => {
    const {component, enter, put, field, text, storedElsewhere} = render();
    put.mockImplementationOnce((() => {
      storedElsewhere({ended_session_days: 7});
      return throwError(() => ({status: 500}));
    }) as never);
    enter('job', '120');
    expect(component.snapshotRetentionError()).toBe('admin.snapshotRetention.saveFailed');
    expect(text()).toContain(en.admin.snapshotRetention.saveFailed);
    // Both fields show what is stored now, not what was sent.
    expect([field('job').value, field('session').value]).toEqual(['90', '7']);
    enter('job', '120');
    expect(component.snapshotRetentionError()).toBeNull();
    expect(field('job').value).toBe('120');
  });

  it('takes no new number for a field while one is being checked and saved', () => {
    const {fixture, enter, get, put, field} = render();
    const check = new Subject<SnapshotRetentionSettings>();
    const answer = new Subject<SnapshotRetentionSettings>();
    get.mockReturnValueOnce(check as never);
    put.mockReturnValueOnce(answer as never);
    enter('job', '120');
    expect(put).not.toHaveBeenCalled();
    expect([field('job').readOnly, field('session').readOnly]).toEqual([true, false]);
    check.next(RETENTION);
    check.complete();
    fixture.detectChanges();
    expect(put).toHaveBeenCalledTimes(1);
    expect(field('job').readOnly).toBe(true);
    answer.next({...RETENTION, ended_job_days: 120});
    answer.complete();
    fixture.detectChanges();
    expect(field('job').readOnly).toBe(false);
    expect(field('job').value).toBe('120');
  });

  it('gives up on a request without an answer, and then sends the next one', () => {
    vi.useFakeTimers();
    const {fixture, enter, get, put, field, text} = render({...RETENTION, ended_session_days: 30});
    const wait = (ms: number) => {
      vi.advanceTimersByTime(ms);
      fixture.detectChanges();
    };
    const answer = new Subject<SnapshotRetentionSettings>();
    get.mockReturnValueOnce(NEVER as never);
    put.mockReturnValueOnce(answer as never);
    enter('job', '120');
    enter('session', '0');
    wait(14_999);
    expect(put).not.toHaveBeenCalled();
    wait(1);
    expect(text()).toContain(en.admin.snapshotRetention.saveFailed);
    expect(field('job').value).toBe('90');
    expect(bodies(put)).toEqual([{ended_session_days: 0}]);
    // Its own time began with its turn, not while it waited.
    wait(14_000);
    expect(field('session').readOnly).toBe(true);
    answer.next(RETENTION);
    answer.complete();
    fixture.detectChanges();
    expect([field('session').readOnly, field('session').value]).toEqual([false, '0']);
  });

  it('has every string in both languages', () => {
    expect(Object.keys(de.admin.snapshotRetention).sort()).toEqual(
      Object.keys(en.admin.snapshotRetention).sort(),
    );
    for (const lang of ['en', 'de'] as const) {
      const {enter, text} = render({...RETENTION, updated_at: '2026-12-24T03:00:00Z'}, lang);
      for (const [job, session] of [['1', '1'], ['30', '30'], ['', '']]) {
        enter('job', job);
        enter('session', session);
        expect(text()).not.toContain('admin.snapshotRetention');
        expect(text()).not.toContain('common.');
        expect(text()).not.toContain('{{');
      }
    }
  });
});
