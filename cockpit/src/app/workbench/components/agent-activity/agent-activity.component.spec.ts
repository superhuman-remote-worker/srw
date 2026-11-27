import {describe, expect, it, beforeAll, beforeEach, vi} from 'vitest';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import {ɵresolveComponentResources} from '@angular/core';
import {AgentActivityComponent} from './agent-activity.component';
import {AuditEntry, AuditRowKind} from '../../../core/models/audit.model';
import {AuditTraceService} from '../../../core/services/audit-trace.service';
import {DataService} from '../../../core/services/data.service';
import {JobContextService} from '../../../core/services/job-context.service';
import {LiveTailService} from '../../../core/services/live-tail.service';
import {RequestService} from '../../services/request.service';
import {TraceViewService} from '../../../core/services/trace-view.service';

describe('AgentActivityComponent colors', () => {
  let c: AgentActivityComponent;
  let fixture: ComponentFixture<AgentActivityComponent>;
  // What the template reads of an empty trace, and the one call that fills it.
  const trace = {
    show: vi.fn(() => Promise.resolve()),
    rows: () => [],
    total: () => 0,
    jobId: () => null,
    loading: () => false,
    loadingMore: () => false,
    refreshing: () => false,
    error: () => null,
    hasMore: () => false,
    newCount: () => 0,
  };
  const hidden = new Set<AuditRowKind>(['memory']);
  const view = {order: () => 'desc' as const, hidden: () => hidden};
  const detach = vi.fn();
  const liveTail = {attach: vi.fn(() => detach)};
  let selectedJob: string | null = null;
  const jobContext = {plansInPhases: vi.fn((id: string | null) => id !== 'direct')};

  // The template renders <app-spinner>, whose @Component uses an external
  // `styleUrl`. The Angular CLI normally inlines styleUrl content at build
  // time; this project's vitest setup JIT-compiles raw TS with no such
  // transform, so `TestBed.configureTestingModule` throws ("Component
  // 'AppSpinnerComponent' is not resolved") unless the pending resource
  // queue is drained first. Nothing here renders the template, so an
  // empty-string resolver is enough to unblock compilation.
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(() => {
    TestBed.configureTestingModule({
      imports: [AgentActivityComponent],
      providers: [
        // The constructor eagerly injects these three services. The real
        // AuditTraceService pulls in ApiService -> TranslocoService ->
        // HttpClient, none of which are wired up in this unit test, and
        // getStepColor/getToolColor never touch any of them, so light
        // stand-ins are enough to satisfy DI.
        {provide: AuditTraceService, useValue: trace},
        {provide: TraceViewService, useValue: view},
        {provide: DataService, useValue: {currentJobId: () => selectedJob}},
        {provide: JobContextService, useValue: jobContext},
        {provide: LiveTailService, useValue: liveTail},
        {provide: RequestService, useValue: {}},
      ],
    });
    liveTail.attach.mockClear();
    detach.mockClear();
    trace.show.mockClear();
    selectedJob = null;
    fixture = TestBed.createComponent(AgentActivityComponent);
    c = fixture.componentInstance;
  });

  it('hands its trace to the live tail while it is on screen', () => {
    // An open panel follows a running job (AUTO) and answers the picker's
    // refresh; a closed one must stop being asked.
    expect(liveTail.attach).toHaveBeenCalledExactlyOnceWith(trace);
    expect(detach).not.toHaveBeenCalled();
    fixture.destroy();
    expect(detach).toHaveBeenCalledOnce();
  });

  it('shows the selected job in the order and without the row types the reader set', () => {
    // The job comes from the selection, the order and the hidden types from
    // the reader's remembered view of that job; one call, so one read.
    selectedJob = 'job-1';
    const other = TestBed.createComponent(AgentActivityComponent);
    other.detectChanges();
    expect(trace.show).toHaveBeenLastCalledWith({jobId: 'job-1', order: 'desc', hidden});
  });

  it('has one chip per row type, hidden ones marked as not pressed', () => {
    selectedJob = 'job-1';
    const other = TestBed.createComponent(AgentActivityComponent);
    other.detectChanges();
    const chips = [...(other.nativeElement as HTMLElement).querySelectorAll('.kind-chip')];
    expect(chips.map((chip) => chip.getAttribute('data-kind'))).toEqual([
      'llm', 'file', 'tool', 'cite', 'memory', 'system', 'error',
    ]);
    expect(chips.map((chip) => chip.getAttribute('aria-pressed'))).toEqual([
      'true', 'true', 'true', 'true', 'false', 'true', 'true',
    ]);
  });

  it('a click hides or shows a type, Shift or Alt shows it alone', () => {
    const toggleKind = vi.fn();
    const showOnly = vi.fn();
    Object.assign(view, {toggleKind, showOnly});
    c.onChip('memory', new MouseEvent('click'));
    expect(toggleKind).toHaveBeenCalledExactlyOnceWith('memory');
    c.onChip('error', new MouseEvent('click', {shiftKey: true}));
    c.onChip('llm', new MouseEvent('click', {altKey: true}));
    expect(showOnly.mock.calls).toEqual([['error'], ['llm']]);
    expect(toggleKind).toHaveBeenCalledTimes(1);
  });

  it('gives memory rows the colour of the Memory chip', () => {
    const memory = c.chips.find((chip) => chip.kind === 'memory')!.color;
    expect(c.getStepColor('memory_retrieve')).toBe(memory);
    expect(c.getStepColor('knowledge_inject')).toBe(memory);
  });

  it('shows the phase of a job with phases and not of a job without', () => {
    // A job without phases never leaves its first phase: rows an older agent
    // wrote for it all say "strategic", which is no information.
    selectedJob = 'phased';
    expect(TestBed.createComponent(AgentActivityComponent).componentInstance.showPhase()).toBe(true);
    selectedJob = 'direct';
    expect(TestBed.createComponent(AgentActivityComponent).componentInstance.showPhase()).toBe(false);
    expect(jobContext.plansInPhases).toHaveBeenLastCalledWith('direct');
  });

  describe('rows', () => {
    const entry = (over: Partial<AuditEntry>): AuditEntry =>
      ({
        _id: '7',
        job_id: 'job-1',
        step_number: 7,
        step_type: 'tool',
        node_name: 'tools',
        timestamp: '2026-11-27T10:00:00Z',
        iteration: 3,
        ...over,
      }) as AuditEntry;

    it('calls a tool call by its tool, and any other row by its node', () => {
      // Every tool call's node is "tools"; the tool's name tells them apart.
      expect(c.rowName(entry({tool: {name: 'edit_file'}}))).toBe('edit_file');
      expect(c.rowName(entry({step_type: 'llm', node_name: 'execute'}))).toBe('execute');
      expect(c.rowName(entry({}))).toBe('tools');
    });

    it('marks a tool call that failed, and a memory step that reports a failure', () => {
      expect(c.hasFailed(entry({tool: {name: 'edit_file', success: false}}), null)).toBe(true);
      expect(c.hasFailed(entry({tool: {name: 'edit_file', success: true}}), null)).toBe(false);
      expect(c.hasFailed(entry({tool: {name: 'edit_file', success: null}}), null)).toBe(false);
      const prefetch = entry({step_type: 'memory_prefetch', ...{errors: ['no model'], status: 'empty'}});
      expect(c.hasFailed(prefetch, c.memoryView(prefetch))).toBe(true);
    });

    it('labels memory and knowledge rows by what they are, and unknown steps in plain words', () => {
      expect(c.getStepBadge('memory_retrieve')).toBe('MEMORY');
      expect(c.getStepBadge('memory_prefetch')).toBe('MEMORY');
      expect(c.getStepBadge('knowledge_inject')).toBe('KNOWLEDGE');
      expect(c.getStepBadge('phase_transition')).toBe('PHASE TRANSITION');
      expect(c.getStepBadge('llm')).toBe('LLM');
      expect(c.getStepBadge('tool', entry({tool: {name: 'read_file'}}))).toBe('FILE');
    });

    it('says what a memory row did, and nothing for any other row', () => {
      const store = entry({step_type: 'memory_store', ...{type: 'factual', tokens: 66, importance: 0.9}});
      expect(c.memoryView(store)?.summary).toBe('factual · 66 tokens · importance 0.9');
      expect(c.memoryView(store)).toBe(c.memoryView(store)); // worked out once per row
      expect(c.memoryView(entry({}))).toBeNull();
    });

    it('shows a phase only when it is a label', () => {
      expect(c.phaseLabel(entry({phase: 'tactical', phase_number: 1}))).toBe('tactical (1)');
      expect(c.phaseLabel(entry({phase: 'strategic'}))).toBe('strategic');
      expect(c.phaseLabel(entry({}))).toBeNull();
      // phase_complete: the payload's `phase` object replaced the row's
      // phase, and the row said "Phase: [object Object]".
      const archived = entry({
        step_type: 'phase_complete',
        phase_number: 2,
        ...({phase: {completed: null, archive_path: 'archive/todos_phase_0.md'}} as object),
      });
      expect(c.phaseLabel(archived)).toBeNull();
      expect(c.getRoutingData(archived)).toEqual({
        phase: {completed: null, archive_path: 'archive/todos_phase_0.md'},
      });
      expect(c.showsStepData(archived)).toBe(true);
      expect(c.stepDataLabel(archived)).toBe('Data');
    });

    it('shows the data of the bookkeeping steps, not of the rows that have their own details', () => {
      expect(c.showsStepData(entry({step_type: 'check'}))).toBe(true);
      expect(c.stepDataLabel(entry({step_type: 'check'}))).toBe('Decision');
      expect(c.showsStepData(entry({step_type: 'phase_transition'}))).toBe(true);
      for (const stepType of ['llm', 'tool', 'error', 'initialize', 'memory_inject', 'knowledge_inject']) {
        expect(c.showsStepData(entry({step_type: stepType}))).toBe(false);
      }
    });

    it('a memory group stays open while it grows, at either end', () => {
      const rows = [entry({_id: '11', step_type: 'memory_retrieve'}), entry({_id: '12', step_type: 'memory_inject'})];
      expect(c.isGroupOpen(rows)).toBe(false);
      c.toggleGroup(rows);
      expect(c.isGroupOpen(rows)).toBe(true);
      // The job wrote another memory row, and an older page was loaded.
      const grown = [entry({_id: '10', step_type: 'memory_store'}), ...rows, entry({_id: '13', step_type: 'memory_verdict'})];
      expect(c.isGroupOpen(grown)).toBe(true);
      // Another group is not opened by it.
      expect(c.isGroupOpen([entry({_id: '20', step_type: 'memory_retrieve'}), entry({_id: '21', step_type: 'memory_inject'})])).toBe(false);
      c.toggleGroup(grown);
      expect(c.isGroupOpen(grown)).toBe(false);
      expect(c.isGroupOpen(rows)).toBe(false);
    });
  });

  it('maps nominal step types to ramp tokens', () => {
    expect(c.getStepColor('llm')).toBe('var(--cat-4)');
    expect(c.getStepColor('tool')).toBe('var(--cat-7)');
    expect(c.getStepColor('initialize')).toBe('var(--cat-6)');
  });

  it('maps the error step type to the semantic danger token', () => {
    expect(c.getStepColor('error')).toBe('var(--danger)');
  });

  it('maps tool categories to ramp tokens', () => {
    expect(c.getToolColor('read_file')).toBe('var(--cat-6)'); // workspace
  });

  it('falls back to the muted token for unknown step types', () => {
    expect(c.getStepColor('nonsense' as never)).toBe('var(--text-muted)');
  });
});
