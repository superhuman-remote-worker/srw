import {describe, expect, it, beforeAll, beforeEach, vi} from 'vitest';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import {ɵresolveComponentResources} from '@angular/core';
import {AgentActivityComponent} from './agent-activity.component';
import {AuditRowKind} from '../../../core/models/audit.model';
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
