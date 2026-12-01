import {describe, expect, it} from 'vitest';
import {
  AUDIT_ROW_KINDS,
  CITE_TOOLS,
  FILE_TOOLS,
  TOOL_CATEGORIES,
  auditKindQuery,
  auditKindQueryKey,
  auditRowKind,
  isMemoryStep,
} from './audit-kinds';
import {AuditRowKind} from '../models/audit.model';

const hide = (...kinds: AuditRowKind[]) => auditKindQuery(new Set(kinds));

describe('auditRowKind', () => {
  it('gives every row one kind by its step type', () => {
    expect(auditRowKind({step_type: 'llm'})).toBe('llm');
    expect(auditRowKind({step_type: 'error'})).toBe('error');
    expect(auditRowKind({step_type: 'warning'})).toBe('error');
    for (const step of ['memory_retrieve', 'memory_inject', 'memory_prefetch', 'knowledge_inject', 'kb_unavailable']) {
      expect(auditRowKind({step_type: step})).toBe('memory');
    }
    for (const step of ['initialize', 'check', 'phase_complete', 'phase_transition', 'audit_receipt', 'a_step_added_later']) {
      expect(auditRowKind({step_type: step})).toBe('system');
    }
  });

  it('tells tool calls apart by their badge', () => {
    expect(auditRowKind({step_type: 'tool', tool: {name: 'read_file'}})).toBe('file');
    expect(auditRowKind({step_type: 'tool', tool: {name: 'cite_web'}})).toBe('cite');
    expect(auditRowKind({step_type: 'tool', tool: {name: 'shell_execute'}})).toBe('tool');
    expect(auditRowKind({step_type: 'tool', tool: {name: 'todo_complete'}})).toBe('tool');
    expect(auditRowKind({step_type: 'tool'})).toBe('tool');
  });

  it('knows a memory step', () => {
    expect(isMemoryStep('memory_store')).toBe(true);
    expect(isMemoryStep('knowledge_inject')).toBe(true);
    expect(isMemoryStep('memory')).toBe(false);
    expect(isMemoryStep('tool')).toBe(false);
  });

  it('lists the new sql_export tool with the other SQL tools', () => {
    expect(TOOL_CATEGORIES['sql_export']).toBe('sql');
    expect(TOOL_CATEGORIES['sql_export']).toBe(TOOL_CATEGORIES['sql_query']);
  });
});

describe('auditKindQuery', () => {
  it('is the plain read while nothing is hidden', () => {
    expect(hide()).toBeNull();
    expect(auditKindQueryKey(hide())).toBe('');
  });

  it('everything except memory is four kinds and no tool names', () => {
    expect(hide('memory')).toEqual({kinds: ['llm', 'tool', 'system', 'error']});
  });

  it('errors only', () => {
    expect(hide('llm', 'file', 'tool', 'cite', 'memory', 'system')).toEqual({kinds: ['error']});
  });

  it('a hidden tool badge leaves the other tool calls: every tool but its own', () => {
    expect(hide('file')).toEqual({
      kinds: ['llm', 'tool', 'memory', 'system', 'error'],
      toolExcept: [...FILE_TOOLS],
    });
    expect(hide('file', 'cite').toolExcept).toEqual([...FILE_TOOLS, ...CITE_TOOLS]);
  });

  it('with the other tool calls hidden, only the shown badges\' tools are read', () => {
    expect(hide('tool')).toEqual({
      kinds: ['llm', 'tool', 'memory', 'system', 'error'],
      tool: [...FILE_TOOLS, ...CITE_TOOLS],
    });
    expect(hide('tool', 'cite').tool).toEqual([...FILE_TOOLS]);
  });

  it('no tool chip on: no tool kind at all', () => {
    expect(hide('file', 'tool', 'cite')).toEqual({kinds: ['llm', 'memory', 'system', 'error']});
  });

  it('every chip off asks for nothing', () => {
    expect(hide(...AUDIT_ROW_KINDS)).toEqual({kinds: []});
  });

  it('two filters have the same key only when they read the same rows', () => {
    const keys = new Set(
      [hide(), hide('memory'), hide('file'), hide('tool'), hide('file', 'tool'), hide('cite'), hide(...AUDIT_ROW_KINDS)].map(
        auditKindQueryKey,
      ),
    );
    expect(keys.size).toBe(7);
    expect(auditKindQueryKey(hide('memory', 'file'))).toBe(auditKindQueryKey(hide('file', 'memory')));
  });

  it('has file and citation tools to name', () => {
    expect(FILE_TOOLS).toContain('read_file');
    expect(FILE_TOOLS).toContain('edit_file');
    expect(CITE_TOOLS).toContain('cite_web');
    expect(FILE_TOOLS.filter((name) => CITE_TOOLS.includes(name))).toEqual([]);
  });
});
