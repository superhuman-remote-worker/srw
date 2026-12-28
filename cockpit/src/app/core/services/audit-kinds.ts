import { AuditEntry, AuditRowKind } from '../models/audit.model';

/**
 * The row types of a job's audit list, for Agent Activity's filter chips.
 *
 * A row has one kind by what it is: a model call, a tool call (file tools
 * and citation tools apart from the rest, as their badges are), a memory
 * step, an error, or one of the steps that keep the job's books ("system").
 * A tool call that failed is listed with the errors as well as with its
 * tools, so a hidden tool type never hides a failure.
 *
 * The server filters ({@link auditKindQuery} is what it is asked for). Its
 * kinds are `llm`, `tool`, `memory`, `system` and `error`, with the same
 * step types as here (`_audit_filter` in
 * src/orchestrator/database/audit_store.py); the three tool chips are one
 * server kind narrowed by tool name, so which tool has which badge is decided
 * here alone.
 */

/** Every chip, in the order they are shown. */
export const AUDIT_ROW_KINDS: readonly AuditRowKind[] = [
  'llm',
  'file',
  'tool',
  'cite',
  'memory',
  'system',
  'error',
];

/** Tool name -> category: the badge and the colour of a tool call's row. */
export const TOOL_CATEGORIES: Readonly<Record<string, string>> = {
  // Workspace tools
  read_file: 'workspace',
  write_file: 'workspace',
  edit_file: 'workspace',
  list_files: 'workspace',
  delete_file: 'workspace',
  search_files: 'workspace',
  file_exists: 'workspace',
  move_file: 'workspace',
  rename_file: 'workspace',
  copy_file: 'workspace',
  get_document_info: 'workspace',
  // Core tools
  next_phase_todos: 'core',
  todo_complete: 'core',
  todo_list: 'core',
  todo_rewind: 'core',
  mark_complete: 'core',
  job_complete: 'core',
  // Research tools
  web_search: 'research',
  // Citation tools
  cite_document: 'citation',
  cite_web: 'citation',
  list_sources: 'citation',
  get_citation: 'citation',
  list_citations: 'citation',
  edit_citation: 'citation',
  // Graph tools (Neo4j datasource)
  cypher_query: 'graph',
  cypher_execute: 'graph',
  get_database_schema: 'graph',
  // SQL tools (PostgreSQL datasource)
  sql_query: 'sql',
  sql_export: 'sql',
  sql_schema: 'sql',
  sql_execute: 'sql',
  // MongoDB tools (MongoDB datasource)
  mongo_query: 'mongodb',
  mongo_aggregate: 'mongodb',
  mongo_schema: 'mongodb',
  mongo_insert: 'mongodb',
  mongo_update: 'mongodb',
  // Communication tools
  send_message: 'communication',
  // Delegation tools
  delegate_agent: 'delegation',
  wait_agent: 'delegation',
  message_agent: 'delegation',
  stop_agent: 'delegation',
  list_agents: 'delegation',
  // The other running agents of the project
  list_peers: 'peers',
  message_peer: 'peers',
};

function toolsOf(category: string): string[] {
  return Object.keys(TOOL_CATEGORIES).filter((name) => TOOL_CATEGORIES[name] === category);
}

/** The tools whose rows carry the FILE badge. */
export const FILE_TOOLS: readonly string[] = toolsOf('workspace');
/** The tools whose rows carry the CITE badge. */
export const CITE_TOOLS: readonly string[] = toolsOf('citation');

/** A step that says what memory or the knowledge base did around a model call. */
export function isMemoryStep(stepType: string): boolean {
  return (
    stepType.startsWith('memory_') || stepType === 'knowledge_inject' || stepType === 'kb_unavailable'
  );
}

/** The kind of one row, by its step type and, for a tool call, its tool. */
export function auditRowKind(entry: Pick<AuditEntry, 'step_type' | 'tool'>): AuditRowKind {
  const stepType = String(entry.step_type);
  if (stepType === 'llm') return 'llm';
  if (stepType === 'tool') {
    const category = TOOL_CATEGORIES[entry.tool?.name ?? ''];
    if (category === 'workspace') return 'file';
    if (category === 'citation') return 'cite';
    return 'tool';
  }
  if (isMemoryStep(stepType)) return 'memory';
  if (stepType === 'error' || stepType === 'warning') return 'error';
  return 'system';
}

/** The kinds the audit read takes (`?kinds=`). */
export type AuditServerKind = 'llm' | 'tool' | 'memory' | 'system' | 'error';

/**
 * What the audit read is asked for: the kinds to read, and for the tool
 * calls among them either the only tools to read or the tools to leave out.
 */
export interface AuditKindQuery {
  kinds: AuditServerKind[];
  tool?: string[];
  toolExcept?: string[];
}

/**
 * The read for a set of hidden chips. `null` when nothing is hidden: that is
 * the plain read. `kinds` is empty when every chip is off, and nothing needs
 * to be read at all.
 */
export function auditKindQuery(hidden: ReadonlySet<AuditRowKind>): AuditKindQuery | null {
  const shown = (kind: AuditRowKind) => !hidden.has(kind);
  if (AUDIT_ROW_KINDS.every(shown)) return null;

  const query: AuditKindQuery = { kinds: [] };
  if (shown('llm')) query.kinds.push('llm');

  const file = shown('file');
  const cite = shown('cite');
  const rest = shown('tool');
  if (file || cite || rest) {
    query.kinds.push('tool');
    if (!(file && cite && rest)) {
      if (rest) {
        // Every tool call but the hidden badges'.
        query.toolExcept = [...(file ? [] : FILE_TOOLS), ...(cite ? [] : CITE_TOOLS)];
      } else {
        // Only the shown badges' tools.
        query.tool = [...(file ? FILE_TOOLS : []), ...(cite ? CITE_TOOLS : [])];
      }
    }
  }

  if (shown('memory')) query.kinds.push('memory');
  if (shown('system')) query.kinds.push('system');
  if (shown('error')) query.kinds.push('error');
  return query;
}

/** One text per filter, to tell two filters apart. */
export function auditKindQueryKey(query: AuditKindQuery | null): string {
  if (!query) return '';
  return [
    query.kinds.join(','),
    query.tool ? `only:${query.tool.join(',')}` : '',
    query.toolExcept ? `except:${query.toolExcept.join(',')}` : '',
  ].join('|');
}
