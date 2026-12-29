/**
 * What a job handed in, as `GET /api/jobs/{id}/result` returns it
 * (orchestrator.services.job_result). The server computes it from the job's
 * own files each time it is read; the committed samples under `fixtures/`
 * are written by the orchestrator's wire test.
 */

export type JobResultState = 'ready' | 'look' | 'problem';

/** Why the result is not simply ready, strongest first. */
export type JobResultReasonCode =
  | 'could_not_do'
  | 'deliverable_missing'
  | 'deliverable_empty'
  | 'check_failed'
  | 'review_blocking'
  | 'deliverable_unchecked'
  | 'evidence_unavailable'
  | 'review_findings'
  | 'agent_unsure'
  | 'nothing_to_check';

export interface JobResultReason {
  code: JobResultReasonCode;
  count: number;
}

/** How the page can show an item; null offers a download only. */
export type JobResultPreview =
  | 'image'
  | 'markdown'
  | 'text'
  | 'pdf'
  | 'html'
  | 'audio'
  | 'video';

export type JobResultCheckStatus = 'passed' | 'failed' | 'not_checked';

/** Something the agent says it checked. */
export interface JobResultCheck {
  title: string;
  status: JobResultCheckStatus;
  detail: string | null;
  evidence_ids: string[];
}

export interface JobResultDeliverable {
  id: string;
  path: string;
  name: string;
  type: 'file' | 'folder' | 'note' | 'pull_request' | 'repository_file';
  status: 'found' | 'empty' | 'missing' | 'not_checked';
  reason: 'in_repository' | 'storage_unavailable' | 'knowledge_note' | 'pull_request' | 'too_large' | null;
  media_type: string | null;
  byte_size: number | null;
  file_count: number | null;
  preview: JobResultPreview | null;
  required: boolean;
}

export interface JobResultEvidence {
  id: string;
  kind: 'screenshot' | 'test_report' | 'change_summary' | 'document' | 'recording' | 'file';
  label: string;
  /** `collected`: the agent left it in `evidence/` without listing it. */
  origin: 'declared' | 'collected';
  status: 'available' | 'unavailable';
  reason: string | null;
  media_type: string | null;
  byte_size: number | null;
  width: number | null;
  height: number | null;
  preview: JobResultPreview | null;
}

export interface JobResultFinding {
  id: string;
  severity: string;
  text: string;
  blocking: boolean;
}

/** The reviewing agent's last word, when one was asked. */
export interface JobResultReview {
  state: 'approved' | 'returned';
  rounds: number;
  open_findings: JobResultFinding[];
}

export interface JobResult {
  job_id: string;
  /** The job's status now. The result is the last one it handed in, so a job
   *  that is working again, failed or cancelled has left it behind. */
  job_status: string;
  recorded_at: string | null;
  revision: string | null;
  verdict: {state: JobResultState; reasons: JobResultReason[]};
  summary: string | null;
  notes: string | null;
  outcome: string | null;
  checks: JobResultCheck[];
  deliverables: JobResultDeliverable[];
  evidence: JobResultEvidence[];
  review: JobResultReview | null;
  citations: {total: number; verified: number} | null;
}
