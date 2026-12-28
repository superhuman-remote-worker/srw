// Package routes lists every server route srw calls, with the token scope
// the server asks for it. A test compares this table with the server's own
// route inventory, so a route that is renamed or re-scoped on the server
// fails in the CLI's tests instead of at a user's terminal.
package routes

// Route is one route srw calls.
type Route struct {
	Method string
	// Path is the route template, as the server's inventory spells it.
	Path string
	// Scope is the token scope the route needs: a scope name, or "any" for
	// a route every scoped token may call.
	Scope string
}

// Reads says that the route changes nothing although its method is POST. A
// lost answer to such a call may be asked for again.
func (r Route) Reads() bool {
	switch r {
	case ManifestValidate, ManifestPreview, ManifestExport, KnowledgeSearch:
		return true
	}
	return false
}

// The routes of the commands built so far.
var (
	AuthMe  = Route{"GET", "/api/auth/me", "any"}
	Version = Route{"GET", "/api/version", "any"}

	ManifestValidate = Route{"POST", "/api/manifests/validate", "jobs:read"}
	ManifestPreview  = Route{"POST", "/api/manifests/preview", "jobs:read"}
	ManifestExport   = Route{"POST", "/api/manifests/export", "jobs:read"}
	ManifestApply    = Route{"POST", "/api/manifests/apply", "resources:write"}

	ResourceList   = Route{"GET", "/api/resources", "jobs:read"}
	ResourceGet    = Route{"GET", "/api/resources/{resource_id}", "jobs:read"}
	ResourceDelete = Route{"DELETE", "/api/resources/{resource_id}", "resources:write"}

	CacheList   = Route{"GET", "/api/workspace-cache", "jobs:read"}
	CacheDelete = Route{"DELETE", "/api/workspace-cache/{artifact_id}", "admin"}

	ExpertList       = Route{"GET", "/api/experts", "jobs:read"}
	ProjectList      = Route{"GET", "/api/projects", "jobs:read"}
	ConnectorCatalog = Route{"GET", "/api/datasources/catalog", "jobs:read"}

	JobList         = Route{"GET", "/api/jobs", "jobs:read"}
	JobCreate       = Route{"POST", "/api/jobs", "jobs:write"}
	JobGet          = Route{"GET", "/api/jobs/{job_id}", "jobs:read"}
	JobDelete       = Route{"DELETE", "/api/jobs/{job_id}", "jobs:write"}
	JobProgress     = Route{"GET", "/api/jobs/{job_id}/progress", "jobs:read"}
	JobTodos        = Route{"GET", "/api/jobs/{job_id}/todos", "jobs:read"}
	JobFrozen       = Route{"GET", "/api/jobs/{job_id}/frozen", "jobs:read"}
	JobReport       = Route{"GET", "/api/jobs/{job_id}/completion-report", "jobs:read"}
	JobAudit        = Route{"GET", "/api/jobs/{job_id}/audit", "jobs:read"}
	JobCancel       = Route{"PUT", "/api/jobs/{job_id}/cancel", "jobs:write"}
	JobPause        = Route{"PUT", "/api/jobs/{job_id}/pause", "jobs:write"}
	JobResume       = Route{"POST", "/api/jobs/{job_id}/resume", "jobs:write"}
	JobApprove      = Route{"POST", "/api/jobs/{job_id}/approve", "jobs:write"}
	JobRepoContents = Route{"GET", "/api/jobs/{job_id}/repo/contents", "jobs:read"}
	JobRepoFile     = Route{"GET", "/api/jobs/{job_id}/repo/file", "jobs:read"}
	JobRunRecord    = Route{"GET", "/api/jobs/{job_id}/run-record", "jobs:read"}

	ScheduledJobList   = Route{"GET", "/api/scheduled-jobs", "jobs:read"}
	ScheduledJobCreate = Route{"POST", "/api/scheduled-jobs", "jobs:write"}
	ScheduledJobGet    = Route{"GET", "/api/scheduled-jobs/{scheduled_id}", "jobs:read"}
	ScheduledJobCancel = Route{"DELETE", "/api/scheduled-jobs/{scheduled_id}", "jobs:write"}

	SessionList      = Route{"GET", "/api/persistent/threads", "chat:read"}
	SessionRunRecord = Route{"GET", "/api/persistent/threads/{thread_id}/run-record", "chat:read"}

	// ProjectRunRecords exports a project's run records; with kind=session
	// the server also asks for chat:read.
	ProjectRunRecords = Route{"GET", "/api/projects/{project_id}/run-records", "jobs:read"}

	KnowledgeBases      = Route{"GET", "/api/knowledge/bases", "knowledge:read"}
	KnowledgeNotes      = Route{"GET", "/api/knowledge/bases/{kb_id}/notes", "knowledge:read"}
	KnowledgeNote       = Route{"GET", "/api/knowledge/bases/{kb_id}/notes/{note_id}", "knowledge:read"}
	KnowledgeVersions   = Route{"GET", "/api/knowledge/bases/{kb_id}/notes/{note_id}/versions", "knowledge:read"}
	KnowledgeDeleted    = Route{"GET", "/api/knowledge/bases/{kb_id}/deleted", "knowledge:read"}
	KnowledgeSearch     = Route{"POST", "/api/knowledge/search", "knowledge:read"}
	KnowledgeCreate     = Route{"POST", "/api/knowledge/bases/{kb_id}/notes", "knowledge:write"}
	KnowledgeChange     = Route{"PATCH", "/api/knowledge/bases/{kb_id}/notes/{note_id}", "knowledge:write"}
	KnowledgeDelete     = Route{"DELETE", "/api/knowledge/bases/{kb_id}/notes/{note_id}", "knowledge:write"}
	KnowledgeRestore    = Route{"POST", "/api/knowledge/bases/{kb_id}/notes/{note_id}/restore", "knowledge:write"}
	KnowledgeFiles      = Route{"GET", "/api/knowledge/bases/{kb_id}/files", "knowledge:read"}
	KnowledgeFile       = Route{"GET", "/api/knowledge/bases/{kb_id}/files/{path:path}", "knowledge:read"}
	KnowledgeUpload     = Route{"PUT", "/api/knowledge/bases/{kb_id}/files/{path:path}", "knowledge:write"}
	KnowledgeMoveFile   = Route{"PATCH", "/api/knowledge/bases/{kb_id}/files/{path:path}", "knowledge:write"}
	KnowledgeDeleteFile = Route{"DELETE", "/api/knowledge/bases/{kb_id}/files/{path:path}", "knowledge:write"}
	KnowledgeBatch      = Route{"POST", "/api/knowledge/bases/{kb_id}/changes", "knowledge:write"}

	OfficerMemoryGet      = Route{"GET", "/api/projects/{project_id}/officers/{name}/memory", "memory:read"}
	OfficerMemoryEdits    = Route{"POST", "/api/projects/{project_id}/officers/{name}/memory/edits", "memory:write"}
	ProjectMemories       = Route{"GET", "/api/projects/{project_id}/memories", "memory:read"}
	ProjectMemoryNew      = Route{"POST", "/api/projects/{project_id}/memories", "memory:write"}
	ProjectMemoryGet      = Route{"GET", "/api/projects/{project_id}/memories/{memory}", "memory:read"}
	ProjectMemoryRename   = Route{"PATCH", "/api/projects/{project_id}/memories/{memory}", "memory:write"}
	ProjectMemoryDelete   = Route{"DELETE", "/api/projects/{project_id}/memories/{memory}", "memory:write"}
	ProjectMemoryEdits    = Route{"POST", "/api/projects/{project_id}/memories/{memory}/edits", "memory:write"}
	ProjectMemoryHistory  = Route{"GET", "/api/projects/{project_id}/memories/{memory}/history", "memory:read"}
	ProjectMemoryVersion  = Route{"GET", "/api/projects/{project_id}/memories/{memory}/history/{commit}", "memory:read"}
	ProjectMemoryRestore  = Route{"POST", "/api/projects/{project_id}/memories/{memory}/restore", "memory:write"}
	MemoryGet             = Route{"GET", "/api/me/memory", "memory:read"}
	MemoryEdits           = Route{"POST", "/api/me/memory/edits", "memory:write"}
	MemoryHistory         = Route{"GET", "/api/me/memory/history", "memory:read"}
	MemoryVersion         = Route{"GET", "/api/me/memory/history/{commit}", "memory:read"}
	MemoryRestore         = Route{"POST", "/api/me/memory/restore", "memory:write"}
	MemoryPause           = Route{"POST", "/api/me/memory/pause", "memory:write"}
	MemoryClear           = Route{"DELETE", "/api/me/memory", "memory:write"}
	ProjectPersonalMemory = Route{"PUT", "/api/projects/{project_id}/personal-memory", "memory:write"}
	MemoryReview          = Route{"POST", "/api/persistent/threads/{thread_id}/memory-review", "memory:write"}
	MemoryReviewStatus    = Route{"GET", "/api/persistent/threads/{thread_id}/memory-review/{request_id}", "memory:read"}

	// Legion is the caller's legion; the server shows sessions only to a
	// token that also has chat:read.
	Legion = Route{"GET", "/api/me/legion", "jobs:read"}
)

// All is every route above.
var All = []Route{
	AuthMe, Version,
	ManifestValidate, ManifestPreview, ManifestExport, ManifestApply,
	ResourceList, ResourceGet, ResourceDelete,
	CacheList, CacheDelete,
	ExpertList, ProjectList, ConnectorCatalog,
	JobList, JobCreate, JobGet, JobDelete, JobProgress, JobTodos, JobFrozen, JobReport, JobAudit,
	JobCancel, JobPause, JobResume, JobApprove, JobRepoContents, JobRepoFile, JobRunRecord,
	ScheduledJobList, ScheduledJobCreate, ScheduledJobGet, ScheduledJobCancel,
	SessionList, SessionRunRecord, ProjectRunRecords,
	KnowledgeBases, KnowledgeNotes, KnowledgeNote, KnowledgeVersions, KnowledgeDeleted, KnowledgeSearch,
	KnowledgeCreate, KnowledgeChange, KnowledgeDelete, KnowledgeRestore, KnowledgeBatch,
	KnowledgeFiles, KnowledgeFile, KnowledgeUpload, KnowledgeMoveFile, KnowledgeDeleteFile,
	OfficerMemoryGet, OfficerMemoryEdits, ProjectMemories, ProjectMemoryNew, ProjectMemoryGet, ProjectMemoryRename,
	ProjectMemoryDelete, ProjectMemoryEdits, ProjectMemoryHistory, ProjectMemoryVersion, ProjectMemoryRestore, MemoryGet, MemoryEdits, MemoryHistory, MemoryVersion, MemoryRestore, MemoryPause, MemoryClear,
	ProjectPersonalMemory, MemoryReview, MemoryReviewStatus,
	Legion,
}
