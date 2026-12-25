"""Files omitted from job commits and from virtual job browsing."""

from fnmatch import fnmatchcase

DEFAULT_WORKSPACE_IGNORES = [
    "*.db",
    "*.log",
    "__pycache__/",
    ".DS_Store",
    "*.pyc",
    ".subagents/",
]
LOOP_JOB_IGNORES = [
    "workspace.md",
    "plan.md",
    "todos.yaml",
    "archive/",
    "tools/",
    "documents/",
    "reference/",
    "skills/",
    "notes/",
    "instructions.md",
    "task_brief.md",
    ".srw_seeded",
    "output/job_frozen.json",
    "output/job_completion.json",
    "repos/",
    ".env",
    "*.key",
    "secrets*",
]


# Usual names of credentials. A virtual job has no commit in which its agent
# chooses the files, so a project viewer would see every one of them.
CREDENTIAL_NAMES = [
    ".env.*",
    "*.pem",
    "*.p12",
    "*.pfx",
    "id_rsa",
    "id_ecdsa",
    "id_ed25519",
    ".netrc",
    ".pgpass",
    ".npmrc",
    ".pypirc",
    ".git-credentials",
    ".aws",
    ".kube",
    ".docker",
]
_EXAMPLES = {".env.example", ".env.sample", ".env.template"}


def virtual_job_file_visible(path: str) -> bool:
    """Apply the commit floor and hide credentials, transport files and
    directory markers."""
    parts = path.split("/")
    if any(part in {".git", ".cache", ".ssh", ".srw", ".keep"} for part in parts):
        return False
    if any(
        fnmatchcase(part, name)
        for part in parts
        if part not in _EXAMPLES
        for name in CREDENTIAL_NAMES
    ):
        return False
    for pattern in DEFAULT_WORKSPACE_IGNORES + LOOP_JOB_IGNORES:
        pattern = pattern.rstrip("/")
        if "/" in pattern:
            if path == pattern or path.startswith(pattern + "/"):
                return False
        elif any(fnmatchcase(part, pattern) for part in parts):
            return False
    return True
