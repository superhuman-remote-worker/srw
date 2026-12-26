"""The database layer imports without the web framework and the Kubernetes client.

The db-migrations workflow installs only asyncpg, cryptography, httpx,
tenacity and pydantic, then imports the application DB layer for its Canvas
lifecycle checks. A module-level ``from fastapi import ...`` or
``from kubernetes import ...`` anywhere on the path from
``orchestrator.database.postgres`` breaks that job with a
``ModuleNotFoundError`` that the main suite never sees, because the main
suite installs both. This test is that job's import check, run in the main
suite with FastAPI, Starlette and the Kubernetes client blocked.
"""

import subprocess
import sys

# A static edge for scripts/select_affected_tests.py: a change to any module
# the DB layer reaches selects this test. The check itself runs in a fresh
# interpreter below, because this one has them loaded already.
import orchestrator.database.postgres  # noqa: F401
import orchestrator.services.canvas_viewer_database  # noqa: F401

CHECK = """
import importlib
import importlib.abc
import sys

blocked_roots = ("fastapi", "starlette", "kubernetes")


def blocked(name):
    return any(name == root or name.startswith(root + ".") for root in blocked_roots)


class Blocker(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if blocked(fullname):
            raise ModuleNotFoundError("No module named " + repr(fullname), name=fullname)
        return None


sys.meta_path.insert(0, Blocker())
importlib.import_module("orchestrator.database.postgres")
importlib.import_module("orchestrator.services.canvas_viewer_database")
"""


def test_database_layer_imports_without_fastapi_and_kubernetes(tmp_path):
    result = subprocess.run(
        [sys.executable, "-I", "-B", "-c", CHECK],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr
