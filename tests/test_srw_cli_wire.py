"""The built ``srw`` binary against the real manifest, identity, version, run
record, knowledge, legion and planned-job routes.

The Go client is written against an API without typed responses, so nothing
but a real request shows when the two drift apart. These cases run the binary
as a subprocess against real routers, the real token resolver, the real scope
table and a real PostgreSQL with the current schema
(``tests/_srw_cli_harness.py``). They assert on what a person or a script
sees: exit codes, tables and messages, not only ``-o json``.
"""

from __future__ import annotations

import base64
import json
import urllib.request
from uuid import uuid4

import pytest
from testcontainers.postgres import PostgresContainer

from tests._srw_cli_harness import Installation, Srw, build_binary, postgres_url

READ = ("jobs:read",)
WRITE = ("jobs:read", "resources:write")


def expert(name: str, **config) -> dict:
    return {
        "apiVersion": "srw/v1alpha1",
        "kind": "Expert",
        "metadata": {"name": name},
        "spec": {"runtime": {"image": "example/custom:1", "config": config}},
    }


JOB = {
    "apiVersion": "srw/v1alpha1",
    "kind": "Job",
    "metadata": {"name": "assignment"},
    "spec": {
        "task": {"text": "Do the work"},
        "execution": {"expert": {"ref": {"name": "reviewer"}}},
    },
}
PROJECT = {
    "apiVersion": "srw/v1alpha1",
    "kind": "Project",
    "metadata": {"name": "team"},
    "spec": {"resources": {}},
}


@pytest.fixture(scope="module")
def installation():
    with PostgresContainer("pgvector/pgvector:pg15") as container:
        running = Installation(postgres_url(container)).start()
        yield running
        running.stop()


@pytest.fixture(scope="module")
def binary(tmp_path_factory):
    return build_binary(tmp_path_factory.mktemp("srw-bin"))


@pytest.fixture
def srw(binary, installation, tmp_path):
    return Srw(binary, installation, tmp_path)


@pytest.fixture
def user(installation):
    return installation.user()


def test_no_cli_source_file_is_ignored_by_git():
    """The binary below is built from the working directory, so a source file
    that ``.gitignore`` hides still compiles here and is missing from every
    clean checkout. It happened: a package named ``target`` was ignored by the
    repository-wide ``target/`` rule."""
    import subprocess

    from tests._srw_cli_harness import REPO_ROOT

    listed = subprocess.run(
        ["git", "ls-files", "--others", "--ignored", "--exclude-standard", "--", "cli"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    if listed.returncode != 0:
        pytest.skip("not a git checkout")
    hidden = [
        path
        for path in listed.stdout.splitlines()
        if path.endswith((".go", "go.mod", "go.sum"))
    ]
    assert not hidden, (
        "git ignores these Go files; rename the directory or the file: "
        + ", ".join(hidden)
    )


def write(tmp_path, name: str, document) -> str:
    path = tmp_path / name
    text = document if isinstance(document, str) else json.dumps(document)
    path.write_text(text)
    return str(path)


def test_whoami_and_version_read_the_real_routes(srw, installation, user):
    token = installation.token(user, *WRITE, name="pipeline")
    who = srw(token, "whoami")
    assert who.code == 0, who.err
    assert "Wire test user" in who.out
    assert "Token name:  pipeline" in who.out
    assert "Scopes:      jobs:read, resources:write" in who.out
    assert "Admin:       no (this token has no admin scope)" in who.out
    assert "Context:     none" in who.out
    version = srw(token, "version")
    assert version.code == 0, version.err
    assert "manifest API srw/v1alpha1" in version.out


def test_a_token_that_is_not_known_exits_3(srw):
    result = srw("ak_" + "0" * 40, "whoami")
    assert result.code == 3
    assert "the token is unknown, revoked or expired" in result.err


def test_validate_names_the_file_of_an_error(srw, installation, user, tmp_path):
    token = installation.token(user, *READ)
    good = write(tmp_path, "a.json", expert("alpha"))
    bad = write(tmp_path, "b.yaml", "kind: Expert\nkind: Twice\n")
    ok = srw(token, "validate", "-f", good)
    assert ok.code == 0, ok.err
    assert json.loads(ok.out)["documents"] == [{"kind": "Expert", "name": "alpha"}]

    both = srw(token, "validate", "-f", good, "-f", bad)
    assert both.code == 1
    assert json.loads(both.err) == {
        "error": {
            "code": "DuplicateKey",
            "file": bad,
            "document": 1,
            "message": "Duplicate object key.",
            "path": "/",
            "status": 422,
        }
    }
    # One file: the server names no source, the client knows the file.
    alone = srw(token, "validate", "-f", bad)
    assert json.loads(alone.err)["error"]["file"] == bad

    # Mixed YAML and JSON, and a directory, are one bundle.
    yaml_file = write(
        tmp_path,
        "c.yaml",
        "apiVersion: srw/v1alpha1\nkind: Expert\nmetadata:\n  name: gamma\n"
        "spec:\n  runtime:\n    image: example/custom:1\n",
    )
    mixed = srw(token, "validate", "-f", good, "-f", yaml_file, "-o", "name")
    assert mixed.code == 0, mixed.err
    assert mixed.out == "expert/alpha\nexpert/gamma\n"


def test_a_voice_by_its_name(srw, installation, user, tmp_path):
    """A voice (an expert with ``driver: live``) is left out of the experts a job
    can run on. The client still lists, exports and deletes it by the name it was
    applied under (browser_live_talk.md §4.11)."""
    reader = installation.token(user, *READ)
    writer = installation.token(user, *WRITE)
    installation.run(
        installation.db.create_model(
            provider_kind="system",
            provider_ref="openai",
            model_id="gpt-live-1",
            display_label="GPT-Live",
            capabilities=["live_voice"],
            family="default",
            enabled=True,
        )
    )
    live = {"engine": {"model": "gpt-live-1"}, "prompt": "Speak calmly 4T1."}
    document = expert("evening")
    document["spec"]["runtime"] = {
        "adapter": "srw/v1",
        "config": {"config": {"driver": "live", "live": live}},
    }
    applied = srw(writer, "apply", "-f", write(tmp_path, "voice.json", document))
    assert applied.code == 0, applied.err

    listed = srw(reader, "get", "experts", "--no-headers")
    assert listed.code == 0, listed.err
    [line] = [row for row in listed.out.splitlines() if row.startswith("evening ")]
    assert line.split()[:3] == ["evening", "voice", "user"]

    exported = srw(reader, "export", "expert", "evening")
    assert exported.code == 0, exported.err
    assert "driver: live" in exported.out and "Speak calmly 4T1." in exported.out
    again = srw(writer, "apply", "-f", "-", stdin=exported.out)
    assert again.code == 0, again.err
    assert "Expert/evening unchanged (version 1)" in again.err

    document["spec"]["runtime"]["config"]["config"]["live"]["facts"] = "Pool: 9"
    refused = srw(writer, "apply", "-f", write(tmp_path, "facts.json", document))
    assert refused.code != 0 and "live.facts" in refused.err

    deleted = srw(writer, "delete", "expert", "evening", "--yes")
    assert deleted.code == 0, deleted.err
    assert srw(reader, "export", "expert", "evening").code == 4


def test_apply_get_export_and_delete_round_trip(srw, installation, user, tmp_path):
    reader = installation.token(user, *READ)
    writer = installation.token(user, *WRITE)
    path = write(tmp_path, "reviewer.json", expert("reviewer", customTool=None))

    # A reader may preview and may not apply.
    preview = srw(reader, "preview", "-f", path, "--account")
    assert preview.code == 0, preview.err
    assert json.loads(preview.out)["planRevision"].startswith("sha256:")
    refused = srw(reader, "apply", "-f", path)
    assert refused.code == 3
    error = json.loads(refused.err)["error"]
    assert error["message"] == "Insufficient token scope: requires resources:write"
    assert "also has `resources:write`" in error["hint"]

    applied = srw(writer, "apply", "-f", path)
    assert applied.code == 0, applied.err
    resource = json.loads(applied.out)["resources"][0]
    uid = resource["uid"]
    assert (resource["changed"], resource["resourceVersion"]) == (True, 1)
    assert "Expert/reviewer changed (version 1)" in applied.err

    # Applying an edited file again needs no version from the user: the
    # client takes it from its own preview.
    edited = write(tmp_path, "reviewer.json", expert("reviewer", customTool=1))
    again = srw(writer, "apply", "-f", edited)
    assert again.code == 0, again.err
    assert "Expert/reviewer changed (version 2)" in again.err
    same = srw(writer, "apply", "-f", edited, "-o", "name")
    assert same.code == 0 and same.out == f"expert/{uid}\n"
    assert "Expert/reviewer unchanged (version 2)" in same.err

    one = srw(reader, "get", uid)
    assert one.code == 0, one.err
    view = json.loads(one.out)
    assert view["resourceVersion"] == 2 and view["redacted"] is False

    listed = srw(reader, "get", "--kind", "Expert")
    assert listed.code == 0, listed.err
    answer = json.loads(listed.out)
    assert [r["uid"] for r in answer["resources"]] == [uid]
    assert answer["truncated"] is False
    assert srw(reader, "get", "--kind", "Nope").code == 2

    exported = srw(reader, "export", uid)
    assert exported.code == 0, exported.err
    assert "kind: Expert" in exported.out and "name: reviewer" in exported.out
    # What was exported can be applied again and changes nothing.
    round_trip = srw(writer, "apply", "-f", "-", stdin=exported.out)
    assert round_trip.code == 0, round_trip.err
    assert "Expert/reviewer unchanged (version 2)" in round_trip.err

    stale = srw(writer, "delete", uid, "--expected-version", "1")
    assert stale.code == 5, stale.err
    assert srw(reader, "delete", uid, "--expected-version", "2").code == 3
    # Without a terminal a delete needs --yes or the version.
    assert srw(writer, "delete", uid).code == 2
    deleted = srw(writer, "delete", uid, "--yes")
    assert deleted.code == 0, deleted.err
    assert json.loads(deleted.out) == {"deleted": True, "uid": uid}
    assert srw(reader, "get", uid).code == 4


def test_an_apply_that_lost_a_race_exits_5(srw, installation, user, tmp_path):
    writer = installation.token(user, *WRITE)
    path = write(tmp_path, "racer.json", expert("racer"))
    first = srw(writer, "apply", "-f", path)
    assert first.code == 0, first.err
    plan = write(tmp_path, "plan.json", srw(writer, "preview", "-f", path).out)
    # Someone else changes the resource after the plan was reviewed.
    assert (
        srw(
            writer, "apply", "-f", write(tmp_path, "racer2.json", expert("racer", x=1))
        ).code
        == 0
    )
    late = srw(writer, "apply", "-f", path, "--plan", plan)
    assert late.code == 5, late.err


def test_a_job_and_a_project_need_their_own_scope(srw, installation, user, tmp_path):
    writer = installation.token(user, *WRITE)
    job = write(tmp_path, "job.json", [expert("reviewer"), JOB])
    refused = srw(writer, "apply", "-f", job)
    assert refused.code == 3
    assert (
        json.loads(refused.err)["error"]["message"]
        == "Insufficient token scope: requires jobs:write"
    )
    project = write(tmp_path, "project.json", PROJECT)
    refused = srw(writer, "apply", "-f", project)
    assert refused.code == 3
    assert (
        json.loads(refused.err)["error"]["message"]
        == "Insufficient token scope: requires projects:write"
    )
    # Each refusal left a security event, and nothing was stored.
    events = installation.run(
        installation.db.fetch(
            "SELECT detail FROM security_events WHERE user_id=$1::uuid "
            "AND event_type='token_scope_denied' ORDER BY created_at",
            user,
        )
    )
    assert [e["detail"].split(" (")[0] for e in events] == [
        "Insufficient token scope: requires jobs:write",
        "Insufficient token scope: requires projects:write",
    ]
    assert json.loads(srw(writer, "get").out)["resources"] == []
    # With the scope the check passes. This harness has no job admission, so
    # the apply then stops at the server's own 503, not at a 403.
    with_jobs = installation.token(user, *WRITE, "jobs:write")
    admitted = srw(with_jobs, "apply", "-f", job)
    assert admitted.code == 1
    assert "admission is unavailable" in admitted.err


def test_the_shared_catalog_stays_with_admins(srw, installation, user, tmp_path):
    writer = installation.token(user, *WRITE)
    path = write(tmp_path, "shared.json", expert("shared-one"))
    refused = srw(writer, "apply", "-f", path, "--catalog")
    assert refused.code == 3, refused.err
    admin = installation.user(admin=True, name="Wire admin")
    # An admin's token without the admin scope arrives without the admin flag.
    scoped = installation.token(admin, *WRITE)
    assert srw(scoped, "apply", "-f", path, "--catalog").code == 3
    full = installation.token(admin, "admin")
    applied = srw(full, "apply", "-f", path, "--catalog")
    assert applied.code == 0, applied.err


def test_api_reaches_any_route_and_exits_by_status(srw, installation, user):
    token = installation.token(user, *READ)
    schema = srw(token, "api", "/api/manifests/schema")
    assert schema.code == 0 and '"srw/v1alpha1"' in schema.out
    missing = srw(token, "api", "/api/resources/00000000-0000-0000-0000-000000000009")
    assert missing.code == 4
    assert "Resource does not exist." in missing.out


# --- Run records -------------------------------------------------------------

#: A task of more than 1 KiB: a record names it by hash and lists it in texts.
LONG_TASK = (
    "Summarise the field notes \u201egenau\u201c and keep every citation.\n" * 30
)
#: Where a record's bytes start in a served document.
RECORD_START = len(b'{"digest":"sha256:') + 64 + len(b'","record":')


def project_with_jobs(installation, user: str, count: int) -> tuple[str, list[str]]:
    """A project the user owns with ``count`` finished jobs, oldest first."""

    async def seed():
        db = installation.db
        project = await db.fetchval(
            "INSERT INTO projects (name) VALUES ($1) RETURNING id",
            f"thesis-{uuid4().hex[:6]}",
        )
        await db.execute(
            "INSERT INTO project_members (project_id, user_id, role) "
            "VALUES ($1, $2::uuid, 'owner')",
            project,
            user,
        )
        jobs = []
        for minutes in range(count, 0, -1):
            jobs.append(
                str(
                    await db.fetchval(
                        "INSERT INTO jobs (description, status, user_id, project_id, "
                        "created_at, config_name) VALUES ($1, 'completed', $2::uuid, "
                        "$3, now() - make_interval(mins => $4), 'worker_base') "
                        "RETURNING id",
                        LONG_TASK,
                        user,
                        project,
                        minutes,
                    )
                )
            )
        return str(project), jobs

    return installation.run(seed())


def served(installation, token: str, path: str):
    """The API's own bytes for a route, read without the CLI."""
    request = urllib.request.Request(
        installation.url + path, headers={"Authorization": f"Bearer {token}"}
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        return response.read(), response.headers


def test_record_writes_the_bytes_the_api_serves(srw, installation, user, tmp_path):
    token = installation.token(user, *READ)
    _project, (job,) = project_with_jobs(installation, user, 1)
    body, headers = served(installation, token, f"/api/jobs/{job}/run-record")
    document = json.loads(body)
    assert headers.get("ETag") == f'"{document["digest"]}"'
    # The task went into texts, so the record names a text by its hash.
    assert document["texts"]

    target = tmp_path / "run-record.json"
    written = srw(token, "record", f"job/{job}", "--file", str(target))
    assert written.code == 0, written.err
    assert target.read_bytes() == body
    printed = srw(token, "record", job)
    assert printed.code == 0, printed.err
    assert printed.out == body.decode("utf-8")

    missing = srw(token, "record", f"job/{uuid4()}")
    assert missing.code == 4, missing.err
    assert "not found" in missing.err


def test_record_exports_a_project(srw, installation, user, tmp_path):
    token = installation.token(user, *READ)
    project, jobs = project_with_jobs(installation, user, 2)
    directory = tmp_path / "export"
    exported = srw(token, "record", "--project", project, "--dir", str(directory))
    assert exported.code == 0, exported.err
    assert "Exported 2 run records" in exported.err

    # Each line holds the digest and the record bytes of the single download.
    singles = [
        served(installation, token, f"/api/jobs/{job}/run-record")[0] for job in jobs
    ]
    digests = [json.loads(body)["digest"] for body in singles]
    lines = (directory / "records.ndjson").read_bytes().splitlines()
    assert lines == [
        b'{"digest":"'
        + digest.encode("ascii")
        + b'","record":'
        + body[RECORD_START : body.rindex(b',"texts":')]
        + b"}"
        for digest, body in zip(digests, singles)
    ]
    assert (directory / "SHA256SUMS").read_text() == "".join(
        f"{job}  {digest}\n" for job, digest in zip(jobs, digests)
    )
    texts = {}
    for body in singles:
        texts.update(json.loads(body)["texts"])
    # Both jobs share their task: it is written once.
    assert sorted(path.name for path in (directory / "texts").iterdir()) == sorted(
        key.removeprefix("sha256:") for key in texts
    )
    for key, text in texts.items():
        name = key.removeprefix("sha256:")
        assert (directory / "texts" / name).read_bytes() == text.encode("utf-8")
    cursor = json.loads((directory / "cursor").read_text())
    assert cursor["complete"] is True and cursor["records"] == 2
    assert cursor["project"] == project and cursor["kind"] == "job"

    again = srw(token, "record", "--project", project, "--dir", str(directory))
    assert again.code == 0, again.err
    assert "is complete: 2 run records" in again.err


# --- The legion --------------------------------------------------------------


def legion_scene(installation, user: str) -> dict[str, str]:
    """A project the user owns with a working and a queued job on a catalogue
    model with the admin's own colour, and a queued job in no project."""

    async def seed():
        db = installation.db
        suffix = uuid4().hex[:6]
        model = f"wire-model-{suffix}"
        await db.execute(
            "INSERT INTO models (provider_kind, provider_ref, model_id, "
            "display_label, capabilities, family, color) VALUES ('system', "
            "'openrouter', $1, 'Wire Model', ARRAY['chat'], 'default', '#3b82f6')",
            model,
        )
        name = f"legion-{suffix}"
        project = await db.fetchval(
            "INSERT INTO projects (name) VALUES ($1) RETURNING id", name
        )
        await db.execute(
            "INSERT INTO project_members (project_id, user_id, role) "
            "VALUES ($1, $2::uuid, 'owner')",
            project,
            user,
        )
        scene = {"project": str(project), "name": name, "model": model}
        for key, status, project_id in (
            ("working", "processing", project),
            ("queued", "created", project),
            ("loose", "created", None),
        ):
            scene[key] = str(
                await db.fetchval(
                    "INSERT INTO jobs (description, status, user_id, project_id, "
                    "config_name, resolved_config) VALUES ($1, $2, $3::uuid, $4, "
                    "'worker_base', $5::jsonb) RETURNING id",
                    f"Legion {key}",
                    status,
                    user,
                    project_id,
                    json.dumps({"agent": {"llm": {"model": model}}}),
                )
            )
        return scene

    return installation.run(seed())


def legion_unit_ids(document: dict) -> set[str]:
    return {unit["id"] for frame in document["centuries"] for unit in frame["units"]}


def test_legion_draws_the_real_read(srw, installation, user):
    token = installation.token(user, *READ)
    scene = legion_scene(installation, user)

    # -o json is the read the API serves (generated_at is the clock's).
    printed = srw(token, "legion", "-o", "json")
    assert printed.code == 0, printed.err
    document = json.loads(printed.out)
    body, _headers = served(installation, token, "/api/me/legion")
    expected = json.loads(body)
    assert {**document, "generated_at": None} == {**expected, "generated_at": None}
    assert document["view"] == "mine"
    assert legion_unit_ids(document) == {
        scene["working"],
        scene["queued"],
        scene["loose"],
    }
    assert document["models"][scene["model"]]["color"]["custom"] == "#3b82f6"

    # The grid in a pipe: letters, the legend under it, the frames by name
    # and "No project" last. The working job is ringed: upper case.
    grid = srw(token, "legion")
    assert grid.code == 0, grid.err
    assert "\x1b[" not in grid.out
    lines = grid.out.splitlines()
    assert lines[lines.index(scene["name"]) + 1] == "A a"
    assert lines[lines.index("No project") + 1] == "a"
    assert "a Wire Model" in grid.out
    assert "Upper case: working, or waiting for you" in grid.out
    assert lines[lines.index("Units by state") + 2].split() == ["working", "1"]

    # The route needs jobs:read.
    refused = srw(installation.token(user, "memory:read"), "legion")
    assert refused.code == 3
    assert "requires jobs:read" in refused.err


def test_legion_mine_narrows_an_admin_to_a_members_view(srw, installation, user):
    scene = legion_scene(installation, user)
    admin = installation.token(
        installation.user(admin=True, name="Legion admin"), "admin"
    )
    everyone = srw(admin, "legion", "-o", "json")
    assert everyone.code == 0, everyone.err
    document = json.loads(everyone.out)
    assert document["view"] == "all"
    assert scene["working"] in legion_unit_ids(document)

    mine = srw(admin, "legion", "--mine", "-o", "json")
    assert mine.code == 0, mine.err
    document = json.loads(mine.out)
    assert document["view"] == "mine"
    assert scene["working"] not in legion_unit_ids(document)


def test_officer_manifest_round_trip(srw, installation, tmp_path):
    admin = installation.user(admin=True, name="Officers")
    token = installation.token(admin, "admin")
    scoped = installation.token(admin, *WRITE, "projects:write")
    project = {
        **PROJECT,
        "spec": {"resources": {}, "officers": {"assistant": {"state": "Held"}}},
    }
    path = write(tmp_path, "officers.json", project)
    assert srw(scoped, "apply", "-f", path).code == 3
    applied = srw(token, "apply", "-f", path)
    assert applied.code == 0, applied.err
    uid = json.loads(applied.out)["resources"][0]["uid"]
    exported = srw(token, "export", uid)
    assert exported.code == 0, exported.err
    assert "assistant:" in exported.out and "state: Held" in exported.out
    again = srw(token, "apply", "-f", "-", stdin=exported.out)
    assert again.code == 0, again.err
    assert not json.loads(again.out)["resources"][0]["changed"]
    assert (
        installation.run(
            installation.db.fetchval(
                "SELECT count(*) FROM automations WHERE officer='assistant' AND NOT enabled"
            )
        )
        == 2
    )


def test_officer_memory_wire_uses_its_own_scope_and_shared_file(
    srw, installation, tmp_path, monkeypatch
):
    from types import SimpleNamespace
    from uuid import uuid4
    from unittest.mock import AsyncMock
    from orchestrator.services import kb_reindex

    ref = SimpleNamespace(
        role="knowledge",
        forge="gitea",
        is_managed=True,
        repository_id=str(uuid4()),
        name="test-vault",
        branch="main",
    )
    monkeypatch.setattr(kb_reindex, "resolve_kb_repo", AsyncMock(return_value=ref))
    user = installation.user(admin=True, name="Memory owner")
    project = {
        **PROJECT,
        "metadata": {"name": "officer-memory"},
        "spec": {"resources": {}, "officers": {"mailbox": {"state": "Held"}}},
    }
    applied = srw(
        installation.token(user, "admin"),
        "apply",
        "-f",
        write(tmp_path, "memory.json", project),
    )
    assert applied.code == 0, applied.err
    pid = installation.run(
        installation.db.fetchval(
            "SELECT project_id FROM automations WHERE officer='mailbox'"
        )
    )
    target = f"{pid}/mailbox"
    reader = installation.token(user, "memory:read")
    writer = installation.token(user, "memory:write")
    assert srw(reader, "memory", "add", "Check invoices", "--officer", target).code == 3
    saved = srw(writer, "memory", "add", "Check invoices", "--officer", target)
    assert saved.code == 0, saved.err
    note = srw(reader, "memory", "list", "--officer", target)
    assert note.code == 0 and "Check invoices" in note.out, note.err

    # The officer's memory is one of the project's, and here is another.
    named = srw(reader, "memory", "names", str(pid))
    assert "mailbox" in named.out and "officer mailbox" in named.out, named.err
    anna = f"{pid}/Anna the second"
    assert srw(reader, "memory", "new", anna).code == 3
    made = srw(writer, "memory", "new", anna, "--copy-of", "mailbox")
    assert made.code == 0, made.err
    added = srw(
        writer, "memory", "add", "Water the plants", "--section", "open", "--of", anna
    )
    assert added.code == 0, added.err
    hers = srw(reader, "memory", "list", "--of", anna)
    assert "Check invoices" in hers.out and "## Open work" in hers.out, hers.err
    assert "plants" not in srw(reader, "memory", "list", "--officer", target).out
    history = srw(reader, "memory", "history", "--of", anna, "-o", "json")
    entries = json.loads(history.out)["entries"]
    assert len(entries) == 2, history.err
    back = srw(writer, "memory", "restore", entries[-1]["commit"], "--of", anna)
    assert back.code == 0 and "plants" not in back.out, back.err
    assert srw(writer, "memory", "rename", anna, "Ben").code == 0
    busy = srw(writer, "memory", "delete", target, "--yes")
    assert busy.code != 0 and "mailbox" in busy.err
    gone = srw(writer, "memory", "delete", f"{pid}/Ben", "--yes")
    assert gone.code == 0, gone.err
    assert "Ben" not in srw(reader, "memory", "names", str(pid)).out


@pytest.fixture
def knowledge(installation, user):
    """A project's notes and a connected knowledge base, both of ``user``."""
    from orchestrator.services.kb_reindex import index_single_note, reindex_kb
    from shared.runtime.services.knowledge_store import KnowledgeStore

    store = KnowledgeStore(db=installation.vector, embedding_service=None)
    vault = f"vault-{uuid4().hex[:8]}"
    installation.forge.add_repo(vault)
    for path, text in (
        ("knowledge/shopping.md", SHOPPING),
        (
            "knowledge/party.md",
            "---\ntype: plan\n---\n# Party\n\nMilk.\n![Receipt](milk.png)\n",
        ),
        ("knowledge/milk.png", "photo"),
    ):
        installation.forge.write_outside(vault, path, text)

    async def seed():
        project = await installation.db.fetchval(
            "INSERT INTO projects(name) VALUES('Home') RETURNING id"
        )
        await installation.db.execute(
            "INSERT INTO project_members(project_id,user_id,role) "
            "VALUES($1,$2::uuid,'editor')",
            project,
            user,
        )
        await installation.db.execute(
            "INSERT INTO project_repositories"
            "(project_id,name,repo_url,branch,role,is_managed) "
            "VALUES($1,$2,'','main','knowledge',true)",
            project,
            vault,
        )
        connector = await installation.db.fetchval(
            "INSERT INTO datasources(name,type,connection_url,created_by) "
            "VALUES('Handbook','kb','https://example.test/x.git',$1::uuid) RETURNING id",
            user,
        )
        done = await reindex_kb(
            gitea_client=installation.forge,
            store=store,
            embedding_service=None,
            kb_id=project,
            repo_name=vault,
        )
        assert done["upserted"] == 2
        await index_single_note(
            store=store,
            kb_id=connector,
            path="guide.md",
            text="# Guide\n\nWhere the milk is.\n",
            blob_sha=uuid4().hex,
            embedding_stamp=None,
        )
        return str(project), str(connector)

    return installation.run(seed())


SHOPPING = (
    "---\ntype: plan\ntags: [family]\ndue: 2027-01-02\n---\n"
    "# Shopping\n\n- [ ] Milk\n- [x] Bread\n"
)


def test_knowledge_bases_are_listed_read_and_searched(
    srw, installation, user, knowledge
):
    project, connector = knowledge
    token = installation.token(user, "knowledge:read")
    listed = srw(token, "kb", "list")
    assert listed.code == 0, listed.err
    rows = [line.split() for line in listed.out.splitlines()]
    assert rows[1] == ["Home", "project", "editor", "2", "ready", project]
    assert rows[2] == ["Handbook", "connected", "owner", "1", "pending", connector]

    notes = srw(token, "kb", "list", "Home", "--property", "due<=2027-02-01")
    assert notes.code == 0, notes.err
    assert [line.split()[0] for line in notes.out.splitlines()] == ["NOTE", "shopping"]
    text = srw(token, "kb", "get", "Home", "shopping")
    assert text.out == "# Shopping\n\n- [ ] Milk\n- [x] Bread\n"
    missing = srw(token, "kb", "get", "Home", "nothing")
    assert missing.code == 4 and "no note 'nothing'" in missing.err

    found = srw(token, "kb", "search", "milk")
    assert found.code == 0, found.err
    assert "no embedding model" in found.err
    assert {w for w in ("shopping", "party", "guide") if w in found.out} == {
        "shopping",
        "party",
        "guide",
    }
    lines = srw(token, "kb", "search", "[ ] milk", "--mode", "exact", "--kb", "Home")
    assert lines.out == "shopping:8: - [ ] Milk\n"


def test_knowledge_search_files(srw, installation, user, knowledge):
    project, _ = knowledge
    token = installation.token(user, f"knowledge:read:{project}")
    found = srw(token, "kb", "search", "receipts", "--kind", "file")
    assert found.code == 0 and not found.err
    assert (
        found.out
        == 'Files:\n  knowledge/milk.png — "Receipt" (5 bytes), shown in party\n'
    )
    mixed = srw(token, "kb", "search", "milk", "--mode", "words")
    assert mixed.code == 0 and mixed.out.endswith(found.out)
    names = srw(token, "kb", "search", "milk", "--mode", "words", "-o", "name")
    assert names.out.splitlines()[-1] == "file/knowledge/milk.png"
    notes = srw(token, "kb", "search", "milk", "--kind", "note", "-o", "json")
    answer = json.loads(notes.out)
    assert answer["files"] == []
    assert answer["files_notice"] is None and answer["pending_files"] == 0


def test_a_token_for_one_knowledge_base_opens_no_other(
    srw, installation, user, knowledge
):
    project, connector = knowledge
    token = installation.token(user, f"knowledge:read:{project}")
    listed = srw(token, "kb", "list", "-o", "name")
    assert listed.out == f"kb/{project}\n"
    assert srw(token, "kb", "get", project, "shopping").code == 0
    assert "guide" not in srw(token, "kb", "search", "milk").out
    refused = srw(token, "kb", "list", connector)
    assert refused.code == 3 and "limited to other knowledge bases" in refused.err
    assert srw(token, "legion").code == 3


def test_notes_are_created_changed_and_deleted(srw, installation, user, knowledge):
    project, connector = knowledge
    token = installation.token(user, f"knowledge:write:{project}")

    made = srw(
        token,
        "kb",
        "create",
        "Home",
        "Summer party",
        "-f",
        "-",
        "--type",
        "plan",
        "--set",
        "due=2027-06-12",
        "--tag",
        "family",
        stdin="Bring a cake.\n",
    )
    assert made.code == 0, made.err
    assert made.out == "note/summer-party created (knowledge/summer-party.md)\n"
    again = srw(token, "kb", "create", "Home", "Summer party")
    assert again.code == 5 and "already" in again.err

    edited = srw(
        token,
        "kb",
        "edit",
        "Home",
        "shopping",
        "--old",
        "- [ ] Milk",
        "--new",
        "- [x] Milk",
        "--line",
        "--append",
        "- [ ] Soap",
        "--set",
        "due=",
    )
    assert edited.code == 0, edited.err
    note = json.loads(srw(token, "kb", "get", "Home", "shopping", "-o", "json").out)
    assert note["body"] == "# Shopping\n\n- [x] Milk\n- [x] Bread\n- [ ] Soap\n"
    assert "due" not in note["properties"]
    stale = srw(
        token,
        "kb",
        "edit",
        "Home",
        "shopping",
        "-f",
        "-",
        "--version",
        "0" * 40,
        stdin="New",
    )
    assert stale.code == 5 and "Somebody changed this" in stale.err

    gone = srw(token, "kb", "rm", "Home", "note/shopping", "--yes")
    assert gone.code == 0, gone.err
    assert srw(token, "kb", "get", "Home", "shopping").code == 4
    # A connected knowledge base can only be read, and another needs its scope.
    assert srw(token, "kb", "create", connector, "x").code == 3
    reader = installation.token(user, "knowledge:read")
    refused = srw(reader, "kb", "create", "Home", "x")
    assert refused.code == 3 and "knowledge:write" in refused.err


def test_knowledge_picture_round_trip(srw, installation, user, knowledge, tmp_path):
    project, _ = knowledge
    token = installation.token(user, f"knowledge:write:{project}")
    reader = installation.token(user, f"knowledge:read:{project}")
    picture = tmp_path / "bowl.png"
    picture.write_bytes(
        base64.b64decode(
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk"
            "+A8AAQUBAScY42YAAAAASUVORK5CYII="
        )
    )
    old, new = "knowledge/bowl.png", "knowledge/pictures/bowl.png"
    upload = ("kb", "upload", project, str(picture), "--json")
    made = srw(token, *upload)
    assert made.code == 0, made.err
    stored = json.loads(made.out)
    assert stored["kind"] == "file" and stored["path"] == old
    assert stored["size"] == picture.stat().st_size
    version = stored["version"]
    duplicate = srw(token, *upload)
    assert duplicate.code == 0 and json.loads(duplicate.out)["already_applied"]
    picture.write_bytes(picture.read_bytes() + b"changed")
    taken = srw(token, *upload)
    assert taken.code == 5 and json.loads(taken.err)["error"]["status"] == 412
    picture.write_bytes(picture.read_bytes().removesuffix(b"changed"))
    again = srw(token, *upload, "--version", version)
    assert again.code == 0 and json.loads(again.out)["already_applied"]
    listed = srw(reader, "kb", "files", project, "knowledge/bowl", "-o", "json")
    assert listed.code == 0, listed.err
    [entry] = json.loads(listed.out)["items"]
    assert entry["path"] == old and entry["version"] == version

    copy = tmp_path / "copy.png"
    download = ("kb", "download", project, old, "-o", str(copy))
    fetched = srw(reader, *download)
    assert fetched.code == 0, fetched.err
    assert copy.read_bytes() == picture.read_bytes()
    assert srw(reader, *download).code != 0

    linked = srw(token, "kb", "edit", project, "party", "--append", "![Bowl](bowl.png)")
    assert linked.code == 0, linked.err
    move = ("kb", "mv", project, old, "pictures/", "--json")
    assert srw(token, *move, "--version", "0" * 40).code == 5
    moved = srw(token, *move, "--version", version)
    assert moved.code == 0, moved.err
    result = json.loads(moved.out)
    assert result["path"] == new and result["moved_from"] == old
    assert [link["id"] for link in result["links_updated"]] == ["party"]
    assert (
        "![Bowl](pictures/bowl.png)" in srw(reader, "kb", "get", project, "party").out
    )

    delete = ("kb", "rm", project, new, "--version", version, "--yes", "--json")
    assert srw(reader, *delete).code == 3
    gone = srw(token, *delete)
    assert gone.code == 0, gone.err
    deleted = json.loads(gone.out)
    assert deleted["deleted"] and deleted["previous_version"] == version
    fetch = ("kb", "download", project, new, "-o", str(copy), "--force")
    assert srw(reader, *fetch).code == 4
    copy.write_bytes(b"other")
    past = srw(reader, *fetch, "--commit", deleted["previous_commit"])
    assert past.code == 0, past.err
    assert copy.read_bytes() == picture.read_bytes()


def test_knowledge_move_keeps_the_id_and_updates_links(
    srw, installation, user, knowledge
):
    project, _ = knowledge
    token = installation.token(user, f"knowledge:write:{project}")
    link = srw(
        token,
        "kb",
        "edit",
        project,
        "party",
        "--append",
        "[[shopping]] [list](shopping.md)",
    )
    assert link.code == 0, link.err
    before = json.loads(srw(token, "kb", "get", project, "shopping", "-o", "json").out)
    move = ("kb", "mv", "Home", "note/shopping", "lists/groceries")
    assert srw(token, *move, "--version", "0" * 40).code == 5
    moved = srw(token, *move, "--version", before["version"], "--message", "Sort lists")
    assert moved.code == 0, moved.err
    assert (
        moved.out
        == "note/shopping now at knowledge/lists/groceries.md, links updated in 1 file\n"
    )
    assert srw(token, "kb", "get", project, "shopping").out == before["body"]
    party = srw(token, "kb", "get", project, "party").out
    assert "[[groceries]] [list](lists/groceries.md)" in party
    history = srw(token, "kb", "history", project, "shopping", "--limit", "1")
    assert "moved" in history.out and "knowledge/shopping.md" in history.out

    again = srw(
        token, "kb", "mv", project, "shopping", "party/", "--no-links", "-o", "json"
    )
    assert again.code == 0, again.err
    note = json.loads(again.out)
    assert note["id"] == "shopping" and note["path"] == "knowledge/party/groceries.md"
    assert note["moved_from"] == "knowledge/lists/groceries.md"
    assert note["links_updated"] == []
    assert srw(token, "kb", "get", project, "party").out == party

    dotted = srw(token, "kb", "mv", project, "shopping", "test.v2", "-o", "json")
    assert dotted.code == 0, dotted.err
    assert json.loads(dotted.out)["path"] == "knowledge/test.v2.md"


@pytest.mark.parametrize("batch", [False, True])
def test_knowledge_append_survives_a_lost_commit_reply(
    srw, installation, user, knowledge, monkeypatch, batch
):
    """Git accepts the change but cannot confirm it until the second request."""
    project, _ = knowledge
    token = installation.token(user, f"knowledge:write:{project}")
    forge = installation.forge
    commits = forge.get_commits
    before = len(forge.commit_calls)

    async def miss_first_lookup(*args, **kwargs):
        if len(forge.commit_calls) > before:
            monkeypatch.setattr(forge, "get_commits", commits)
            return None
        return await commits(*args, **kwargs)

    monkeypatch.setattr(forge, "get_commits", miss_first_lookup)
    forge.script("lose_answer")
    if batch:
        result = srw(
            token,
            "kb",
            "batch",
            project,
            "-f",
            "-",
            "-o",
            "json",
            stdin="operations: [{op: update, id: shopping, append: Flour}]",
        )
    else:
        result = srw(
            token, "kb", "edit", project, "shopping", "--append", "Flour", "-o", "json"
        )
    assert result.code == 0 and not result.err, result.err
    assert json.loads(result.out)["repeated"] is True
    assert len(forge.commit_calls) == before + 1
    shopping = srw(token, "kb", "get", project, "shopping")
    assert shopping.out.count("Flour") == 1


def test_knowledge_batch_checks_then_writes_once(
    srw, installation, user, knowledge, tmp_path
):
    project, _ = knowledge
    token = installation.token(user, f"knowledge:write:{project}")
    get = ("kb", "get", project, "shopping", "-o", "json")
    before = json.loads(srw(token, *get).out)
    file = write(
        tmp_path,
        "party.yaml",
        f"""operations:
  - op: update
    id: shopping
    append: '- [ ] Flour'
  - op: update
    id: shopping
    folder: knowledge/lists
    version: "{before["version"]}"
  - op: create
    title: Pie
""",
    )
    batch = ("kb", "batch", "Home", "-f", file, "--idempotency-key", "party-list")
    preview = srw(token, *batch, "--dry-run", "-o", "json")
    assert preview.code == 0, preview.err
    plan = json.loads(preview.out)
    assert plan["dry_run"] and plan["commit"] is None
    assert json.loads(srw(token, *get).out)["body"] == before["body"]
    assert srw(token, "kb", "get", project, "pie").code == 4

    saved = srw(token, *batch, "-o", "json")
    assert saved.code == 0, saved.err
    result = json.loads(saved.out)
    assert result["commit"] and not result["dry_run"] and not result["repeated"]
    first, second, third = result["results"]
    after = json.loads(srw(token, *get).out)
    assert first["version"] == second["version"] == after["version"]
    assert after["path"] == "knowledge/lists/shopping.md"
    assert after["body"] == before["body"] + "- [ ] Flour\n"
    assert third["id"] == "pie"
    again = srw(token, *batch)
    assert again.code == 0, again.err
    assert len(again.out.splitlines()) == 3 and "repeated" in again.out
    assert json.loads(srw(token, *get).out)["body"] == after["body"]
    for note in ("shopping", "pie"):
        history = srw(token, "kb", "history", project, note, "--limit", "1")
        assert result["commit"] in history.out


def test_knowledge_batch_refuses_all_and_numbers_the_errors(
    srw, installation, user, knowledge
):
    project, _ = knowledge
    token = installation.token(user, f"knowledge:write:{project}")
    batch = ("kb", "batch", project, "-f", "-")
    text = json.dumps(
        {
            "operations": [
                {"op": "delete", "id": "missing"},
                {"op": "create", "title": "Pie"},
                {"op": "delete", "id": "party", "version": "0" * 40},
            ]
        }
    )
    reader = installation.token(user, f"knowledge:read:{project}")
    assert srw(reader, *batch, stdin=text).code == 3
    refused = srw(token, *batch, stdin=text)
    assert refused.code == 1 and refused.out == "", refused.err
    first, third = refused.err.splitlines()
    assert "operation 1" in first and "not_found" in first
    assert "operation 3" in third and "version_changed" in third
    details = srw(token, *batch, "-o", "json", stdin=text)
    assert details.code == 1 and details.out == ""
    error = json.loads(details.err)["error"]
    assert error["code"] == "operations_refused"
    assert [item["index"] for item in error["errors"]] == [0, 2]
    assert srw(token, "kb", "get", project, "pie").code == 4
    assert srw(token, "kb", "get", project, "party").code == 0


def test_knowledge_history_and_restore(srw, installation, user, knowledge):
    project, _ = knowledge
    reader = installation.token(user, f"knowledge:read:{project}")
    writer = installation.token(user, "knowledge:write")
    edit = srw(
        writer,
        "kb",
        "edit",
        project,
        "shopping",
        "--append",
        "- [ ] Soap",
        "-o",
        "json",
    )
    assert edit.code == 0, edit.err
    changed = json.loads(edit.out)

    history = srw(reader, "kb", "history", "Home", "note/shopping", "-o", "json")
    assert history.code == 0, history.err
    latest, first = json.loads(history.out)["items"]
    assert latest["change"] == "changed" and latest["commit"] == changed["commit"]
    assert latest["by"] == {"id": user, "name": "Wire test user"}
    assert latest["via"] == "api"
    assert first["change"] == "created" and first["via"] == "git"
    commit = first["commit"]
    shown = srw(reader, "kb", "history", project, "shopping")
    assert shown.code == 0, shown.err
    _, newest, oldest = shown.out.splitlines()
    assert "Wire test user" in newest and changed["commit"] in newest
    assert commit in oldest
    before = srw(reader, "kb", "history", project, "shopping", commit)
    assert before.out == "# Shopping\n\n- [ ] Milk\n- [x] Bread\n"
    missing = srw(reader, "kb", "history", project, "shopping", "0" * 40, "-o", "json")
    assert missing.code == 4
    assert json.loads(missing.err)["error"]["code"] == "version_not_found"

    restore = ("kb", "restore", project, "shopping", commit)
    assert srw(reader, *restore, "--overwrite").code == 3
    required = srw(writer, *restore)
    assert required.code == 2 and "--version" in required.err
    stale = srw(writer, *restore, "--version", first["version"])
    assert stale.code == 5, stale.err
    restored = srw(writer, *restore, "--version", changed["version"], "-o", "json")
    assert restored.code == 0, restored.err
    result = json.loads(restored.out)
    assert result["previous_version"] == changed["version"]
    assert result["version"] == first["version"] and result["body"] == before.out
    shown = srw(reader, "kb", "history", project, "shopping", "--limit", "1")
    assert (
        "restored" in shown.out
        and result["commit"] in shown.out
        and commit in shown.out
    )


def test_deleted_note_can_come_back_or_be_copied(srw, installation, user, knowledge):
    project, _ = knowledge
    token = installation.token(user, f"knowledge:write:{project}")
    gone = srw(token, "kb", "rm", "Home", "party", "--yes")
    assert gone.code == 0, gone.err
    deleted = srw(token, "kb", "deleted", "Home")
    assert deleted.code == 0, deleted.err
    assert "party" in deleted.out and "knowledge/party.md" in deleted.out
    history = srw(token, "kb", "history", "Home", "party", "-o", "json")
    assert history.code == 0, history.err
    deletion, first = json.loads(history.out)["items"]
    assert deletion["change"] == "deleted" and deletion["version"] is None
    before = srw(token, "kb", "history", "Home", "party", first["commit"], "-o", "json")
    assert before.code == 0, before.err
    old = json.loads(before.out)
    assert old["index"] is None and old["links"] is None

    copy = srw(
        token,
        "kb",
        "restore",
        "Home",
        "party",
        "--id",
        "picnic",
        "--path",
        "knowledge/plans/picnic.md",
    )
    assert copy.code == 0, copy.err
    assert copy.out == "note/picnic restored (knowledge/plans/picnic.md)\n"
    assert srw(token, "kb", "get", "Home", "picnic").out == old["body"]
    assert srw(token, "kb", "get", "Home", "party").code == 4
    restored = srw(token, "kb", "restore", "Home", "party")
    assert restored.code == 0, restored.err
    assert restored.out == "note/party restored (knowledge/party.md)\n"
    assert srw(token, "kb", "get", "Home", "party").out == old["body"]
    deleted = srw(token, "kb", "deleted", "Home", "-o", "json")
    assert deleted.code == 0 and json.loads(deleted.out) == {"items": []}


def test_a_job_is_planned_listed_and_cancelled(srw, installation, user):
    project, _ = project_with_jobs(installation, user, 1)
    token = installation.token(user, "jobs:read", "jobs:write")

    # Nobody has said where this person is, so a clock time is not guessed.
    unknown = srw(token, "run", "Write the report", "--at", "2099-01-15T15:00")
    assert unknown.code == 1, unknown.err
    assert "not known which time zone" in unknown.err and "--timezone" in unknown.err

    planned = srw(
        token, "run", "Write the report", "-p", project, "--expert", "scholar",
        "--at", "2099-01-15T15:00", "--timezone", "Europe/Berlin",
        "--idempotency-key", "report-1",
    )  # fmt: skip
    assert planned.code == 0, planned.err
    name, said = planned.out.strip().split(" planned: ")
    assert said.startswith("Runs once on Thursday, 15 January 2099 at 15:00 (Europe")

    # The same command with the same key is the same planned job; another time
    # with that key is refused.
    again = srw(
        token, "run", "Write the report", "-p", project, "--expert", "scholar",
        "--at", "2099-01-15T15:00", "--timezone", "Europe/Berlin",
        "--idempotency-key", "report-1", "-o", "name",
    )  # fmt: skip
    assert (again.code, again.out.strip()) == (0, name), again.err
    other = srw(
        token, "run", "Write the report", "--in", "3h", "--idempotency-key", "report-1"
    )
    assert other.code == 5, other.err

    listed = srw(token, "get", "scheduledjobs", "-p", project)
    assert listed.code == 0, listed.err
    header, line = listed.out.strip().splitlines()
    assert header.split() == ["ID", "STATE", "STARTS", "EXPERT", "PROJECT", "TASK"]
    assert "planned" in line and "2099-01-15T14:00:00Z" in line
    assert "scholar" in line and "Write the report" in line
    shown = srw(token, "get", name, "-o", "json")
    stored = json.loads(shown.out)
    assert stored["request"]["description"] == "Write the report"
    assert stored["start_local"] == "2099-01-15T15:00:00"
    # A planned job is no job yet.
    prefix = name.split("/")[1][:8]

    reader = installation.token(user, "jobs:read")
    assert srw(reader, "cancel", name).code == 3
    stranger = installation.token(installation.user(), "jobs:read", "jobs:write")
    assert srw(stranger, "cancel", name).code == 3
    assert "scheduledjob" not in srw(stranger, "get", "scheduled", "-o", "name").out

    cancelled = srw(token, "cancel", f"scheduledjob/{prefix}")
    assert (cancelled.code, cancelled.out) == (0, f"{name} cancelled\n"), cancelled.err
    assert srw(token, "get", "scheduledjobs", "-o", "name").out == ""
    kept = srw(token, "get", "scheduledjobs", "--status", "cancelled", "-o", "name")
    assert kept.out.strip() == name
    # A second cancel changes nothing and is no error.
    assert srw(token, "cancel", name).out == cancelled.out
