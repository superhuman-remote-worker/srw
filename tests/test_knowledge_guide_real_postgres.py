"""Run the published Bash example against SRW on a loopback socket."""

import os
import subprocess
from pathlib import Path

from testcontainers.postgres import PostgresContainer

from tests._srw_cli_harness import Installation, postgres_url


async def _project(db, user):
    project = await db.fetchval(
        "INSERT INTO projects(name) VALUES('Recipes') RETURNING id"
    )
    await db.execute(
        "INSERT INTO project_members(project_id,user_id,role) VALUES($1,$2,'editor')",
        project,
        user,
    )
    await db.execute(
        "INSERT INTO project_repositories(project_id,name,repo_url,branch,role,is_managed) "
        "VALUES($1,'test-vault','','main','knowledge',true)",
        project,
    )
    return str(project)


def test_knowledge_guide_runs_as_published():
    guide = (Path(__file__).parents[1] / "docs/api.md").read_text()
    section = guide.split("### Try a change and undo it\n", 1)[1].split("\n### ", 1)[0]
    script = section.split("```bash\n", 1)[1].split("\n```", 1)[0]
    with PostgresContainer("pgvector/pgvector:pg15") as container:
        server = Installation(postgres_url(container)).start()
        try:
            user = server.user()
            env = {
                "PATH": os.environ["PATH"],
                "SRW": server.url,
                "TOKEN": server.token(user, "knowledge:read", "knowledge:write"),
                "KB": server.run(_project(server.db, user)),
            }
            run = subprocess.run(
                ["bash"],
                input=script,
                text=True,
                capture_output=True,
                env=env,
                timeout=60,
            )
            assert run.returncode == 0, (run.stdout, run.stderr)
            assert run.stdout.count("Add stock.") == 2
            assert "\tcreated" in run.stdout
            assert run.stdout.rstrip().endswith("Chop the carrots.\nAdd water.")
            path = "knowledge/soup.md"
            assert len(server.forge.log("test-vault", path)) == 3
            assert server.forge.text("test-vault", path).endswith(
                "Chop the carrots.\nAdd water.\n"
            )
        finally:
            server.stop()
