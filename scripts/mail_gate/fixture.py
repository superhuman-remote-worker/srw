"""Run inside the upgraded local orchestrator. Only test rows belong to this gate."""

import asyncio
import json
import sys

from orchestrator.database.postgres import PostgresDB
from orchestrator.services.runtime_actor import mint_worker_runtime_actor


async def run():
    op, p = json.load(sys.stdin)
    db = PostgresDB(min_connections=1, max_connections=3)
    await db.connect()
    user = p["user"]
    job = p["job"]
    marker = p["marker"]
    import re

    if not re.fullmatch(r"mailgate-[a-f0-9]{16}", marker):
        raise ValueError("Invalid fixture marker")
    owner = marker + "@example.test"
    try:
        if op == "init":
            await db.execute(
                "INSERT INTO users (id,display_name,email,is_approved) VALUES ($1,$2,$3,true)",
                user,
                marker,
                owner,
            )
            await db.execute(
                """INSERT INTO capability_grants(scope_kind,scope_id,key,value_json) VALUES ('user',$1,'email_autonomous_send','true')""",
                user,
            )
            ds = await db.create_datasource(
                name=marker,
                ds_type="email",
                created_by=user,
                credentials=p["credentials"],
                config=p["config"],
                read_only=False,
            )
            cid = str(ds["id"])
            context = {"datasource_selection": {"datasource_ids": [cid]}}
            # A real stateless worker lease keeps the pinned job recovery loop
            # from dispatching this synthetic item to an unrelated worker.
            async with db.transaction_scope():
                await db.execute(
                    """INSERT INTO jobs(id,description,user_id,status,config_override,resolved_config,context,execution_lane)
                 VALUES($1,$2,$3,'processing',$4::jsonb,'{"agent":{"autonomy":"full"}}',$5::jsonb,'stateless')""",
                    job,
                    marker,
                    user,
                    json.dumps({"mailboxes": {cid: {"mode": "autonomy"}}}),
                    json.dumps(context),
                )
                await db.link_datasource_to_job(job, cid)
                await db.execute(
                    """INSERT INTO run_queue(unit_id,unit_kind,state,lease_token,leased_by,leased_until,input_seq,consumed_seq,attempts_since_completion)
               VALUES ($1,'worker_batch','leased',1,$2,now()+interval '10 minutes',1,0,1)""",
                    job,
                    marker,
                )
            return cid
        if not await db.fetchval(
            "SELECT 1 FROM users WHERE id=$1 AND email=$2", user, owner
        ):
            if op == "drop":
                return "empty"
            raise ValueError("missing fixture")
        if op == "token":
            if not await db.fetchval(
                "select 1 from jobs where id=$1 and user_id=$2 and description=$3 and status='processing'",
                job,
                user,
                marker,
            ):
                raise RuntimeError("No active test job")
            lease = await db.fetchval(
                """update run_queue set lease_token=lease_token+1 where unit_id=$1 and leased_by=$2 and state='leased' returning lease_token""",
                job,
                marker,
            )
            if not lease:
                raise RuntimeError("No current lease")
            actor = await mint_worker_runtime_actor(
                db, project_id=None, user_id=user, job_id=job, job_lease_token=lease
            )
            return actor.access_credential
        if op == "rows":
            return [
                dict(row)
                for row in await db.fetch(
                    "select message_id,state,subject from mail_submissions where run_id=$1 order by created_at",
                    job,
                )
            ]
        if op == "drop":
            if await db.fetchval(
                "select exists(select 1 from jobs where id=$1 and (description<>$2 or user_id is distinct from $3))",
                job,
                marker,
                user,
            ):
                raise RuntimeError("Mismatched fixture job")
            await db.execute("delete from mail_submissions where run_id=$1", job)
            await db.execute("delete from runtime_actor_grants where user_id=$1", user)
            await db.execute(
                "delete from run_queue where unit_id=$1 and leased_by=$2", job, marker
            )
            await db.execute(
                "delete from jobs where id=$1 and description=$2 and user_id=$3",
                job,
                marker,
                user,
            )
            for record in await db.fetch(
                "select id from datasources where created_by=$1 and name=$2",
                user,
                marker,
            ):
                await db.delete_datasource(str(record["id"]), deleted_by=user)
            if not await db.delete_user(user):
                raise RuntimeError("Could not remove test user")
            return "clean"
    finally:
        await db.close()


print(json.dumps(asyncio.run(run())))
