"""A voice shared with everybody, and taken back; browser_live_talk.md §4.11.

As skills do it: ``is_global`` on create and update, only an admin shares, and the
owner can always take their own back, unless somebody else speaks with it."""

from __future__ import annotations

import json
from uuid import UUID, uuid4

import pytest
import pytest_asyncio

from tests.test_live_start_postgres import (  # noqa: F401 (fixtures)
    db,
    desk,
    gateway,
    pg,
)
from tests.test_live_voices_postgres import (  # noqa: F401 (fixtures)
    _voice,
    room,
)


@pytest_asyncio.fixture
async def shop(room):  # noqa: F811
    """The desk's owner, who is no admin, an admin, and somebody else."""
    client = room.desk.client
    admin = await room.desk.token(await room.desk.person(admin=True), "admin")

    async def share(row: dict, value: bool | None = True, who=None, **more):
        return await client.put(
            f"/api/experts/{row['id']}",
            json={"is_global": value, **more},
            headers=who or room.owner,
        )

    async def shared(**over) -> dict:
        row = await room.stored(_voice(), **over)
        done = await share(row, who=admin)
        assert done.status_code == 200, done.text
        assert done.json()["is_global"] is True
        return row

    async def is_shared(row: dict) -> bool:
        return (await room.db.get_expert_by_id(str(row["id"])))["is_global"]

    room.admin, room.share, room.shared, room.is_shared = (
        admin,
        share,
        shared,
        is_shared,
    )
    return room


class TestWhoMayShare:
    @pytest.mark.asyncio
    async def test_an_admin_shares_and_everybody_can_choose_it(self, shop):
        stranger = await shop.desk.token(await shop.desk.person(), "admin")
        row = await shop.stored(_voice())

        async def listed(who) -> dict | None:
            rows = await shop.desk.client.get("/api/experts?driver=live", headers=who)
            return next((r for r in rows.json() if r["id"] == str(row["id"])), None)

        assert await listed(stranger) is None
        assert (await listed(shop.owner))["is_global"] is False
        refused = await shop.share(row)
        assert refused.status_code == 403, refused.text
        assert "Only an admin may publish a voice globally" in refused.text
        assert not await shop.is_shared(row)

        before = await shop.db.get_expert_by_id(str(row["id"]))
        done = await shop.share(row, who=shop.admin)
        assert done.status_code == 200, done.text
        # The switch is no edit of the voice: who has it open can still save.
        version = done.json()["manifest_resource_version"]
        assert version == before["manifest_resource_version"]
        seen = await listed(stranger)
        assert (seen["is_global"], seen["source"]) == (True, "global")
        one = await shop.desk.client.get(f"/api/experts/{row['id']}", headers=stranger)
        assert one.json()["is_global"] is True

        # The owner takes it back without being an admin.
        assert (await shop.share(row, False)).status_code == 200
        assert await listed(stranger) is None

    @pytest.mark.asyncio
    async def test_shared_from_the_start(self, shop):
        def body(**over) -> dict:
            return {
                "name": f"v-{uuid4().hex[:8]}",
                "display_name": "Evening",
                "expert_type": "worker",
                "config": _voice(),
                "is_global": True,
                **over,
            }

        async def make(who, **over):
            return await shop.desk.client.post(
                "/api/experts", json=body(**over), headers=who
            )

        refused = await make(shop.owner)
        assert refused.status_code == 403, refused.text
        made = await make(shop.admin)
        assert made.status_code == 200 and made.json()["is_global"] is True
        private = await make(shop.owner, is_global=False)
        assert private.status_code == 200 and private.json()["is_global"] is False
        refused = await make(shop.admin, config={"phases": True})
        assert refused.status_code == 422 and "Only a voice" in refused.text

    @pytest.mark.asyncio
    async def test_an_ordinary_expert_is_not_shared_here(self, shop):
        row = await shop.stored({"phases": True})
        refused = await shop.share(row, who=shop.admin)
        assert refused.status_code == 422 and "Only a voice" in refused.text
        assert not await shop.is_shared(row)
        # Nor by way of a voice.
        voice = await shop.shared()
        turned = {"config": {"phases": True}}
        path = f"/api/experts/{voice['id']}"
        refused = await shop.desk.client.put(path, json=turned, headers=shop.admin)
        assert refused.status_code == 422 and "Only a voice" in refused.text
        done = await shop.share(voice, False, shop.admin, **turned)
        assert done.status_code == 200 and done.json()["is_global"] is False

    @pytest.mark.asyncio
    async def test_a_save_that_does_not_say_leaves_it(self, shop):
        row = await shop.shared()
        for value in ({"is_global": None}, {}, {"is_global": True}):
            done = await shop.desk.client.put(
                f"/api/experts/{row['id']}",
                json={"description": f"d{len(value)}", **value},
                headers=shop.admin,
            )
            assert done.status_code == 200, done.text
            assert done.json()["is_global"] is True


class TestWhatIsSharedIsTheAdmins:
    @pytest.mark.asyncio
    async def test_the_owner_changes_it_only_by_taking_it_back(self, shop):
        """Everybody's jobs speak with it."""
        row = await shop.shared()
        path = f"/api/experts/{row['id']}"
        louder = _voice(prompt="Loudly.")
        client = shop.desk.client
        refused = await client.put(path, json={"config": louder}, headers=shop.owner)
        assert refused.status_code == 403, refused.text
        assert "Only an admin may edit a global voice" in refused.text
        done = await client.put(path, json={"config": louder}, headers=shop.admin)
        assert done.status_code == 200 and done.json()["is_global"] is True
        done = await shop.share(row, False, config=_voice(prompt="Softly."))
        assert done.status_code == 200, done.text
        assert done.json()["config"]["live"]["prompt"] == "Softly."

    @pytest.mark.asyncio
    async def test_a_manifest_is_no_way_around_it(self, shop):
        row = await shop.shared()
        stored = await shop.db.get_expert_by_id(str(row["id"]))
        document = stored["manifest"]
        runtime = document["spec"]["runtime"]["config"]
        key = f"Expert/Account/{shop.desk.owner}/{document['metadata']['name']}"

        async def apply(prompt: str, who):
            runtime["config"]["live"]["prompt"] = prompt
            now = await shop.db.get_expert_by_id(str(row["id"]))
            return await shop.desk.client.post(
                "/api/manifests/apply",
                json={
                    "source": json.dumps(document),
                    "format": "json",
                    "expected_versions": {key: now["manifest_resource_version"]},
                },
                headers=who,
            )

        refused = await apply("Loudly.", shop.owner)
        assert refused.status_code == 403, refused.text
        assert "Only an admin may edit a global voice" in refused.text
        done = await apply("Loudly.", shop.admin)
        assert done.status_code == 200, done.text
        assert await shop.is_shared(row)
        assert (await shop.share(row, False)).status_code == 200
        assert (await apply("Softly.", shop.owner)).status_code == 200


class TestTakingItBack:
    @pytest.mark.asyncio
    async def test_it_is_refused_while_others_speak_with_it(self, shop):
        row = await shop.shared()
        wanted = str(row["id"])
        # The owner's own keep it.
        assert (await shop.automation(voice=wanted)).status_code == 201
        await shop.stored({"subagents": {"roster": {"voice": {"$ref": wanted}}}})
        assert (await shop.share(row, False)).status_code == 200
        assert (await shop.share(row, who=shop.admin)).status_code == 200

        other = await shop.desk.person()
        theirs = (await shop.automation(voice=wanted)).json()
        await shop.db.execute(
            "UPDATE automations SET owner_id = $1, project_id = NULL WHERE id = $2",
            UUID(other),
            UUID(theirs["id"]),
        )
        reception = await shop.stored(
            {"subagents": {"roster": {"voice": {"$ref": wanted}}}},
            by=other,
            display_name="Front desk 6K",
        )
        path = "/api/admin/providers/defaults/live_voice_fallback"
        chosen = await shop.desk.client.put(
            path, json={"expert": wanted}, headers=shop.admin
        )
        assert chosen.status_code == 200, chosen.text
        try:
            for who in (shop.owner, shop.admin):
                refused = await shop.share(row, False, who)
                assert refused.status_code == 409, refused.text
                assert refused.json()["detail"]["blockers"] == [
                    {
                        "type": "automation",
                        "id": theirs["id"],
                        "label": theirs["name"],
                    },
                    {
                        "type": "expert",
                        "id": str(reception["id"]),
                        "label": "Front desk 6K",
                    },
                    {
                        "type": "default",
                        "id": "live_voice_fallback",
                        "label": "Backup voice",
                    },
                ]
                assert await shop.is_shared(row)
        finally:
            await shop.desk.client.put(path, json={"model": ""}, headers=shop.admin)
        await shop.db.delete_expert(str(reception["id"]))
        # In a project the voice is linked to, they keep it.
        await shop.db.execute(
            "UPDATE automations SET project_id = $1 WHERE id = $2",
            UUID(shop.desk.project),
            UUID(theirs["id"]),
        )
        assert (await shop.share(row, False)).status_code == 409
        await shop.db.execute(
            "INSERT INTO project_experts(project_id, expert_id) VALUES($1, $2)",
            UUID(shop.desk.project),
            row["id"],
        )
        assert (await shop.share(row, False)).status_code == 200

    @pytest.mark.asyncio
    async def test_one_of_the_shared_catalog_stays(self, shop):
        """Its place says that it is everybody's."""
        document = {
            "apiVersion": "srw/v1alpha1",
            "kind": "Expert",
            "metadata": {
                "name": f"v-{uuid4().hex[:8]}",
                "scope": {"kind": "Catalog", "name": "shared"},
            },
            "spec": {"runtime": {"adapter": "srw/v1", "config": {"config": _voice()}}},
        }
        made = await shop.desk.client.post(
            "/api/manifests/apply",
            json={"source": json.dumps(document), "format": "json"},
            headers=shop.admin,
        )
        assert made.status_code == 200, made.text
        [resource] = made.json()["resources"]
        row = await shop.db.fetchrow(
            "SELECT e.id FROM experts e JOIN srw_resources r ON r.linked_id = e.id "
            "WHERE r.id = $1::uuid",
            resource["uid"],
        )
        refused = await shop.share(dict(row), False, shop.admin)
        assert refused.status_code == 409, refused.text
        assert "shared catalog" in refused.json()["detail"]
        assert await shop.is_shared(dict(row))

    @pytest.mark.asyncio
    async def test_a_default_says_where_to_share(self, shop):
        row = await shop.stored(_voice())
        refused = await shop.desk.client.put(
            "/api/admin/providers/defaults/live_voice",
            json={"expert": str(row["id"])},
            headers=shop.admin,
        )
        assert refused.status_code in (400, 422), refused.text
        assert "Customize → Voice pipelines" in refused.text
