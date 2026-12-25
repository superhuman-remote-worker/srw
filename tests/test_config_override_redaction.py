"""Unit tests for ``security.access.redact_config_override``.

Pure function, no DB. Mirrors ``TestRedactDatasource`` in
``tests/test_datasource_access.py``. Guards the credential-leak fix: secrets
must be stripped from ``config_override`` at the API boundary and before
persistence, while every non-secret field is preserved verbatim.
"""

import copy

import pytest

from orchestrator.security import access
from orchestrator.security.config_redaction import strip_url_userinfo
from orchestrator.services.thread_projection import redact_thread_metadata
from orchestrator.application import jobs as jobs_composition


def test_thread_vm_initial_runtime_marker_stays_internal():
    marker = {
        "runtime_generation": "synthetic-generation",
        "agent_id": "synthetic-agent",
        "runtime_attach_token": "synthetic-private-token",
    }
    thread = {"metadata": {"vm": {"status": "provisioning", "initial_runtime": marker}}}
    public = redact_thread_metadata(thread)
    assert public["metadata"]["vm"] == {"status": "provisioning"}
    assert thread["metadata"]["vm"]["initial_runtime"] == marker


def _full_config_override() -> dict:
    """A config_override carrying every secret-bearing path we inject."""
    return {
        "llm": {
            "model": "gemini-3.5-flash",
            "provider": "google",
            "base_url": "https://ai.h4ll.app/v1",
            "temperature": 0.0,
            "api_key": "sk-llm-SECRET",
            "tls_pinned_cert": "MIIB-llm-PIN",
            "strategic": {"model": "opus", "api_key": "sk-strategic-SECRET"},
            "tactical": {"model": "sonnet", "api_key": "sk-tactical-SECRET"},
            "summarization": {"model": "haiku", "api_key": "sk-sum-SECRET"},
        },
        "auxiliary": {
            "model": "gemma-4-moe",
            "provider": "openai",
            "base_url": "https://ai.h4ll.app/v1",
            "api_key": "sk-aux-SECRET",
        },
        "env_keys": {
            "EMBEDDING_MODEL": "qwen3-embedding-8b",
            "EMBEDDING_BASE_URL": "https://ai.h4ll.app/v1",
            "EMBEDDING_PROVIDER": "openai",
            "EMBEDDING_API_KEY": "sk-emb-SECRET",
            "OPENROUTER_API_KEY": "sk-or-SECRET",
            "VISION_API_KEY": "sk-vis-SECRET",
            "CITATION_LLM_API_KEY": "sk-cit-SECRET",
            "CITATION_LLM_MODEL": "gpt-4o",
            "EMBEDDING_TLS_PINNED_CERT": "MIIB-emb-PIN",
        },
        "workspace": {
            "backend": "virtual",
            "mounts": [
                {"name": "home", "prefix": "u/", "rclone_spec": "s3:KEY:SECRET@bucket"},
            ],
        },
        "interactive": {"permission_mode": "autonomous"},
    }


class TestRedactConfigOverride:
    def test_strips_top_level_and_phase_llm_keys(self):
        out = access.redact_config_override(_full_config_override())
        assert "api_key" not in out["llm"]
        assert "api_key" not in out["llm"]["strategic"]
        assert "api_key" not in out["llm"]["tactical"]
        assert "api_key" not in out["llm"]["summarization"]
        assert "api_key" not in out["auxiliary"]

    def test_strips_env_key_api_keys_only(self):
        out = access.redact_config_override(_full_config_override())
        env = out["env_keys"]
        # All *_API_KEY removed
        assert "EMBEDDING_API_KEY" not in env
        assert "OPENROUTER_API_KEY" not in env
        assert "VISION_API_KEY" not in env
        assert "CITATION_LLM_API_KEY" not in env
        # Non-secret env knobs preserved
        assert env["EMBEDDING_MODEL"] == "qwen3-embedding-8b"
        assert env["EMBEDDING_BASE_URL"] == "https://ai.h4ll.app/v1"
        assert env["EMBEDDING_PROVIDER"] == "openai"
        assert env["CITATION_LLM_MODEL"] == "gpt-4o"

    def test_strips_the_in_flight_only_pin(self):
        """An endpoint's pinned certificate is public but injected in flight
        only: a stored copy would outlive a re-trust. Its base URL stays."""
        import json

        out = access.redact_config_override(_full_config_override())
        assert "tls_pinned_cert" not in out["llm"]
        assert "EMBEDDING_TLS_PINNED_CERT" not in out["env_keys"]
        assert "PIN" not in json.dumps(out)
        assert out["llm"]["base_url"] == "https://ai.h4ll.app/v1"
        assert out["env_keys"]["EMBEDDING_BASE_URL"] == "https://ai.h4ll.app/v1"

    def test_strips_rclone_spec_in_list(self):
        out = access.redact_config_override(_full_config_override())
        mount = out["workspace"]["mounts"][0]
        assert "rclone_spec" not in mount
        # Sibling, non-secret fields preserved
        assert mount["name"] == "home"
        assert mount["prefix"] == "u/"

    def test_preserves_non_secret_fields(self):
        out = access.redact_config_override(_full_config_override())
        assert out["llm"]["model"] == "gemini-3.5-flash"
        assert out["llm"]["provider"] == "google"
        assert out["llm"]["base_url"] == "https://ai.h4ll.app/v1"
        assert out["llm"]["temperature"] == 0.0
        assert out["llm"]["strategic"]["model"] == "opus"
        assert out["auxiliary"]["model"] == "gemma-4-moe"
        assert out["workspace"]["backend"] == "virtual"
        assert out["interactive"]["permission_mode"] == "autonomous"

    def test_no_secret_string_survives_anywhere(self):
        import json

        out = access.redact_config_override(_full_config_override())
        assert "SECRET" not in json.dumps(out)

    def test_case_insensitive(self):
        co = {"llm": {"API_KEY": "x", "Api_Key": "y"}, "Password": "z", "TOKEN": "t"}
        out = access.redact_config_override(co)
        assert out["llm"] == {}
        assert "Password" not in out
        assert "TOKEN" not in out

    def test_does_not_mutate_input(self):
        co = _full_config_override()
        before = copy.deepcopy(co)
        access.redact_config_override(co)
        assert co == before

    def test_idempotent(self):
        co = _full_config_override()
        once = access.redact_config_override(co)
        twice = access.redact_config_override(once)
        assert once == twice

    def test_handles_non_dict_inputs(self):
        assert access.redact_config_override(None) is None
        assert access.redact_config_override({}) == {}
        assert access.redact_config_override("scalar") == "scalar"
        assert access.redact_config_override([{"api_key": "x", "model": "m"}]) == [
            {"model": "m"}
        ]


class TestStripUrlUserinfo:
    """Older rows hold their Gitea remote as ``http://user:password@host/...``."""

    @pytest.mark.parametrize(
        "url, public",
        [
            (
                "http://srw:pw@srw-gitea:3000/srw/t.git",
                "http://srw-gitea:3000/srw/t.git",
            ),
            ("https://ghp_token@git.example/o/r.git", "https://git.example/o/r.git"),
            ("https://u:p@w@h/p?ref=main#top", "https://h/p?ref=main#top"),
            ("https://u:pw@[::1]:8443/v1", "https://[::1]:8443/v1"),
            (
                "postgresql://u:pw@db:5432/app?sslmode=on",
                "postgresql://db:5432/app?sslmode=on",
            ),
            ("ssh://u:pw@host:22/r.git", "ssh://host:22/r.git"),
        ],
    )
    def test_userinfo_goes_and_the_rest_stays(self, url, public):
        assert strip_url_userinfo(url) == public

    @pytest.mark.parametrize(
        "text",
        [
            "http://srw-gitea:3000/srw/t.git",
            "ssh://srw-repo-0123/srw/t.git",
            "ssh://git@git.example/o/r.git",
            "git@git.example:o/r.git",
            "https://social.example/@name?mail=a@b.c",
            "mail someone@example.test about http://x/y",
            "",
        ],
    )
    def test_a_string_without_url_credentials_is_unchanged(self, text):
        assert strip_url_userinfo(text) == text

    def test_walks_dicts_and_lists_without_changing_the_input(self):
        value = {"a": [{"url": "http://u:pw@h/x"}, 1, None], "b": True}
        before = copy.deepcopy(value)
        assert strip_url_userinfo(value) == {
            "a": [{"url": "http://h/x"}, 1, None],
            "b": True,
        }
        assert value == before


class TestRedactThreadMetadataShape:
    """``thread_projection.redact_thread_metadata`` must return metadata as a
    parsed OBJECT — asyncpg hands JSONB back as a JSON string, and the old
    "preserve the original representation" behavior returned that string
    through the owner-facing thread endpoints, silently breaking every
    Cockpit consumer typed against ``metadata?: Record<string, unknown>``
    (settings-pane prefill, attached-datasource defaults, REST
    model/temperature seeding)."""

    def test_string_metadata_returned_as_parsed_object(self):
        import json

        md = {"config_override": {"llm": {"model": "m", "api_key": "sk-SECRET"}}}
        out = redact_thread_metadata({"id": "t", "metadata": json.dumps(md)})
        assert isinstance(out["metadata"], dict)
        assert out["metadata"]["config_override"]["llm"]["model"] == "m"
        assert "api_key" not in out["metadata"]["config_override"]["llm"]

    def test_public_runtime_generation_is_canonical_and_not_a_capability(self):
        from uuid import UUID

        generation = UUID("33333333-4444-4555-8666-777777777777")
        row = {"runtime_generation": generation, "runtime_attach_token": "secret"}
        out = redact_thread_metadata(row)
        assert out["session_runtime_generation"] == str(generation)
        assert "runtime_generation" not in out and "runtime_attach_token" not in out
        assert row["runtime_generation"] == generation
        for invalid in (None, "", "not-a-uuid"):
            assert (
                redact_thread_metadata({"runtime_generation": invalid}).get(
                    "session_runtime_generation"
                )
                is None
            )

    @pytest.mark.parametrize("as_text", [False, True])
    def test_a_legacy_git_remote_comes_back_without_its_password(self, as_text):
        import json

        md = {
            "workspace_container": {
                "status": "ready",
                "repo_name": "thread-1",
                "git_remote_url": "http://srw:synthetic-pw@srw-gitea:3000/srw/t.git",
            },
            "repositories": [{"repo_url": "http://srw:synthetic-pw@srw-gitea:3000/r"}],
        }
        row = {"id": "t", "metadata": json.dumps(md) if as_text else md}
        before = copy.deepcopy(row)
        out = redact_thread_metadata(row)
        assert out["metadata"]["workspace_container"] == {
            "status": "ready",
            "repo_name": "thread-1",
            "git_remote_url": "http://srw-gitea:3000/srw/t.git",
        }
        assert "synthetic-pw" not in repr(out)
        assert row == before

    def test_dict_metadata_stays_object_and_redacts(self):
        md = {
            "config_override": {"llm": {"api_key": "sk-SECRET"}},
            "datasource_ids": ["a"],
        }
        out = redact_thread_metadata({"id": "t", "metadata": md})
        assert out["metadata"]["datasource_ids"] == ["a"]
        assert "api_key" not in out["metadata"]["config_override"]["llm"]

    def test_absent_or_unparseable_metadata_becomes_empty_object(self):
        assert redact_thread_metadata({"id": "t"})["metadata"] == {}
        assert (
            redact_thread_metadata({"id": "t", "metadata": "{not json"})["metadata"]
            == {}
        )
        assert redact_thread_metadata({"id": "t", "metadata": None})["metadata"] == {}

    def test_workspace_binding_dropped(self):
        out = redact_thread_metadata(
            {
                "id": "t",
                "metadata": {
                    "_workspace_binding": {"x": 1},
                    "_stateless_workspace_process_zero_observation": {
                        "runtime_incarnation": "server-owned"
                    },
                    "aoci_pending_memory": {"v": 1, "id": "set-1", "memory": []},
                    "keep": True,
                },
            }
        )
        assert "_workspace_binding" not in out["metadata"]
        assert "_stateless_workspace_process_zero_observation" not in out["metadata"]
        assert "aoci_pending_memory" not in out["metadata"]
        assert out["metadata"]["keep"] is True

    def test_runtime_retirement_authority_is_redacted_to_safe_state(self):
        internal = {
            "runtime_generation": "generation-secret",
            "runtime_attach_token": "attach-secret",
            "runtime_attach_abort_receipt": {"runtime_attach_token": "attach-secret"},
            "runtime_authority_exposed": True,
            "runtime_retirement_token": "retirement-secret",
            "runtime_retirement_permanent": False,
            "runtime_retirement_started_at": "2026-08-26T00:00:00Z",
            "runtime_retirement_authorized_at": "2026-08-26T00:00:01Z",
            "runtime_retirement_context": {
                "settle_status": "suspended",
                "agent": {"pod_ip": "10.0.0.8"},
            },
            "runtime_retirement_stage_receipt": {"tar_key": "private"},
            "runtime_retirement_local_quiescence": {
                "runtime_attach_token": "attach-secret"
            },
            "runtime_retirement_external_cleanup": {
                "captured_resources": {"grant_handle": "private"}
            },
        }
        out = redact_thread_metadata({"id": "t", "metadata": {}, **internal})
        for key in internal:
            assert key not in out
        assert out["runtime_retirement_pending"] is True
        assert out["retirement_disposition"] == "suspended"
        assert "secret" not in repr(out)
        assert "10.0.0.8" not in repr(out)

    def test_hidden_retirement_preflight_is_not_public_ending(self):
        out = redact_thread_metadata(
            {
                "id": "t",
                "metadata": {},
                "runtime_retirement_token": "hidden-token",
                "runtime_retirement_authorized_at": None,
                "runtime_retirement_context": {"settle_status": "ended"},
            }
        )
        assert out["runtime_retirement_pending"] is False
        assert out["retirement_disposition"] is None
        assert "hidden-token" not in repr(out)

    @staticmethod
    def _stateless(metadata: dict) -> dict:
        return {
            "id": "t",
            "status": "ended",
            "execution_lane": "stateless",
            "metadata": metadata,
        }

    @pytest.mark.parametrize("permanent", [False, True])
    def test_pending_stateless_retirement_is_public_ending(self, permanent):
        """A stateless End or Delete answered 503 is not a settled End.

        Its marker stays pending until End, Delete or Resume is retried; the
        owner projection must say so (R1.B12 thread ``9bee082e`` read
        ``ended`` with the marker still set).
        """

        import json

        out = redact_thread_metadata(
            self._stateless(
                {
                    "_stateless_workspace_retirement_pending": True,
                    "_stateless_claim_retirement": {
                        "terminal_token": 8,
                        "permanent": permanent,
                        "runtime_incarnation": "6a5b7eb8-ba34-4179-884d-7da1bee7bcc8",
                        "host_key_fingerprint": "SHA256:" + "m" * 43,
                    },
                }
            )
        )

        assert out["runtime_retirement_pending"] is True
        assert out["retirement_disposition"] == "ended"
        assert out["retirement_permanent"] is permanent
        published = json.dumps(out)
        assert "6a5b7eb8-ba34-4179-884d-7da1bee7bcc8" not in published
        assert "SHA256:" not in published
        assert "_stateless_claim_retirement" not in published
        assert "_stateless_workspace_retirement_pending" not in published

    def test_settled_stateless_retirement_is_not_pending(self):
        out = redact_thread_metadata(
            self._stateless(
                {
                    "_stateless_workspace_retirement_settled": {
                        "terminal_token": 8,
                        "permanent": False,
                    }
                }
            )
        )

        assert out["runtime_retirement_pending"] is False
        assert out["retirement_disposition"] is None
        assert out["retirement_permanent"] is False

    @staticmethod
    def _settled_permanent_metadata() -> dict:
        return {
            "_stateless_workspace_retirement_settled": {
                "terminal_token": 2,
                "cleanup_complete": True,
                "permanent": True,
                "snapshot_restore_required": False,
                "workspace_absence_proven": False,
                "runtime_incarnation": "6a5b7eb8-ba34-4179-884d-7da1bee7bcc8",
                "backing_id": (
                    "k8s-pvc:superhuman-remote-worker:"
                    "9f06c714-07d3-439b-91b7-c599d9d49231"
                ),
            }
        }

    @pytest.mark.parametrize("jsonb_string", [False, True])
    def test_settled_permanent_delete_is_public_ending_until_row_disappears(
        self, jsonb_string
    ):
        import json

        metadata = self._settled_permanent_metadata()
        row = self._stateless(json.dumps(metadata) if jsonb_string else metadata)
        original = copy.deepcopy(row)
        out = redact_thread_metadata(row)

        assert out["runtime_retirement_pending"] is True
        assert out["retirement_disposition"] == "ended"
        assert out["retirement_permanent"] is True
        assert row == original
        published = json.dumps(out)
        assert "6a5b7eb8-ba34-4179-884d-7da1bee7bcc8" not in published
        assert "9f06c714-07d3-439b-91b7-c599d9d49231" not in published
        assert "_stateless_workspace_retirement_settled" not in published

    @pytest.mark.parametrize(
        ("status", "lane", "permanent", "cleanup_complete"),
        [
            ("ended", "stateless", False, True),
            ("active", "stateless", True, True),
            ("ended", "pinned", True, True),
            ("ended", "stateless", True, False),
        ],
    )
    def test_settled_projection_requires_ended_stateless_valid_permanent_marker(
        self, status, lane, permanent, cleanup_complete
    ):
        metadata = self._settled_permanent_metadata()
        marker = metadata["_stateless_workspace_retirement_settled"]
        marker["permanent"] = permanent
        marker["cleanup_complete"] = cleanup_complete
        row = {**self._stateless(metadata), "status": status, "execution_lane": lane}

        out = redact_thread_metadata(row)

        assert out["runtime_retirement_pending"] is False
        assert out["retirement_permanent"] is False

    @pytest.mark.parametrize(
        "broken",
        [
            {"permanent": True},
            {"terminal_token": 2, "permanent": None, "cleanup_complete": True},
            {"terminal_token": 2, "permanent": "true", "cleanup_complete": True},
        ],
    )
    def test_malformed_settled_marker_does_not_break_owner_projection(self, broken):
        out = redact_thread_metadata(
            self._stateless({"_stateless_workspace_retirement_settled": broken})
        )
        assert out["runtime_retirement_pending"] is False
        assert out["retirement_disposition"] is None
        assert out["retirement_permanent"] is False

    def test_overlapping_settled_and_claim_authority_does_not_promote(self):
        metadata = {
            **self._settled_permanent_metadata(),
            "_stateless_claim_retirement": {"permanent": True},
        }
        out = redact_thread_metadata(self._stateless(metadata))
        assert out["runtime_retirement_pending"] is False
        assert out["retirement_permanent"] is False

    def test_authorized_pinned_retirement_keeps_precedence_over_settled_marker(self):
        out = redact_thread_metadata(
            {
                **self._stateless(self._settled_permanent_metadata()),
                "runtime_retirement_token": "pinned-token",
                "runtime_retirement_authorized_at": "2026-10-07T22:00:00Z",
                "runtime_retirement_permanent": False,
                "runtime_retirement_context": {"settle_status": "suspended"},
            }
        )
        assert out["runtime_retirement_pending"] is True
        assert out["retirement_disposition"] == "suspended"
        assert out["retirement_permanent"] is False

    def test_active_stateless_retirement_keeps_precedence_over_settled_marker(self):
        metadata = {
            **self._settled_permanent_metadata(),
            "_stateless_workspace_retirement_pending": True,
            "_stateless_claim_retirement": {"permanent": False},
        }
        out = redact_thread_metadata(self._stateless(metadata))
        assert out["runtime_retirement_pending"] is True
        assert out["retirement_disposition"] == "ended"
        assert out["retirement_permanent"] is False

    def test_stateless_marker_on_another_lane_is_not_public_ending(self):
        thread = self._stateless({"_stateless_workspace_retirement_pending": True})
        thread["execution_lane"] = "pinned"

        out = redact_thread_metadata(thread)

        assert out["runtime_retirement_pending"] is False
        assert out["retirement_permanent"] is False

    @pytest.mark.parametrize("authorized", [True, False])
    def test_pinned_permanence_is_public_only_while_pending(self, authorized):
        out = redact_thread_metadata(
            {
                "id": "t",
                "metadata": {},
                "runtime_retirement_token": "retirement-secret",
                "runtime_retirement_permanent": True,
                "runtime_retirement_authorized_at": (
                    "2026-08-26T00:00:01Z" if authorized else None
                ),
                "runtime_retirement_context": {"settle_status": "ended"},
            }
        )

        assert out["runtime_retirement_pending"] is authorized
        assert out["retirement_permanent"] is authorized
        assert "runtime_retirement_permanent" not in out


class TestRedactJobWorkspaceAuthority:
    def test_public_job_projection_is_coordinate_and_credential_free(self):
        out = jobs_composition.redact_job_config_override(
            {
                "id": "job-1",
                "config_override": {
                    "workspace": {
                        "backend": "vm",
                        "remote": {
                            "host": "private-vm.internal",
                            "key_path": "/run/private/key",
                        },
                    }
                },
                "context": {
                    "_workspace_contract": {
                        "version": 1,
                        "requested_backend": "vm",
                        "assigned_backend": "vm",
                        "assignment_source": "request",
                    },
                    "vm": {
                        "status": "ready",
                        "ssh_host": "private-vm.internal",
                        "provision_generation": (
                            "11111111-1111-4111-8111-111111111111"
                        ),
                    },
                    "workspace_container": {
                        "status": "ready",
                        "host": "private-sandbox.internal",
                        "_runtime_incarnation": (
                            "22222222-2222-4222-8222-222222222222"
                        ),
                        "_legacy_k8s_runtime_adoption": {
                            "version": 1,
                            "runtime_incarnation": (
                                "22222222-2222-4222-8222-222222222222"
                            ),
                            "workspace_generation": (
                                "33333333-3333-4333-8333-333333333333"
                            ),
                            "ssh_host_key_fingerprint": "SHA256:" + ("a" * 43),
                        },
                    },
                    "ordinary": "kept",
                },
            }
        )

        assert out["context"] == {"ordinary": "kept"}
        assert out["config_override"]["workspace"] == {"backend": "vm"}
        assert out["workspace_contract"] == {
            "requested_backend": "vm",
            "assigned_backend": "vm",
            "effective_backend": "vm",
            "assignment_source": "request",
            "state": "ready",
            "failure": None,
            "stale_backend": "sandbox",
            "compatibility_derived": False,
        }
        rendered = repr(out)
        assert "private-vm" not in rendered
        assert "private-sandbox" not in rendered
        assert "/run/private" not in rendered
        assert "SHA256:" not in rendered


@pytest.mark.parametrize(
    ("assigned", "records", "source"),
    [
        ("virtual", {}, "storage"),
        ("virtual", {"workspace_container": {"state": "released"}}, "git"),
        ("virtual", {"vm": {"name": "vm-1"}}, "git"),
        ("sandbox", {}, "git"),
    ],
)
def test_a_job_says_where_its_files_come_from(assigned, records, source):
    """As the file route decides, without the records it decides on."""
    contract = {
        "version": 1,
        "assigned_backend": assigned,
        "assignment_source": "request",
        "requested_backend": assigned,
    }
    out = jobs_composition.redact_job_config_override(
        {"id": "j", "context": {"_workspace_contract": contract, **records}}
    )
    assert out["file_source"] == source
    assert not {"workspace_container", "vm"} & set(out["context"])
