"""Live-session composition; knowledge-base/knowledge/features/live_session_jobs.md §9.1."""

import functools
from typing import Any

from fastapi import Request

from orchestrator.application.resources import ApplicationResources
from orchestrator.routers.live import LiveDependencies
from orchestrator.routers.voice_tests import VoiceTestRouteDependencies
from orchestrator.security import auth
from orchestrator.services.connector_refs import resolve_execution_connectors
from orchestrator.services.live.admission import LiveAdmissionDependencies
from orchestrator.services.live.direct import DirectTalk
from orchestrator.services.live.gateway import VoiceGatewayClient
from orchestrator.services.live.inbound import LiveInboundDependencies
from orchestrator.services.live.pods import LivePodClient
from orchestrator.services.live.retire import LiveRetireDependencies
from orchestrator.services.live.start import LiveStartDependencies
from orchestrator.services.live.store import LiveSessionStore
from orchestrator.services.live.tryout import VoiceTestDependencies


def live_admission_dependencies(
    resources: ApplicationResources,
    *,
    session_origin: str = "api",
    briefing: str = "",
    fired: bool = False,
    attended: bool = False,
    direct: DirectTalk | None = None,
    failed_voice: str = "",
) -> LiveAdmissionDependencies:
    """A live-session job's admission stage (§4.2)."""
    return LiveAdmissionDependencies(
        db=resources.postgres_db,
        resolve_connector_refs=functools.partial(
            resolve_execution_connectors, resources.postgres_db
        ),
        pods=LivePodClient(resources.postgres_db),
        session_origin=session_origin,
        briefing=briefing,
        fired=fired,
        attended=attended,
        direct=direct,
        failed_voice=failed_voice,
    )


def live_inbound_dependencies(
    resources: ApplicationResources,
) -> LiveInboundDependencies:
    """The webhook path: a live automation's job is admitted as its owner,
    through the same admission as ``POST /api/jobs`` (§3.1)."""
    from orchestrator.application import jobs as jobs_composition

    return LiveInboundDependencies(
        db=resources.postgres_db,
        pods=LivePodClient(resources.postgres_db),
        tasks=resources.live_tasks,
        admit_as_owner=functools.partial(
            jobs_composition.create_bench_job, resources, fired=True
        ),
    )


def live_start_dependencies(resources: ApplicationResources) -> LiveStartDependencies:
    """A page's start (browser_live_talk.md §4.1): the webhook's admission,
    asked for by the page and answered by the line's voice gateway, or by the
    engine itself (§4.15 there)."""
    return LiveStartDependencies(
        inbound=live_inbound_dependencies(resources),
        gateway=VoiceGatewayClient(),
        audio_socket_enabled=resources.settings.live_audio_socket_enabled,
    )


def live_retire_dependencies(resources: ApplicationResources) -> LiveRetireDependencies:
    """Ending a job's talks before the job is deleted (§4.14 there)."""
    return LiveRetireDependencies(
        db=resources.postgres_db,
        gateway=VoiceGatewayClient(),
        ledger=resources.usage_ledger,
    )


def voice_test_dependencies(
    resources: ApplicationResources,
) -> VoiceTestRouteDependencies:
    """Trying a voice out (browser_live_talk.md §4.11 step 3)."""

    async def approved_user(request: Request) -> dict[str, Any]:
        return await auth.require_approved_user(request, resources.postgres_db)

    return VoiceTestRouteDependencies(
        tests=VoiceTestDependencies(
            db=resources.postgres_db,
            gateway=VoiceGatewayClient(),
            ledger=resources.usage_ledger,
            tasks=resources.live_tasks,
        ),
        require_approved_user=approved_user,
    )


def live_dependencies(resources: ApplicationResources) -> LiveDependencies:
    from orchestrator.application.catalogue import model_catalog_dependencies

    # Who asks, and what they may use, as for the other pickers.
    pickers = model_catalog_dependencies(resources)
    return LiveDependencies(
        store=LiveSessionStore(resources.postgres_db),
        inbound=live_inbound_dependencies(resources),
        require_approved_user=pickers.require_approved_user,
        resolve_picker_grants=pickers.resolve_picker_grants,
        gateway=VoiceGatewayClient(),
    )
