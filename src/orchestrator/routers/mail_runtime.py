"""Authenticated native mail operations for the executing agent."""

from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, Field

from orchestrator.security.access import require_internal_service
from orchestrator.services import mail_runtime
from orchestrator.services.mail_runtime import MailDependencies

router = APIRouter(prefix="/api/mail-runtime")


def get_mail_dependencies(request: Request) -> MailDependencies:
    return request.app.state.runtime_connectors_factory()


class AttachmentRecord(BaseModel):
    name: str = Field(min_length=1, max_length=512)
    size: int = Field(ge=0, le=18 * 1024 * 1024)
    sha256: str = Field(pattern=r"^[a-f0-9]{64}$")


class GraphTokenRequest(BaseModel):
    connector_id: UUID
    mailbox: str


@router.post("/graph-token")
async def graph_token(
    request: Request,
    body: GraphTokenRequest,
    *,
    dependencies: MailDependencies = Depends(get_mail_dependencies),
):
    await require_internal_service(request)
    return await mail_runtime.graph_token(dependencies, request, body)


class MailOperation(BaseModel):
    action: Literal["settings", "check", "reserve", "prepared", "unknown", "sent"]
    connector_id: UUID
    message_id: str = Field("", max_length=512)
    graph_id: str = Field("", max_length=1024)
    digest: str = Field("", max_length=64)
    permission_call: str | None = None
    recipients: list[str] = Field(default_factory=list, max_length=500)
    subject: str = Field("", max_length=512)
    attachments: list[AttachmentRecord] = Field(default_factory=list, max_length=200)
    footer: str = Field("", max_length=2000)


@router.post("/submission")
async def submit_mail(
    request: Request,
    body: MailOperation,
    *,
    dependencies: MailDependencies = Depends(get_mail_dependencies),
):
    await require_internal_service(request)
    return await mail_runtime.operation(dependencies, request, body)
