"""Strict busy-session actions. Unknown actions must never fall back to Send."""

from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

Content = Annotated[str, Field(min_length=1, max_length=1_000_000, pattern=r"\S")]


class SubmissionMutation(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_id: UUID
    expected_conversation_revision: int = Field(ge=0)


class NewSubmission(SubmissionMutation):
    action: Literal["queue", "steer"]
    content: Content
    activation_id: UUID | None = None
    target_turn_id: int | None = Field(default=None, gt=0)

    @model_validator(mode="after")
    def target(self):
        if self.action == "steer" and (
            not self.activation_id or not self.target_turn_id
        ):
            raise ValueError("Steer requires the observed activation and turn")
        return self


class RemoveSubmission(SubmissionMutation):
    expected_version: int = Field(gt=0)


class EditSubmission(RemoveSubmission):
    content: Content
