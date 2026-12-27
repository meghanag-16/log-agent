"""Request bodies of the API. Pydantic checks every field before a handler runs, so bad
input is answered with 422 and a message per field."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field


class LiveRequest(BaseModel):
    kind: Literal["kubernetes", "file", "replay"] = Field(
        description="Pods of a namespace, a file that is being written, or an example log "
        "played as if it were written now."
    )
    target: str = Field(
        min_length=1,
        max_length=500,
        description="The namespace, the path of the file (under LOG_FILES_ROOT), or the id of "
        "an example.",
    )


class InvestigateRequest(BaseModel):
    incident: int = Field(default=1, ge=1, le=1_000_000)


class AskRequest(BaseModel):
    question: str = Field(min_length=1, max_length=500)


class FixRequest(BaseModel):
    problem_id: str = Field(pattern=r"^[0-9a-f]{12}$")
    text: str = Field(max_length=1000, description="What fixed it; empty removes the note.")
