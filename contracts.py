from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, StringConstraints


class JobInput(BaseModel):
    text: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=2000)]


class Task(JobInput):
    id: UUID


class JobCompleted(BaseModel):
    type: Literal["JobCompleted"]
    id: UUID
    result: str
    completedAt: AwareDatetime
