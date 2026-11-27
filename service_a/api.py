import logging
from contextlib import asynccontextmanager
from typing import Literal
from uuid import UUID, uuid4

from aio_pika.abc import AbstractIncomingMessage
from aio_pika.exceptions import CONNECTION_EXCEPTIONS
from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import AwareDatetime, BaseModel

from broker import RESULTS, TASKS, decode, open_channel, publish
from contracts import JobCompleted, JobInput, Task

log = logging.getLogger("uvicorn.error")


class Accepted(BaseModel):
    id: UUID
    status: Literal["ACCEPTED"] = "ACCEPTED"


class Done(BaseModel):
    id: UUID
    status: Literal["DONE"] = "DONE"
    result: str
    completedAt: AwareDatetime


@asynccontextmanager
async def lifespan(app: FastAPI):
    jobs: dict[UUID, Accepted | Done] = {}
    app.state.jobs = jobs

    async def on_result(message: AbstractIncomingMessage):
        async with message.process(requeue=True, ignore_processed=True):
            event = await decode(message, JobCompleted)
            if event is None:
                return
            if isinstance(jobs.get(event.id), Done):
                log.info("Duplicate result ignored id=%s", event.id)
                return
            jobs[event.id] = Done(id=event.id, result=event.result, completedAt=event.completedAt)
            log.info("Stored result id=%s", event.id)

    async with open_channel() as (channel, queues):
        app.state.channel = channel
        await queues[RESULTS].consume(on_result)
        yield


app = FastAPI(title="Jobs API", lifespan=lifespan)


@app.post("/jobs", status_code=202)
async def submit(body: JobInput, request: Request, response: Response) -> Accepted:
    task = Task(id=uuid4(), text=body.text)
    try:
        await publish(request.app.state.channel, TASKS, task)
    except CONNECTION_EXCEPTIONS as exc:
        log.warning("Task publication unconfirmed id=%s: %s", task.id, exc)
        raise HTTPException(503, "RabbitMQ не подтвердил публикацию задачи") from exc

    accepted = Accepted(id=task.id)
    # A result can arrive before the publisher receives its confirm.
    request.app.state.jobs.setdefault(task.id, accepted)
    response.headers["Location"] = f"/jobs/{task.id}"
    return accepted


@app.get("/jobs/{job_id}")
async def get_job(job_id: UUID, request: Request) -> Accepted | Done:
    job = request.app.state.jobs.get(job_id)
    if job is None:
        raise HTTPException(404, "Задача не найдена")
    return job
