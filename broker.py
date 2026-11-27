import asyncio
import logging
import os
from contextlib import asynccontextmanager
from typing import TypeVar

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage
from pydantic import BaseModel, ValidationError

from contracts import JobCompleted, Task

TASKS = "tasks"
RESULTS = "results"
Model = TypeVar("Model", bound=BaseModel)
log = logging.getLogger(__name__)


@asynccontextmanager
async def open_channel():
    connection = await aio_pika.connect_robust(os.environ["AMQP_URL"])
    try:
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        await channel.set_qos(prefetch_count=1)
        queues = {
            name: await channel.declare_queue(name, durable=True)
            for name in (TASKS, RESULTS)
        }
        yield channel, queues
    finally:
        await connection.close()


async def publish(channel: AbstractChannel, queue: str, payload: Task | JobCompleted):
    message = aio_pika.Message(
        body=payload.model_dump_json().encode("utf-8"),
        content_type="application/json",
        message_id=str(payload.id),
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
    )
    async with asyncio.timeout(5):
        await channel.default_exchange.publish(message, routing_key=queue, mandatory=True)


async def decode(message: AbstractIncomingMessage, model: type[Model]) -> Model | None:
    try:
        return model.model_validate_json(message.body)
    except ValidationError as exc:
        log.warning("Rejecting invalid %s: %s", model.__name__, exc.errors(include_input=False))
        await message.reject(requeue=False)
        return None
