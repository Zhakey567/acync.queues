import asyncio
import logging
import os
from collections import OrderedDict
from datetime import UTC, datetime
from uuid import UUID

from aio_pika.abc import AbstractIncomingMessage

from broker import RESULTS, TASKS, decode, open_channel, publish
from contracts import JobCompleted, Task

log = logging.getLogger("worker")
CACHE_SIZE = 1024


async def main():
    recent: OrderedDict[UUID, JobCompleted] = OrderedDict()
    demo_ack_delay = float(os.environ.get("DEMO_ACK_DELAY", "0"))

    async with open_channel() as (channel, queues):
        async def handle(message: AbstractIncomingMessage):
            async with message.process(requeue=True, ignore_processed=True):
                task = await decode(message, Task)
                if task is None:
                    return
                log.info("Received id=%s redelivered=%s", task.id, message.redelivered)
                event = recent.get(task.id)
                if event is None:
                    await asyncio.sleep(2.5)
                    event = JobCompleted(
                        type="JobCompleted",
                        id=task.id,
                        result=task.text.upper(),
                        completedAt=datetime.now(UTC),
                    )
                    recent[task.id] = event
                    if len(recent) > CACHE_SIZE:
                        recent.popitem(last=False)
                else:
                    recent.move_to_end(task.id)
                    log.info("Reusing completed result id=%s", task.id)

                await publish(channel, RESULTS, event)
                log.info("Result confirmed id=%s", task.id)
                if demo_ack_delay > 0 and not message.redelivered:
                    log.info("Waiting before ack id=%s", task.id)
                    await asyncio.sleep(demo_ack_delay)
            log.info("Task acknowledged id=%s", task.id)

        await queues[TASKS].consume(handle)
        log.info("Listening on %s", TASKS)
        await asyncio.Future()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    asyncio.run(main())
