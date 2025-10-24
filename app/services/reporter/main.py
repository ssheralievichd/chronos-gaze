import os
import aiohttp
import asyncio
from datetime import datetime
from fastapi import FastAPI, HTTPException
from aio_pika import connect_robust, Connection, Message, RobustChannel
from aio_pika.exceptions import ChannelClosed, ConnectionClosed

from app.models import HealthReport


SIMULATED_TARGETS = [
    "http://api-a.local:8080/status", 
    "http://api-b.local:8081/status", 
    "http://api-c.local:8082/status",
    "http://api-d.local:8083/status", # Simulating a slow service
]
RABBITMQ_CONN: Connection | None = None
RABBITMQ_CHANNEL: RobustChannel | None = None
HEALTH_QUEUE = os.getenv("RABBITMQ_HEALTH_QUEUE", "health_reports")
app = FastAPI(title="ChronosGaze Reporter Service")


async def connect_rabbitmq():
    """Initializes the robust, asynchronous connection to RabbitMQ."""
    global RABBITMQ_CONN, RABBITMQ_CHANNEL
    try:
        RABBITMQ_CONN = await connect_robust(
            host=os.getenv("RABBITMQ_HOST", "localhost"),
            port=int(os.getenv("RABBITMQ_PORT", 5672)),
            login=os.getenv("RABBITMQ_USER", "guest"),
            password=os.getenv("RABBITMQ_PASS", "guest")
        )
        RABBITMQ_CHANNEL = await RABBITMQ_CONN.channel()
        await RABBITMQ_CHANNEL.declare_queue(HEALTH_QUEUE, durable=True)
        print(f"✅ Connected to RabbitMQ. Queue '{HEALTH_QUEUE}' declared.")
    except (ConnectionClosed, ChannelClosed) as e:
        print(f"🚨 RabbitMQ connection failed during startup: {e}")
        RABBITMQ_CONN = None
        RABBITMQ_CHANNEL = None


async def check_single_target(session: aiohttp.ClientSession, url: str):
    """Performs an asynchronous health check on a single URL."""
    service_id = url.split('/')[2].split('.')[0]
    
    start_time = datetime.utcnow()
    status: ServiceStatus = "DOWN"
    latency_ms: float = 0.0

    try:
        async with session.get(url, timeout=2) as response:
            latency_ms = (datetime.utcnow() - start_time).total_seconds() * 1000
            if response.status == 200:
                status = "UP"
            else:
                status = "DOWN"
    except (aiohttp.ClientError, asyncio.TimeoutError):
        latency_ms = (datetime.utcnow() - start_time).total_seconds() * 1000
        status = "DOWN"

    report = HealthReport(
        service_id=service_id,
        host_id="Simulator-A",
        status=status,
        latency_ms=latency_ms,
        error_rate=0.0
    )
    await submit_health_report(report) 
    print(f"🔍 [Simulator] Checked {service_id}: {status} ({latency_ms:.2f}ms)")


async def run_concurrent_checks():
    """Uses asyncio.TaskGroup to concurrently check all targets."""
    while True:
        print("\n--- Starting Concurrent Health Checks ---")
        async with aiohttp.ClientSession() as session:
            async with asyncio.TaskGroup() as tg:
                for target in SIMULATED_TARGETS:
                    tg.create_task(check_single_target(session, target))

        await asyncio.sleep(5)


@app.on_event("startup")
async def startup_event():
    """FastAPI startup event: Connects to RabbitMQ."""
    await connect_rabbitmq()
    await run_concurrent_checks()


@app.on_event("shutdown")
async def shutdown_event():
    """FastAPI shutdown event: Closes the RabbitMQ connection gracefully."""
    if RABBITMQ_CONN:
        print("🔌 Closing RabbitMQ connection...")
        await RABBITMQ_CONN.close()
        print("✅ Connection closed.")


@app.post("/health/report", status_code=202)
async def submit_health_report(report: HealthReport):
    """
    Accepts a HealthReport and publishes it to the message queue.
    Returns 202 Accepted because the processing happens asynchronously.
    """
    if not RABBITMQ_CHANNEL:
        raise HTTPException(
            status_code=503,
            detail="Message broker is unavailable. Report failed to queue."
        )

    body = report.model_dump_json().encode('utf-8')
    message = Message(
        body,
        content_type='application/json',
        delivery_mode=2 
    )
    await RABBITMQ_CHANNEL.default_exchange.publish(
        message,
        routing_key=HEALTH_QUEUE
    )
    return {"status": "accepted", "message": f"Health report for {report.service_id} queued."}

