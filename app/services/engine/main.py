import os
import json
import asyncio
from typing import Any
from aio_pika import connect_robust, IncomingMessage, RobustChannel
from redis.asyncio import Redis
from dotenv import load_dotenv

load_dotenv() 
from app.models import HealthReport, ServiceStatus, ThresholdConfig


ALERT_EXCHANGE_OBJ: Any | None = None
ALERT_EXCHANGE = os.getenv("RABBITMQ_ALERT_EXCHANGE", "alerts_exchange")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", 5672))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "guest")
HEALTH_QUEUE = os.getenv("RABBITMQ_HEALTH_QUEUE", "health_reports")

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
REDIS_CLIENT: Redis | None = None


async def connect_redis():
    global REDIS_CLIENT
    REDIS_CLIENT = Redis(host=REDIS_HOST, port=REDIS_PORT)
    try:
        await REDIS_CLIENT.ping()
        print(f"✅ Connected to Redis at {REDIS_HOST}:{REDIS_PORT}")
    except Exception as e:
        print(f"🚨 Failed to connect to Redis: {e}")
        REDIS_CLIENT = None


async def store_latest_state(report: HealthReport):
    """Stores the latest aggregated status and metrics in Redis."""
    if not REDIS_CLIENT:
        print("🔴 Cannot store data: Redis connection is down.")
        return

    key = f"CHRONOS:STATE:{report.service_id}"
    await REDIS_CLIENT.set(key, report.model_dump_json())
    await REDIS_CLIENT.hset(
        "CHRONOS:SUMMARY", 
        report.service_id, 
        f"{report.status}|{report.timestamp.isoformat()}|{report.latency_ms:.2f}ms"
    )
    print(f"💾 Stored new state for {report.service_id}: {report.status} ({report.latency_ms:.2f}ms)")


async def publish_alert(report: HealthReport):
    """Publishes a critical alert to the FANOUT exchange."""
    global ALERT_EXCHANGE

    if not ALERT_EXCHANGE_OBJ:
        print("🔴 Cannot publish alert: Alert Exchange not initialized.")
        return

    alert_message = {
        "service_id": report.service_id,
        "status": report.status,
        "latency_ms": report.latency_ms,
        "timestamp": report.timestamp.isoformat(),
        "level": "CRITICAL" if report.status == "DOWN" else "WARNING"
    }

    body = json.dumps(alert_message).encode('utf-8')

    message = Message(
        body,
        content_type='application/json',
        delivery_mode=2 
    )

    await ALERT_EXCHANGE_OBJ.publish(message, routing_key="") # Routing key is ignored for FANOUT
    print(f"🚨 ALERT PUBLISHED: {report.service_id} changed to {report.status}")


async def process_report(message: IncomingMessage):
    async with message.process():
        try:
            report_data = json.loads(message.body.decode())
            report = HealthReport.model_validate(report_data)
            config = await get_threshold_config(report.service_id)
            new_status: ServiceStatus = report.status

            if report.status == "UP":
                if report.latency_ms > config.max_latency_ms:
                    new_status = "WARN"
                    print(f"🟡 WARN: Latency {report.latency_ms:.2f}ms > {config.max_latency_ms}ms threshold.")

                elif report.error_rate > config.max_error_rate:
                    new_status = "WARN"
                    print(f"🟡 WARN: Error Rate {report.error_rate*100:.2f}% > {config.max_error_rate*100:.2f}% threshold.")

                # NOTE: For the "consecutive_failures" rule, we would need to store a time-series 
                # (e.g., in a Redis List or TimeSeries module) and check the last N entries. 
                # For simplicity here, we rely on immediate metric violations for WARN.
            report.status = new_status
            if new_status in ["WARN", "DOWN"]:
                await publish_alert(report)

            await store_latest_state(report)
        except Exception as e:
            print(f"❌ Critical error processing message: {e}")


async def consume_messages(loop: asyncio.AbstractEventLoop):
    """Establishes the RabbitMQ consumer connection and loop."""
    global ALERT_EXCHANGE_OBJ

    try:
        connection = await connect_robust(
            host=RABBITMQ_HOST,
            port=RABBITMQ_PORT,
            login=RABBITMQ_USER,
            password=RABBITMQ_PASS,
            loop=loop
        )
        channel: RobustChannel = await connection.channel()
        alert_exchange = await channel.declare_exchange(
            ALERT_EXCHANGE, 
            ExchangeType.FANOUT, 
            durable=True
        )
        print(f"✅ Alert Exchange '{ALERT_EXCHANGE}' declared.")
        await channel.set_qos(prefetch_count=10) 
        queue = await channel.declare_queue(HEALTH_QUEUE, durable=True)
        print(f"👂 Starting consumer for queue: {HEALTH_QUEUE}...")
        await queue.consume(process_report)
        print("Engine is running. Press CTRL+C to stop.")
        await asyncio.Future()
    except Exception as e:
        print(f"🚨 Consumer failed to start or encountered an error: {e}")
    finally:
        if 'connection' in locals() and connection.connected:  # type: ignore
            await connection.close()  # type: ignore
            print("🔌 RabbitMQ connection closed.")


async def get_threshold_config(service_id: str) -> ThresholdConfig:
    """Retrieves the dynamic threshold configuration from Redis or returns default."""
    if not REDIS_CLIENT:
        print("🔴 Warning: Using default thresholds because Redis is down.")
        return ThresholdConfig() # Returns the default configuration

    config_key = f"CHRONOS:CONFIG:{service_id}"
    raw_config = await REDIS_CLIENT.get(config_key)

    if raw_config:
        config_data = json.loads(raw_config.decode())
        return ThresholdConfig.model_validate(config_data)

    return ThresholdConfig()


async def main():
    await connect_redis()
    if REDIS_CLIENT:
        loop = asyncio.get_running_loop()
        await consume_messages(loop)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nEngine shut down gracefully.")

