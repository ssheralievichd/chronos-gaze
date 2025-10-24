import os
import json
import asyncio
from aio_pika import connect_robust, ExchangeType, IncomingMessage, RobustChannel
from dotenv import load_dotenv


load_dotenv()


RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", 5672))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "guest")
ALERT_EXCHANGE = os.getenv("RABBITMQ_ALERT_EXCHANGE", "alerts_exchange")


async def handle_alert(message: IncomingMessage):
    """Callback function to process incoming alert messages."""
    async with message.process():
        try:
            alert = json.loads(message.body.decode())
            print("="*60)
            print(f"🔥 EXTERNAL ALERT TRIGGERED ({alert['level']})")
            print(f"   Service: {alert['service_id']}")
            print(f"   Status: {alert['status']} (Latency: {alert['latency_ms']:.2f}ms)")
            print(f"   Timestamp: {alert['timestamp']}")
            print(f"   Action: Notify on-call team via {alert['level']} channel.")
            print("="*60)
        except json.JSONDecodeError:
            print(f"❌ Alerter Error: Failed to decode alert message: {message.body}")
        except Exception as e:
            print(f"❌ Alerter Critical error: {e}")


async def consume_alerts(loop: asyncio.AbstractEventLoop):
    """Establishes the alert consumer connection."""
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
        queue = await channel.declare_queue(exclusive=True)
        await queue.bind(alert_exchange)
        print(f"👂 Starting Alerter consumer, bound to exchange: {ALERT_EXCHANGE}...")
        await queue.consume(handle_alert)
        await asyncio.Future()
    except Exception as e:
        print(f"🚨 Alerter failed to start: {e}")
    finally:
        if 'connection' in locals() and connection.connected:
            await connection.close()
            print("🔌 Alerter connection closed.")


if __name__ == "__main__":
    try:
        asyncio.run(consume_alerts(asyncio.get_event_loop()))
    except KeyboardInterrupt:
        print("\nAlerter shut down gracefully.")

