import os
import json
from fastapi import FastAPI, HTTPException
from redis.asyncio import Redis
from dotenv import load_dotenv
from app.models import ThresholdConfig, HealthReport


load_dotenv()
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
REDIS_CLIENT: Redis | None = None

app = FastAPI(title="ChronosGaze Configuration Portal")


async def connect_redis():
    global REDIS_CLIENT
    REDIS_CLIENT = Redis(host=REDIS_HOST, port=REDIS_PORT)
    try:
        await REDIS_CLIENT.ping()
        print("✅ Portal connected to Redis.")
    except Exception as e:
        print(f"🚨 Portal failed to connect to Redis: {e}")
        REDIS_CLIENT = None
        raise


@app.on_event("startup")
async def startup_event():
    try:
        await connect_redis()
    except:
        pass


@app.post("/config/threshold/{service_id}", status_code=200)
async def set_threshold(service_id: str, config: ThresholdConfig):
    """Dynamically set the health check thresholds for a specific service."""
    if not REDIS_CLIENT:
        raise HTTPException(status_code=503, detail="Redis client is unavailable.")

    config_key = f"CHRONOS:CONFIG:{service_id}"
    await REDIS_CLIENT.set(config_key, config.model_dump_json())
    return {"status": "success", "message": f"Thresholds set for {service_id}"}


@app.get("/status/{service_id}", response_model=HealthReport | None)
async def get_latest_status(service_id: str):
    """Retrieve the latest real-time health report for a service."""
    if not REDIS_CLIENT:
        raise HTTPException(status_code=503, detail="Redis client is unavailable.")

    state_key = f"CHRONOS:STATE:{service_id}"
    raw_report = await REDIS_CLIENT.get(state_key)

    if raw_report:
        report_data = json.loads(raw_report.decode())
        return HealthReport.model_validate(report_data)

    return None

