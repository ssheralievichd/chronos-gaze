from pydantic import BaseModel, Field
from datetime import datetime
from typing import Literal


ServiceStatus = Literal["UP", "DOWN", "WARN"]


class HealthReport(BaseModel):
    """
    The core data model for a service health ping.
    This will be serialized to JSON and sent via the message broker.
    """
    service_id: str = Field(..., example="checkout-api-v2")
    host_id: str = Field(..., example="instance-us-east-1a")
    status: ServiceStatus
    latency_ms: float = Field(..., example=45.2)
    error_rate: float = Field(default=0.0, example=0.01)
    timestamp: datetime = Field(default_factory=datetime.utcnow)


class ThresholdConfig(BaseModel):
    """
    Model for dynamic configuration rules stored in Redis/Portal.
    """
    max_latency_ms: float = Field(default=100.0, description="Latency threshold for WARN status.")
    max_error_rate: float = Field(default=0.05, description="Error rate threshold for WARN status.")
    consecutive_failures: int = Field(default=3, description="Number of failures before changing status to DOWN.")
