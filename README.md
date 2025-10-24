# ChronosGaze: Real-Time Decentralized Microservice Health Monitor

## 🚀 Project Summary

**ChronosGaze** - monitoring system designed as a collection of decoupled Python microservices.

Instead of a traditional poll-and-store model, services publish their health status to a central message broker, where a dedicated Engine concurrently analyzes the data against dynamic, user-defined thresholds.

## 🛠️ Tech Stack

* **Core Language:** Python 3.11+
* **Web Frameworks:** **FastAPI** (Reporter & Portal)
* **Concurrency:** **`asyncio`** and **`aiohttp`** (Engine & Simulator)
* **Message Broker (Event Bus):** **RabbitMQ** (using `aio-pika`)
* **Real-Time State Store:** **Redis** (using `redis[async]`)
* **Containerization:** **Docker** and **Docker Compose**
* **Package Management:** **uv**

## 🏗️ System Architecture

The system is composed of four decoupled services and two infrastructure components:

| Component | Role | Technology | Communication |
| :--- | :--- | :--- | :--- |
| **Reporter** | **Producer / Simulator** | FastAPI, `aiohttp` | Publishes reports to RabbitMQ. |
| **Engine** | **Consumer / Analyzer** | Asyncio Worker | Consumes reports, performs anomaly detection, stores state in Redis, publishes alerts back to RabbitMQ. |
| **Portal** | **Config API** | FastAPI, Redis | Provides REST endpoints to configure thresholds and query real-time status. |
| **Alerter** | **Alert Handler** | Asyncio Worker | Consumes critical events from a Fanout Exchange, simulating notification to external systems (Slack/Email). |
| **RabbitMQ** | Message Broker | AMQP | Central event bus for all service-to-service communication. |
| **Redis** | State Store | Key-Value | High-speed storage for current service status and dynamic thresholds. |

## ⚙️ Quick Start (Docker Compose)

The entire system can be launched locally using a single command.

### Prerequisites

* Docker and Docker Compose installed.

### 1. Build and Run

From the root directory of the project

```bash
docker compose up --build -d
