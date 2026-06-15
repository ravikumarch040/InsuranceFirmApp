# Insurance Platform — System Design

**Python Developer Contract Role**
Technologies: FastAPI · Azure Durable Functions · Redis · WebSockets · Streamlit · OpenShift · Azure

---

## 1. Executive Summary

This document describes the architecture of a cloud-native insurance backend platform built with Python. The system processes insurance policies, claims, and underwriting workflows across Azure and OpenShift environments, with real-time bidirectional communication between internal dashboards and backend services.

**Core design principles:**
- Async-first: every I/O-bound operation is non-blocking; CPU-bound work is offloaded to process pools
- Event-driven: state changes propagate through Redis pub/sub and WebSocket broadcasts
- Auditability: every mutation is logged for regulatory compliance
- Resilience: long-running workflows survive infrastructure restarts via Durable Functions event sourcing

---

## 2. Architecture Overview

The system is organised into five horizontal layers:

```
┌─────────────────────────────────────────────────────────────────┐
│  CLIENT LAYER                                                   │
│  Streamlit UI · Claims Dashboard · Underwriting Portal          │
│  External Partners (REST / mTLS)                                │
└───────────────────────────┬─────────────────────────────────────┘
                            │ HTTP / WebSocket
┌───────────────────────────▼─────────────────────────────────────┐
│  API GATEWAY LAYER  — FastAPI on OpenShift                      │
│  Auth Middleware · Route Handlers · WS Manager · Rate Limiter   │
└───────────┬───────────────┬───────────────┬─────────────────────┘
            │               │               │
┌───────────▼───────────────▼───────────────▼─────────────────────┐
│  CORE SERVICES LAYER                                             │
│  Policy Service · Claims Service · Risk Service · Notifications  │
└───────────────────────────┬─────────────────────────────────────┘
                            │ triggers orchestrator
┌───────────────────────────▼─────────────────────────────────────┐
│  ASYNC PROCESSING LAYER  — Azure Durable Functions               │
│  Orchestrator Fn · Activity Fns · Entity Fns · Service Bus       │
└───────────────────────────┬─────────────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────────────┐
│  INFRASTRUCTURE LAYER                                            │
│  Azure AKS · OpenShift · PostgreSQL · Cosmos DB · Redis Cache   │
└─────────────────────────────────────────────────────────────────┘

                    ┌──────────────────┐
                    │  Redis Backbone  │  ← shared across layers
                    │  Cache · Pub/Sub │
                    │  Rate Limit      │
                    └──────────────────┘
```

---

## 3. Layer-by-Layer Design

### 3.1 Client Layer

| Client | Transport | Purpose |
|--------|-----------|---------|
| Streamlit UI | HTTP + WebSocket | Internal analytics and claims dashboard |
| Claims Dashboard | WebSocket | Real-time claim status updates for adjusters |
| Underwriting Portal | HTTP REST | Policy creation and approval workflows |
| External Partners | REST / mTLS | Third-party integrations (solicitors, garages, hospitals) |

**Design notes:**
- Streamlit is kept as a thin presentation layer; all business logic lives in FastAPI
- External partners authenticate via mutual TLS with client certificates managed in Azure API Management
- WebSocket clients authenticate during the HTTP upgrade handshake (JWT in header)

---

### 3.2 API Gateway Layer — FastAPI on OpenShift

FastAPI serves as the single entry point for all clients. Deployed as a containerised service on OpenShift with 3–4 replicas behind a load balancer.

#### 3.2.1 Authentication Middleware

```python
from fastapi import Depends, HTTPException
from fastapi.security import OAuth2PasswordBearer
import jwt

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/token")

async def require_auth(token: str = Depends(oauth2_scheme)) -> User:
    try:
        payload = jwt.decode(token, settings.AZURE_AD_PUBLIC_KEY, algorithms=["RS256"])
        return User(**payload)
    except jwt.ExpiredSignatureError:
        raise HTTPException(401, "Token expired")
    except jwt.InvalidTokenError:
        raise HTTPException(401, "Invalid token")
```

**Insurance compliance note:** Every authenticated user's identity is attached to a request context and injected into the audit log dependency — developers cannot bypass this.

#### 3.2.2 Route Handlers with Dependency Injection

```python
from fastapi import APIRouter, Depends
from .dependencies import get_redis, get_db, require_auth, audit_log

router = APIRouter(prefix="/policies", tags=["policies"])

@router.get("/{policy_id}", response_model=PolicyResponse)
async def get_policy(
    policy_id: str,
    cache: Redis = Depends(get_redis),
    db: AsyncSession = Depends(get_db),
    user: User = Depends(require_auth),
    _audit: None = Depends(audit_log),     # always fires
) -> PolicyResponse:
    cached = await cache.get(f"policy:{policy_id}")
    if cached:
        return PolicyResponse.parse_raw(cached)
    policy = await db.get(Policy, policy_id)
    if not policy:
        raise HTTPException(404, "Policy not found")
    await cache.setex(f"policy:{policy_id}", 300, policy.json())
    return policy
```

#### 3.2.3 WebSocket Connection Manager

```python
from fastapi import WebSocket
from fastapi.websockets import WebSocketDisconnect
import asyncio

class ConnectionManager:
    def __init__(self):
        self.connections: dict[str, WebSocket] = {}

    async def connect(self, ws: WebSocket, client_id: str):
        await ws.accept()
        self.connections[client_id] = ws

    def disconnect(self, client_id: str):
        self.connections.pop(client_id, None)

    async def broadcast(self, event: dict):
        dead = []
        for cid, ws in self.connections.items():
            try:
                await ws.send_json(event)
            except WebSocketDisconnect:
                dead.append(cid)
        for cid in dead:
            self.disconnect(cid)

manager = ConnectionManager()

# Redis pub/sub subscriber — runs as background task on startup
async def redis_subscriber(redis: Redis):
    pubsub = redis.pubsub()
    await pubsub.subscribe("claim:updates", "policy:invalidated")
    async for message in pubsub.listen():
        if message["type"] == "message":
            await manager.broadcast(json.loads(message["data"]))
```

**Multi-instance note:** With 4 FastAPI replicas on OpenShift, each instance has its own in-memory `ConnectionManager`. Redis pub/sub ensures a claim update published by any instance (or by a Durable Function) reaches all connected WebSocket clients regardless of which pod they are connected to.

#### 3.2.4 Rate Limiting

```python
async def check_rate_limit(api_key: str, redis: Redis, limit: int = 1000):
    key = f"ratelimit:{api_key}"
    count = await redis.incr(key)
    if count == 1:
        await redis.expire(key, 60)   # 60-second rolling window
    if count > limit:
        raise HTTPException(429, "Rate limit exceeded")
```

---

### 3.3 Core Services Layer

Each domain service follows a consistent pattern: route handler → service class → repository → database, with Redis cache-aside at the service layer.

#### Domain Services

| Service | Responsibility | Key Patterns |
|---------|---------------|--------------|
| Policy Service | CRUD, validation, product catalogue | Cache-aside, event-driven invalidation |
| Claims Service | Intake, routing, status tracking | Triggers Durable orchestrator, publishes WS events |
| Risk Service | ML scoring, fraud detection | CPU offload to ProcessPoolExecutor |
| Notification Service | WS broadcast, email, SMS | Redis pub/sub fanout |

#### 3.3.1 CPU-Bound Risk Scoring

```python
import asyncio
from concurrent.futures import ProcessPoolExecutor

# Module-level executor — shared across all requests
_executor = ProcessPoolExecutor(max_workers=4)

def compute_risk_score(claim_data: dict) -> float:
    """Pure CPU work — runs in a separate process, bypasses GIL."""
    model = load_actuarial_model()
    return model.predict(claim_data)

async def score_claim(claim: Claim) -> RiskScore:
    loop = asyncio.get_event_loop()
    # Offload to process pool — event loop stays free
    score = await loop.run_in_executor(
        _executor,
        compute_risk_score,
        claim.dict()
    )
    return RiskScore(value=score, claim_id=claim.id)
```

**Why ProcessPoolExecutor and not ThreadPoolExecutor:** Python's GIL (Global Interpreter Lock) prevents true CPU parallelism with threads. For actuarial calculations and ML inference, separate processes are required to utilise multiple CPU cores. FastAPI's `run_in_executor` bridges the sync world of multiprocessing with the async world of the event loop.

---

### 3.4 Async Processing Layer — Azure Durable Functions

Long-running workflows (claims processing, underwriting approvals) are handled by Azure Durable Functions. These survive infrastructure restarts via event sourcing on Azure Storage.

#### 3.4.1 Claims Workflow Diagram

```
POST /claims/submit
        │
        ▼
[FastAPI] → 202 Accepted + task_id
        │
        ▼
[Orchestrator Function] ← deterministic, replays from history log
        │
        ├──── call_activity("ingest_docs")  ──┐
        ├──── call_activity("score_risk")   ──┼── parallel fan-out
        └──── call_activity("check_fraud")  ──┘
                                               │ fan-in (task_all)
                                               ▼
                                    Risk score > threshold?
                                      │              │
                                    No               Yes
                                      │              │
                               Auto-settle    waitForExternalEvent("Approved")
                                      │         (adjuster approves in portal)
                                      └────┬───┘
                                           │
                                    call_activity("notify")
                                           │
                                    Redis pub/sub → WebSocket → Streamlit UI
```

#### 3.4.2 Orchestrator Function

```python
import azure.durable_functions as df

async def claims_orchestrator(context: df.DurableOrchestrationContext):
    claim_id: str = context.get_input()

    # Fan-out: run three activity functions in parallel
    results = yield context.task_all([
        context.call_activity("IngestDocuments", claim_id),
        context.call_activity("ScoreRisk", claim_id),
        context.call_activity("CheckFraud", claim_id),
    ])

    doc_result, risk_result, fraud_result = results

    # Decision: auto-approve or route to adjuster
    if risk_result["score"] > settings.MANUAL_REVIEW_THRESHOLD:
        # Suspend — resumes when portal sends the external event
        approval = yield context.wait_for_external_event("ClaimApproved")
        if not approval.get("approved"):
            yield context.call_activity("RejectClaim", claim_id)
            return

    yield context.call_activity("SettleClaim", {
        "claim_id": claim_id,
        "docs": doc_result,
        "score": risk_result["score"],
    })
    yield context.call_activity("NotifyStakeholders", claim_id)

main = df.Orchestrator.create(claims_orchestrator)
```

**Key determinism rule:** The orchestrator function must be deterministic and must not perform I/O directly (no HTTP calls, no database queries, no `datetime.now()`). It only calls activity functions and reads from its history. Durable Functions replays the orchestrator from the event log when resuming, so any non-deterministic code produces incorrect results.

#### 3.4.3 Activity Function Example

```python
import azure.functions as func
import azure.durable_functions as df

async def score_risk_activity(claim_id: str) -> dict:
    """Activity functions CAN be non-deterministic — they do real work."""
    claim = await db.get_claim(claim_id)
    score = await risk_service.compute_score(claim)
    await db.update_claim_score(claim_id, score)
    return {"claim_id": claim_id, "score": score}

main = func.FunctionApp()
```

#### 3.4.4 Entity Function — Stateful Claim State Machine

```python
async def claim_entity(context: df.DurableEntityContext):
    state = context.get_state(lambda: {"status": "submitted", "history": []})
    operation = context.operation_name

    if operation == "advance":
        new_status = context.get_input()
        state["history"].append({
            "from": state["status"],
            "to": new_status,
            "at": context.current_utc_datetime.isoformat()
        })
        state["status"] = new_status

    elif operation == "get":
        context.set_result(state)

    context.set_state(state)

main = df.Entity.create(claim_entity)
```

---

### 3.5 Redis — Shared Backbone

Redis serves three distinct purposes in this platform:

#### 3.5.1 Cache-Aside Pattern

```python
async def get_product_catalogue(redis: Redis, db: AsyncSession) -> list[Product]:
    cached = await redis.get("catalogue:all")
    if cached:
        return json.loads(cached)

    products = await db.execute(select(Product).where(Product.active == True))
    result = [p.dict() for p in products.scalars()]

    # Cache for 5 minutes — product catalogue changes infrequently
    await redis.setex("catalogue:all", 300, json.dumps(result))
    return result
```

#### 3.5.2 Event-Driven Cache Invalidation

```python
# Publisher — called when a policy is updated
async def invalidate_policy_cache(policy_id: str, redis: Redis):
    await redis.delete(f"policy:{policy_id}")
    # All FastAPI pods subscribed to this channel will clear their caches
    await redis.publish("policy:invalidated", json.dumps({"policy_id": policy_id}))

# Subscriber — runs on each FastAPI pod startup
async def handle_invalidation(message: dict):
    policy_id = message["policy_id"]
    await redis.delete(f"policy:{policy_id}")
    logger.info(f"Cache cleared for policy {policy_id}")
```

#### 3.5.3 WebSocket Event Fanout

```python
# Durable Function activity publishes claim update
async def notify_stakeholders(claim_id: str, redis: Redis):
    event = {
        "type": "claim_update",
        "claim_id": claim_id,
        "status": "settled",
        "timestamp": datetime.utcnow().isoformat()
    }
    await redis.publish("claim:updates", json.dumps(event))
    # Each FastAPI pod's Redis subscriber broadcasts to its local WS clients
```

#### Cache TTL Strategy

| Data Type | TTL | Rationale |
|-----------|-----|-----------|
| Product catalogue | 300s | Changes via admin action, not frequent |
| Policy summary | 300s | Readable stale, invalidated on mutation |
| Claim status | 10s | Near-real-time required for adjusters |
| User session | 3600s | Re-auth interval |
| Rate limit window | 60s | Rolling 1-minute window |

---

### 3.6 Streamlit UI Layer

Streamlit provides internal dashboards for claims analysts and underwriters. It is kept intentionally thin — a display and interaction layer only.

#### 3.6.1 Policy Dashboard

```python
import streamlit as st
import httpx

@st.cache_data(ttl=300)
def fetch_policy_summary(policy_id: str, token: str) -> dict:
    r = httpx.get(
        f"{settings.API_BASE}/policies/{policy_id}/summary",
        headers={"Authorization": f"Bearer {token}"}
    )
    r.raise_for_status()
    return r.json()

def policy_page():
    st.title("Policy overview")
    policy_id = st.text_input("Policy ID")

    if policy_id:
        with st.spinner("Loading..."):
            data = fetch_policy_summary(policy_id, st.session_state.token)
        st.metric("Premium", f"£{data['premium']:,.2f}")
        st.metric("Status", data["status"])
        st.json(data["coverage_summary"])
```

#### 3.6.2 Real-Time Claims Board

```python
import threading, websockets, asyncio, json

def start_ws_listener():
    """Runs in a background thread so Streamlit's main thread stays free."""
    async def listen():
        uri = f"ws://{settings.API_BASE}/ws/claims"
        async with websockets.connect(uri, extra_headers={
            "Authorization": f"Bearer {st.session_state.token}"
        }) as ws:
            async for message in ws:
                event = json.loads(message)
                st.session_state.latest_event = event
                # Trigger Streamlit rerun to refresh the UI
                st.rerun()

    asyncio.run(listen())

def claims_board():
    if "ws_started" not in st.session_state:
        st.session_state.ws_started = True
        t = threading.Thread(target=start_ws_listener, daemon=True)
        t.start()

    event = st.session_state.get("latest_event")
    if event:
        st.info(f"Claim {event['claim_id']} → {event['status']}")
```

---

## 4. Project Structure

```
insurance-platform/
│
├── api/                          # FastAPI application
│   ├── main.py                   # App factory, middleware, router registration
│   ├── core/
│   │   ├── config.py             # Settings (Pydantic BaseSettings)
│   │   ├── auth.py               # JWT / Azure AD validation
│   │   ├── redis.py              # aioredis client factory
│   │   ├── database.py           # Async SQLAlchemy session factory
│   │   └── audit.py              # Audit log dependency
│   ├── middleware/
│   │   ├── rate_limit.py         # Redis token bucket
│   │   └── logging.py            # Structured JSON logging
│   ├── websockets/
│   │   ├── manager.py            # ConnectionManager
│   │   └── subscriber.py         # Redis pub/sub background task
│   ├── domains/
│   │   ├── policies/
│   │   │   ├── router.py
│   │   │   ├── schemas.py        # Pydantic models
│   │   │   ├── service.py        # Business logic
│   │   │   └── repository.py     # DB access
│   │   ├── claims/
│   │   │   ├── router.py
│   │   │   ├── schemas.py
│   │   │   ├── service.py
│   │   │   └── repository.py
│   │   ├── risk/
│   │   │   ├── router.py
│   │   │   ├── scorer.py         # CPU-bound ML scoring
│   │   │   └── executor.py       # ProcessPoolExecutor setup
│   │   └── notifications/
│   │       ├── service.py
│   │       └── templates/
│   └── tests/
│       ├── conftest.py
│       ├── test_policies.py
│       └── test_claims.py
│
├── functions/                    # Azure Durable Functions
│   ├── host.json
│   ├── local.settings.json
│   ├── orchestrators/
│   │   └── claims_orchestrator/
│   │       ├── __init__.py
│   │       └── function.json
│   ├── activities/
│   │   ├── ingest_documents/
│   │   ├── score_risk/
│   │   ├── check_fraud/
│   │   ├── settle_claim/
│   │   └── notify_stakeholders/
│   └── entities/
│       └── claim_entity/
│
├── dashboard/                    # Streamlit application
│   ├── app.py                    # Entry point
│   ├── pages/
│   │   ├── 1_policies.py
│   │   ├── 2_claims_board.py
│   │   └── 3_underwriting.py
│   ├── components/
│   │   └── ws_listener.py
│   └── utils/
│       ├── api_client.py
│       └── auth.py
│
├── infrastructure/
│   ├── openshift/
│   │   ├── deployment.yaml       # FastAPI deployment (non-root UID)
│   │   ├── service.yaml
│   │   ├── route.yaml            # OpenShift Route (not Ingress)
│   │   └── buildconfig.yaml
│   ├── azure/
│   │   ├── main.bicep            # AKS, Redis, Cosmos, Key Vault
│   │   └── functions.bicep       # Durable Functions infrastructure
│   └── docker/
│       ├── Dockerfile.api        # Multi-stage FastAPI image
│       └── Dockerfile.dashboard  # Streamlit image
│
├── docker-compose.yml            # Local dev: API + Redis + PostgreSQL
└── requirements/
    ├── base.txt
    ├── api.txt
    └── dev.txt
```

---

## 5. Infrastructure & Deployment

### 5.1 OpenShift Deployment (FastAPI)

```yaml
# openshift/deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: insurance-api
spec:
  replicas: 4
  selector:
    matchLabels:
      app: insurance-api
  template:
    metadata:
      labels:
        app: insurance-api
    spec:
      securityContext:
        runAsNonRoot: true          # OpenShift SCC requirement
        runAsUser: 1001
        fsGroup: 1001
      containers:
      - name: api
        image: registry.company.com/insurance/api:latest
        ports:
        - containerPort: 8000
        env:
        - name: REDIS_URL
          valueFrom:
            secretKeyRef:
              name: insurance-secrets
              key: redis-url
        - name: AZURE_AD_TENANT_ID
          valueFrom:
            secretKeyRef:
              name: insurance-secrets
              key: azure-tenant-id
        resources:
          requests:
            cpu: "500m"
            memory: "512Mi"
          limits:
            cpu: "2000m"
            memory: "2Gi"
        livenessProbe:
          httpGet:
            path: /health
            port: 8000
          initialDelaySeconds: 15
          periodSeconds: 10
        readinessProbe:
          httpGet:
            path: /ready
            port: 8000
          initialDelaySeconds: 5
          periodSeconds: 5
---
apiVersion: route.openshift.io/v1
kind: Route
metadata:
  name: insurance-api
spec:
  tls:
    termination: edge
    insecureEdgeTerminationPolicy: Redirect
  to:
    kind: Service
    name: insurance-api
```

**Key OpenShift differences from plain Kubernetes:**
- `Route` replaces Kubernetes `Ingress` for external traffic
- Security Context Constraints (SCC) enforce non-root container execution by default
- `runAsUser: 1001` must be set explicitly; the Dockerfile `USER` directive must match
- BuildConfig enables source-to-image CI triggered from Git push
- Tekton pipelines replace Jenkins for CI/CD

### 5.2 Multi-Stage Dockerfile (FastAPI)

```dockerfile
# Stage 1: build dependencies
FROM python:3.11-slim AS builder
WORKDIR /app
COPY requirements/base.txt requirements/api.txt ./
RUN pip install --user --no-cache-dir -r api.txt

# Stage 2: runtime image (minimal)
FROM python:3.11-slim AS runtime
WORKDIR /app

# Non-root user for OpenShift SCC compliance
RUN groupadd -r appgroup && useradd -r -g appgroup -u 1001 appuser

COPY --from=builder /root/.local /home/appuser/.local
COPY api/ ./api/
RUN chown -R appuser:appgroup /app

USER 1001
ENV PATH=/home/appuser/.local/bin:$PATH

EXPOSE 8000
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000", \
     "--workers", "1", "--loop", "uvloop"]
```

---

## 6. Security Design

| Concern | Approach |
|---------|----------|
| Authentication | Azure AD OAuth 2.0 / OIDC · JWT RS256 |
| API authorisation | FastAPI `Depends(require_auth)` + RBAC roles in JWT claims |
| Secrets management | Azure Key Vault · OpenShift Secrets (never plain-text env vars) |
| Transport security | TLS terminated at OpenShift Route · mTLS for partner integrations |
| Container security | Non-root UID 1001 · read-only root filesystem · no privileged containers |
| Data at rest | Azure Redis Cache with encryption at rest enabled · Cosmos DB encryption |
| Rate limiting | Redis token bucket per API key — 1,000 req/min default |
| Audit trail | Every mutation logged with user identity, timestamp, before/after state |
| WebSocket auth | JWT validated during HTTP upgrade handshake |

---

## 7. Observability

```python
# Structured logging on every request
import structlog

logger = structlog.get_logger()

@app.middleware("http")
async def log_requests(request: Request, call_next):
    start = time.time()
    response = await call_next(request)
    duration_ms = round((time.time() - start) * 1000)
    logger.info(
        "request",
        method=request.method,
        path=request.url.path,
        status=response.status_code,
        duration_ms=duration_ms,
        user=getattr(request.state, "user_id", "anonymous"),
    )
    return response
```

**Monitoring stack:**
- Azure Monitor + Log Analytics for Durable Functions and AKS
- OpenShift built-in Prometheus + Grafana for FastAPI pod metrics
- Custom metrics: claims throughput, WS connection count, Redis hit/miss ratio, risk scorer queue depth

---

## 8. Key Design Decisions & Rationale

### Decision 1: ProcessPoolExecutor for risk scoring, not ThreadPoolExecutor
Python's GIL prevents CPU parallelism with threads. Actuarial models run in separate processes, bypassing the GIL entirely. `asyncio.run_in_executor` bridges the process pool with the async event loop without blocking other requests.

### Decision 2: Redis pub/sub for WebSocket fanout
With 4 FastAPI replicas on OpenShift, each pod has its own `ConnectionManager`. Without a shared message bus, a Durable Function completing on one pod would only notify clients connected to that pod. Redis pub/sub ensures every pod broadcasts claim updates to its local WebSocket clients.

### Decision 3: Durable Functions `waitForExternalEvent` for human approval
Complex claims may sit with an adjuster for days. Standard async tasks would time out or consume memory. Durable Functions suspends the orchestrator cheaply (state serialised to Azure Storage) and resumes exactly where it left off when the adjuster submits an approval decision through the portal.

### Decision 4: Streamlit as thin display layer only
All business logic, validation, and data access lives in FastAPI. Streamlit only calls API endpoints and renders responses. This keeps the Streamlit codebase maintainable, makes the API independently testable, and allows other clients (mobile, partner portals) to reuse the same API without duplicating logic.

### Decision 5: Event-driven Redis cache invalidation over TTL-only
Policy data accuracy is a regulatory requirement. TTL-only caching allows stale data to be served for up to 5 minutes after a change. Event-driven invalidation via Redis pub/sub ensures all pods clear affected keys immediately when a policy is updated, while the TTL acts as a fallback safety net.

---

## 9. Local Development Setup

```yaml
# docker-compose.yml
services:
  api:
    build:
      context: .
      dockerfile: docker/Dockerfile.api
      target: runtime
    ports:
      - "8000:8000"
    environment:
      - DATABASE_URL=postgresql+asyncpg://dev:dev@db:5432/insurance
      - REDIS_URL=redis://redis:6379/0
      - AZURE_AD_TENANT_ID=local-dev-bypass
    depends_on:
      - db
      - redis
    volumes:
      - ./api:/app/api      # hot reload in dev

  dashboard:
    build:
      context: .
      dockerfile: docker/Dockerfile.dashboard
    ports:
      - "8501:8501"
    environment:
      - API_BASE=http://api:8000
    depends_on:
      - api

  db:
    image: postgres:15-alpine
    environment:
      POSTGRES_USER: dev
      POSTGRES_PASSWORD: dev
      POSTGRES_DB: insurance
    ports:
      - "5432:5432"

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
    command: redis-server --appendonly yes
```

**Start locally:**
```bash
docker compose up --build
# API:       http://localhost:8000/docs
# Dashboard: http://localhost:8501
# Redis CLI: docker compose exec redis redis-cli
```

---

## 10. Technology Reference Summary

| Technology | Version | Role | Key Pattern |
|-----------|---------|------|-------------|
| FastAPI | 0.111+ | API gateway + WS server | Dependency injection, Pydantic v2 |
| Python | 3.11 | Runtime | asyncio, ProcessPoolExecutor |
| Azure Durable Functions | v2 | Long-running workflows | Orchestrator/activity/entity pattern |
| Redis (aioredis) | 7.x | Cache + pub/sub + rate limit | Cache-aside, event-driven invalidation |
| WebSockets | (FastAPI built-in) | Real-time bidirectional comms | ConnectionManager + Redis fanout |
| Streamlit | 1.35+ | Internal dashboards | st.cache_data, session state, WS listener |
| OpenShift | 4.x | Container orchestration | Routes, SCC, BuildConfig |
| Azure AKS | - | Managed Kubernetes | Horizontal pod autoscaling |
| PostgreSQL | 15 | Policy and user data | Async SQLAlchemy |
| Cosmos DB | - | Claims documents | Schema-flexible, globally distributed |
| Azure Service Bus | - | Durable task queue | Dead-letter queue, retry policy |

---

*Document generated for insurance firm Python Developer contract role.*
*Architecture designed by Ravindra K. — Principal Engineer, Hyderabad.*
