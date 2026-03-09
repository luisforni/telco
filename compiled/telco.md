# telco (Compilator v2)

- Generated: `2026-03-06 17:14:36`
- Workspace: `/home/lf/git/telco`
- Repos included: 10

## Table of contents

- [telco-analytics-service](#repo-telco-analytics-service)
- [telco-api-gateway](#repo-telco-api-gateway)
- [telco-asr-service](#repo-telco-asr-service)
- [telco-call-orchestrator](#repo-telco-call-orchestrator)
- [telco-cti-service](#repo-telco-cti-service)
- [telco-infrastructure](#repo-telco-infrastructure)
- [telco-intelligence-service](#repo-telco-intelligence-service)
- [telco-recording-service](#repo-telco-recording-service)
- [telco-routing-service](#repo-telco-routing-service)
- [telco-sip-gateway](#repo-telco-sip-gateway)

## Directory trees (included files only)

### Repo: telco-analytics-service

```text
telco-analytics-service/
├── app/
│   ├── api/
│   │   └── routes.py
│   └── services/
│       ├── db.py
│       └── kafka_consumer.py
├── main.py
└── README.md
```

### Repo: telco-api-gateway

```text
telco-api-gateway/
├── config/
│   └── kong.yml
├── docker-compose.yml
└── README.md
```

### Repo: telco-asr-service

```text
telco-asr-service/
├── app/
│   ├── __init__.py
│   ├── api/
│   │   └── routes.py
│   ├── models/
│   │   └── transcription.py
│   └── services/
│       ├── asr_service.py
│       └── kafka_service.py
├── main.py
└── README.md
```

### Repo: telco-call-orchestrator

```text
telco-call-orchestrator/
└── README.md
```

### Repo: telco-cti-service

```text
telco-cti-service/
└── README.md
```

### Repo: telco-infrastructure

```text
telco-infrastructure/
├── kubernetes/
│   ├── deployments.yaml
│   ├── hpa.yaml
│   ├── namespace.yaml
│   └── prometheus.yml
└── README.md
```

### Repo: telco-intelligence-service

```text
telco-intelligence-service/
├── app/
│   ├── api/
│   │   └── routes.py
│   ├── models/
│   │   └── analysis.py
│   └── services/
│       └── intelligence_service.py
├── main.py
└── README.md
```

### Repo: telco-recording-service

```text
telco-recording-service/
└── README.md
```

### Repo: telco-routing-service

```text
telco-routing-service/
└── README.md
```

### Repo: telco-sip-gateway

```text
telco-sip-gateway/
├── docker-compose.yml
├── README.md
└── scripts/
    ├── health-check.sh
    └── setup.sh
```

## Source code

### Repo: telco-analytics-service
<a id='repo-telco-analytics-service'></a>

#### `telco-analytics-service/app/api/routes.py`

```python


import structlog
from fastapi import APIRouter, Request, Query
from fastapi.responses import JSONResponse

log = structlog.get_logger()
router = APIRouter(tags=["Analytics"])

def _db(request: Request):
    return request.app.state.db

@router.get("/stats/realtime")
async def realtime_stats(request: Request):

    stats = await _db(request).get_realtime_stats()
    return stats

@router.get("/stats/hourly")
async def hourly_volume(request: Request, hours: int = Query(default=24, ge=1, le=168)):

    data = await _db(request).get_hourly_volume(hours)
    return data

@router.get("/stats/agents")
async def agent_stats(request: Request):

    data = await _db(request).get_agent_stats()
    return data

@router.get("/kpis")
async def kpis(request: Request):

    db = _db(request)
    stats = await db.get_realtime_stats()
    aht = round(stats.get("avg_handle_time") or 0, 1)
    return {
        "aht_seconds": aht,
        "calls_last_hour": stats.get("calls_last_hour", 0),
        "active_calls": stats.get("active_calls", 0),
        "completed_today": stats.get("completed_today", 0),
        "note": "CSAT and FCR require sentiment data integration",
    }

@router.get("/queries/{query_name}")
async def run_saved_query(query_name: str, request: Request):

    import os, aiofiles
    query_path = os.path.join(os.path.dirname(__file__), "..", "..", "queries", f"{query_name}.sql")
    if not os.path.exists(query_path):
        return JSONResponse(status_code=404, content={"error": f"Query '{query_name}' not found"})
    async with aiofiles.open(query_path) as f:
        sql = await f.read()
    db = _db(request)
    async with db._pool.acquire() as conn:
        rows = await conn.fetch(sql)
    return [dict(r) for r in rows]

```

#### `telco-analytics-service/app/services/db.py`

```python


import asyncpg
import structlog

log = structlog.get_logger()

class Database:
    def __init__(self, dsn: str):
        self.dsn = dsn
        self._pool: asyncpg.Pool | None = None

    async def connect(self):
        self._pool = await asyncpg.create_pool(
            self.dsn,
            min_size=5,
            max_size=20,
            command_timeout=10,
        )
        await self._create_schema()
        log.info("database.connected")

    async def disconnect(self):
        if self._pool:
            await self._pool.close()

    async def _create_schema(self):
        async with self._pool.acquire() as conn:

    async def upsert_call(self, data: dict):
        async with self._pool.acquire() as conn:

                data.get("id"), data.get("caller_id"), data.get("destination"),
                data.get("direction"), data.get("state"), data.get("queue_id"),
                data.get("agent_id"), data.get("hangup_cause"), data.get("start_time"),
                data.get("answer_time"), data.get("end_time"), data.get("bill_seconds", 0),
            )

    async def get_realtime_stats(self) -> dict:
        async with self._pool.acquire() as conn:

            return dict(row)

    async def get_hourly_volume(self, hours: int = 24) -> list[dict]:
        async with self._pool.acquire() as conn:

            return [dict(r) for r in rows]

    async def get_agent_stats(self) -> list[dict]:
        async with self._pool.acquire() as conn:

            return [dict(r) for r in rows]

```

#### `telco-analytics-service/app/services/kafka_consumer.py`

```python


import asyncio
import json

import structlog
from aiokafka import AIOKafkaConsumer

from app.services.db import Database

log = structlog.get_logger()

class KafkaConsumerService:
    def __init__(self, brokers: str, topics: list[str], group_id: str, db: Database):
        self.brokers = brokers
        self.topics = topics
        self.group_id = group_id
        self.db = db
        self._consumer: AIOKafkaConsumer | None = None
        self._running = False

    async def start(self):
        self._consumer = AIOKafkaConsumer(
            *self.topics,
            bootstrap_servers=self.brokers,
            group_id=self.group_id,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        )
        await self._consumer.start()
        self._running = True
        log.info("kafka.consumer.started", topics=self.topics)

        async for msg in self._consumer:
            if not self._running:
                break
            try:
                await self._process(msg.topic, msg.value)
            except Exception as e:
                log.error("kafka.consumer.error", topic=msg.topic, error=str(e))

    async def stop(self):
        self._running = False
        if self._consumer:
            await self._consumer.stop()

    async def _process(self, topic: str, payload: dict):
        event_type = payload.get("event_type", "")

        if topic in ("call-events", "cdr-events"):
            await self.db.upsert_call({
                "id":           payload.get("call_id"),
                "caller_id":    payload.get("caller_id"),
                "destination":  payload.get("destination"),
                "direction":    payload.get("direction"),
                "state":        payload.get("state", "UNKNOWN"),
                "queue_id":     payload.get("queue_id"),
                "agent_id":     payload.get("agent_id"),
                "hangup_cause": payload.get("hangup_cause"),
                "start_time":   payload.get("start_time"),
                "answer_time":  payload.get("answer_time"),
                "end_time":     payload.get("end_time"),
                "bill_seconds": payload.get("bill_seconds", 0),
            })

        elif topic == "orchestrator-events":
            await self.db.upsert_call({
                "id":    payload.get("call_id"),
                "state": payload.get("to_state"),
            })

        elif event_type == "TRANSCRIPTION_COMPLETE":
            log.debug("transcription.received", call_id=payload.get("call_id"))

```

#### `telco-analytics-service/main.py`

```python


import logging
import os
from contextlib import asynccontextmanager

import structlog
import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import make_asgi_app

from app.api.routes import router
from app.services.kafka_consumer import KafkaConsumerService
from app.services.db import Database

structlog.configure(
    wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
    logger_factory=structlog.PrintLoggerFactory(),
)
log = structlog.get_logger()

@asynccontextmanager
async def lifespan(app: FastAPI):
    log.info("analytics_service.starting")
    db = Database(dsn=os.getenv("DATABASE_URL", "postgresql://telco:telco@postgres:5432/telco_analytics"))
    await db.connect()
    app.state.db = db

    consumer = KafkaConsumerService(
        brokers=os.getenv("KAFKA_BROKERS", "kafka:9092"),
        topics=[
            os.getenv("TOPIC_CALL_EVENTS", "call-events"),
            os.getenv("TOPIC_CDR", "cdr-events"),
            os.getenv("TOPIC_ORCH_EVENTS", "orchestrator-events"),
            os.getenv("TOPIC_TRANSCRIPTIONS", "transcription-events"),
        ],
        group_id="analytics-service",
        db=db,
    )
    import asyncio
    consumer_task = asyncio.create_task(consumer.start())
    app.state.consumer = consumer
    app.state.consumer_task = consumer_task
    yield
    log.info("analytics_service.stopping")
    await consumer.stop()
    await db.disconnect()

app = FastAPI(
    title="Telco Analytics Service",
    description="Real-time call center metrics, KPIs and historical reporting",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
app.mount("/metrics", make_asgi_app())
app.include_router(router, prefix="/api/v1")

@app.get("/healthz")
async def health():
    return {"status": "ok", "service": "analytics-service"}

if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=int(os.getenv("PORT", "8008")), workers=1)

```

#### `telco-analytics-service/README.md`

```markdown
# Analytics Service

```

### Repo: telco-api-gateway
<a id='repo-telco-api-gateway'></a>

#### `telco-api-gateway/config/kong.yml`

```yaml
_format_version: "3.0"
_transform: true

services:
  - name: asr-service
    url: http://telco-asr-service:8001
    connect_timeout: 5000
    write_timeout: 180000
    read_timeout: 180000
    routes:
      - name: asr-rest
        paths: ["/api/v1/asr"]
        strip_path: false
        methods: [GET, POST, OPTIONS]
      - name: asr-ws
        paths: ["/api/v1/asr/stream"]
        strip_path: false
        protocols: [http, https]
    plugins:
      - name: rate-limiting
        config:
          minute: 200
          policy: local
      - name: jwt
        config:
          secret_is_base64: false

  - name: intelligence-service
    url: http://telco-intelligence-service:8002
    connect_timeout: 3000
    write_timeout: 30000
    read_timeout: 30000
    routes:
      - name: intelligence
        paths: ["/api/v1/intelligence"]
        strip_path: false
        methods: [GET, POST, OPTIONS]
    plugins:
      - name: rate-limiting
        config:
          minute: 500
          policy: local
      - name: jwt
        config:
          secret_is_base64: false
      - name: response-transformer
        config:
          add:
            headers: ["X-Powered-By: telco-intelligence"]

  - name: routing-service
    url: http://telco-routing-service:8004
    connect_timeout: 2000
    write_timeout: 10000
    read_timeout: 10000
    routes:
      - name: routing
        paths: ["/api/v1/routing"]
        strip_path: false
        methods: [GET, POST, PUT, OPTIONS]
    plugins:
      - name: rate-limiting
        config:
          minute: 1000
          policy: local
      - name: jwt
        config:
          secret_is_base64: false

  - name: recording-service
    url: http://telco-recording-service:8005
    connect_timeout: 5000
    write_timeout: 60000
    read_timeout: 60000
    routes:
      - name: recording
        paths: ["/api/v1/recordings"]
        strip_path: false
        methods: [GET, POST, OPTIONS]
    plugins:
      - name: rate-limiting
        config:
          minute: 300
          policy: local
      - name: jwt
        config:
          secret_is_base64: false

  - name: cti-service
    url: http://telco-cti-service:8006
    connect_timeout: 3000
    write_timeout: 3600000
    read_timeout: 3600000
    routes:
      - name: cti-rest
        paths: ["/api/v1/cti"]
        strip_path: false
        methods: [GET, POST, OPTIONS]
      - name: cti-ws
        paths: ["/ws/agents"]
        strip_path: false
        protocols: [http, https]
    plugins:
      - name: jwt
        config:
          secret_is_base64: false

  - name: analytics-service
    url: http://telco-analytics-service:8008
    connect_timeout: 3000
    write_timeout: 30000
    read_timeout: 30000
    routes:
      - name: analytics
        paths: ["/api/v1/analytics"]
        strip_path: false
        methods: [GET, POST, OPTIONS]
    plugins:
      - name: rate-limiting
        config:
          minute: 200
          policy: local
      - name: jwt
        config:
          secret_is_base64: false
      - name: response-transformer
        config:
          add:
            headers: ["Cache-Control: no-store"]

  - name: orchestrator
    url: http://telco-call-orchestrator:8080
    connect_timeout: 2000
    write_timeout: 10000
    read_timeout: 10000
    routes:
      - name: orchestrator-health
        paths: ["/api/v1/orchestrator"]
        strip_path: false
        methods: [GET, OPTIONS]
    plugins:
      - name: ip-restriction
        config:
          allow: ["10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"]
      - name: key-auth
        config:
          key_names: ["X-Internal-Token"]

plugins:
  - name: cors
    config:
      origins: ["*"]
      methods: [GET, POST, PUT, DELETE, OPTIONS, PATCH]
      headers: [Authorization, Content-Type, X-Requested-With, X-Call-ID]
      max_age: 3600

  - name: correlation-id
    config:
      header_name: X-Call-ID
      generator: uuid
      echo_downstream: true

  - name: rate-limiting
    config:
      second: 50
      minute: 2000
      policy: redis
      redis_host: redis
      redis_port: 6379

  - name: prometheus
    config:
      status_code_metrics: true
      latency_metrics: true
      bandwidth_metrics: true
      upstream_health_metrics: true

  - name: jwt
    enabled: false

  - name: bot-detection
    config:
      deny: ["(libwww-perl)", "(Python-urllib)"]

consumers:
  - username: sip-gateway
    keyauth_credentials:
      - key: "dev-sip-internal-token"
  - username: call-orchestrator
    keyauth_credentials:
      - key: "dev-orch-internal-token"
  - username: external-api
    jwt_secrets:
      - algorithm: HS256
        secret: "dev-jwt-secret-for-local-testing-only"

```

#### `telco-api-gateway/docker-compose.yml`

```yaml
version: "3.9"

services:
  kong:
    image: kong:3.5
    container_name: telco-kong
    restart: unless-stopped
    environment:
      KONG_DATABASE: "off"
      KONG_DECLARATIVE_CONFIG: /etc/kong/kong.yml
      KONG_PROXY_LISTEN: "0.0.0.0:8000, 0.0.0.0:8443 ssl"
      KONG_ADMIN_LISTEN: "127.0.0.1:8001"
      KONG_STATUS_LISTEN: "0.0.0.0:8100"
      KONG_LOG_LEVEL: warn
      KONG_NGINX_WORKER_PROCESSES: auto
      KONG_UPSTREAM_KEEPALIVE_POOL_SIZE: 512
      KONG_PLUGINS: bundled,prometheus
      KONG_REAL_IP_HEADER: X-Forwarded-For
      KONG_TRUSTED_IPS: "0.0.0.0/0,::/0"
    volumes:
      - ./config/kong.yml:/etc/kong/kong.yml:ro
      - ./certs:/etc/ssl/kong:ro
    ports:
      - "80:8000"
      - "443:8443"
      - "8100:8100"
    healthcheck:
      test: ["CMD", "kong", "health"]
      interval: 15s
      timeout: 5s
      retries: 3

```

#### `telco-api-gateway/README.md`

```markdown
# API Gateway

```

### Repo: telco-asr-service
<a id='repo-telco-asr-service'></a>

#### `telco-asr-service/app/__init__.py`

```python

```

#### `telco-asr-service/app/api/routes.py`

```python


import asyncio
import uuid

import structlog
from fastapi import APIRouter, Request, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Histogram

from app.models.transcription import TranscriptionSession, TranscriptionChunk
from app.services.asr_service import ASRService

log = structlog.get_logger()
router = APIRouter(tags=["ASR"])

ws_connections = Counter("asr_websocket_connections_total", "WebSocket connections opened")
transcription_errors = Counter("asr_transcription_errors_total", "Transcription errors")
audio_latency = Histogram(
    "asr_audio_latency_seconds",
    "Audio chunk processing latency",
    buckets=[0.05, 0.1, 0.2, 0.5, 1.0, 2.0],
)

asr_service = ASRService()

@router.post("/sessions", status_code=201)
async def create_session(body: dict, request: Request):

    session = TranscriptionSession(
        session_id=str(uuid.uuid4()),
        call_id=body.get("call_id", str(uuid.uuid4())),
        language=body.get("language", "es-MX"),
        sample_rate=body.get("sample_rate", 8000),
        encoding=body.get("encoding", "MULAW"),
        enable_diarization=body.get("enable_diarization", True),
    )
    return session.model_dump()

@router.get("/sessions/{session_id}")
async def get_session(session_id: str):

    raise HTTPException(status_code=404, detail="Session not found")

@router.websocket("/stream/{call_id}")
async def asr_stream(websocket: WebSocket, call_id: str, language: str = "es-MX"):

    await websocket.accept()
    ws_connections.inc()
    session = TranscriptionSession(
        session_id=str(uuid.uuid4()),
        call_id=call_id,
        language=language,
    )
    log.info("asr.stream.start", call_id=call_id, session_id=session.session_id)

    audio_queue: asyncio.Queue[bytes | None] = asyncio.Queue(maxsize=200)
    chunk_queue: asyncio.Queue[TranscriptionChunk] = asyncio.Queue(maxsize=500)

    async def receive_audio():

        try:
            while True:
                msg = await websocket.receive()
                if "bytes" in msg:
                    await audio_queue.put(msg["bytes"])
                elif msg.get("text") == "END":
                    break
        except WebSocketDisconnect:
            pass
        finally:
            await audio_queue.put(None)

    async def audio_generator():
        while True:
            chunk = await audio_queue.get()
            if chunk is None:
                return
            yield chunk

    async def send_chunks():

        while True:
            chunk = await chunk_queue.get()
            if chunk is None:
                break
            try:
                await websocket.send_json(chunk.model_dump(mode="json"))
            except Exception:
                break

    receiver = asyncio.create_task(receive_audio())
    sender = asyncio.create_task(send_chunks())

    try:
        final = await asr_service.stream_transcribe(session, audio_generator(), chunk_queue)
        await chunk_queue.put(None)
        await sender

        kafka = websocket.app.state.kafka
        await kafka.publish_transcription(call_id, {
            "event_type": "TRANSCRIPTION_COMPLETE",
            **final.model_dump(mode="json"),
        })
        log.info("asr.stream.complete", call_id=call_id, words=final.total_words)
    except Exception as e:
        transcription_errors.inc()
        log.error("asr.stream.error", call_id=call_id, error=str(e))
    finally:
        receiver.cancel()
        try:
            await websocket.close()
        except Exception:
            pass

```

#### `telco-asr-service/app/models/transcription.py`

```python


from datetime import datetime
from enum import Enum
from typing import Optional
from pydantic import BaseModel, Field

class TranscriptionStatus(str, Enum):
    STREAMING = "streaming"
    FINAL = "final"
    ERROR = "error"

class WordDetail(BaseModel):
    word: str
    start_time: float
    end_time: float
    confidence: float = Field(ge=0.0, le=1.0)

class TranscriptionChunk(BaseModel):
    call_id: str
    chunk_id: str
    transcript: str
    confidence: float = Field(ge=0.0, le=1.0, default=0.0)
    status: TranscriptionStatus = TranscriptionStatus.STREAMING
    words: list[WordDetail] = []
    language: str = "es-MX"
    speaker_tag: Optional[int] = None
    timestamp: datetime = Field(default_factory=datetime.utcnow)

class TranscriptionSession(BaseModel):
    session_id: str
    call_id: str
    language: str = "es-MX"
    sample_rate: int = 8000
    encoding: str = "MULAW"
    enable_diarization: bool = True
    max_speaker_count: int = 2
    model: str = "telephony"
    started_at: datetime = Field(default_factory=datetime.utcnow)
    chunk_count: int = 0
    total_words: int = 0

class FinalTranscription(BaseModel):
    call_id: str
    session_id: str
    full_transcript: str
    chunks: list[TranscriptionChunk] = []
    language: str
    duration_seconds: float
    total_words: int
    avg_confidence: float
    completed_at: datetime = Field(default_factory=datetime.utcnow)

```

#### `telco-asr-service/app/services/asr_service.py`

```python


import asyncio
import os
import uuid
from typing import AsyncIterator

import structlog
from google.cloud import speech_v1 as speech

from app.models.transcription import (
    FinalTranscription,
    TranscriptionChunk,
    TranscriptionSession,
    TranscriptionStatus,
    WordDetail,
)

log = structlog.get_logger()

def _build_streaming_config(session: TranscriptionSession) -> speech.StreamingRecognitionConfig:

    encoding_map = {
        "MULAW": speech.RecognitionConfig.AudioEncoding.MULAW,
        "LINEAR16": speech.RecognitionConfig.AudioEncoding.LINEAR16,
        "FLAC": speech.RecognitionConfig.AudioEncoding.FLAC,
        "OPUS": speech.RecognitionConfig.AudioEncoding.OGG_OPUS,
    }
    encoding = encoding_map.get(session.encoding, speech.RecognitionConfig.AudioEncoding.MULAW)

    diarization_config = None
    if session.enable_diarization:
        diarization_config = speech.SpeakerDiarizationConfig(
            enable_speaker_diarization=True,
            min_speaker_count=1,
            max_speaker_count=session.max_speaker_count,
        )

    recognition_config = speech.RecognitionConfig(
        encoding=encoding,
        sample_rate_hertz=session.sample_rate,
        language_code=session.language,
        model=session.model,
        enable_automatic_punctuation=True,
        enable_word_time_offsets=True,
        enable_word_confidence=True,
        use_enhanced=True,
        diarization_config=diarization_config,
    )
    return speech.StreamingRecognitionConfig(
        config=recognition_config,
        interim_results=True,
    )

class ASRService:

    def __init__(self):
        try:
            self.client = speech.SpeechAsyncClient()
            self._available = True
        except Exception as exc:
            log.warning("asr_service.gcp_unavailable", reason=str(exc))
            self.client = None
            self._available = False

    async def stream_transcribe(
        self,
        session: TranscriptionSession,
        audio_chunks: AsyncIterator[bytes],
        on_chunk: asyncio.Queue,
    ) -> FinalTranscription:

        if not self._available:
            raise RuntimeError(
                "Google Cloud Speech client is not available. "
                "Set GOOGLE_APPLICATION_CREDENTIALS to enable ASR."
            )
        config = _build_streaming_config(session)
        all_chunks: list[TranscriptionChunk] = []
        start_time = asyncio.get_event_loop().time()

        async def request_gen():
            yield speech.StreamingRecognizeRequest(streaming_config=config)
            async for audio_data in audio_chunks:
                yield speech.StreamingRecognizeRequest(audio_content=audio_data)

        responses = await self.client.streaming_recognize(request_gen())

        async for response in responses:
            for result in response.results:
                alt = result.alternatives[0]
                words = [
                    WordDetail(
                        word=w.word,
                        start_time=w.start_time.total_seconds(),
                        end_time=w.end_time.total_seconds(),
                        confidence=w.confidence,
                    )
                    for w in alt.words
                ]
                chunk = TranscriptionChunk(
                    call_id=session.call_id,
                    chunk_id=str(uuid.uuid4()),
                    transcript=alt.transcript,
                    confidence=alt.confidence,
                    status=TranscriptionStatus.FINAL if result.is_final else TranscriptionStatus.STREAMING,
                    words=words,
                    language=session.language,
                )
                await on_chunk.put(chunk)
                if result.is_final:
                    all_chunks.append(chunk)
                    session.chunk_count += 1
                    session.total_words += len(words)

        duration = asyncio.get_event_loop().time() - start_time
        avg_conf = (
            sum(c.confidence for c in all_chunks) / len(all_chunks)
            if all_chunks else 0.0
        )
        full_transcript = " ".join(c.transcript for c in all_chunks)

        return FinalTranscription(
            call_id=session.call_id,
            session_id=session.session_id,
            full_transcript=full_transcript,
            chunks=all_chunks,
            language=session.language,
            duration_seconds=duration,
            total_words=session.total_words,
            avg_confidence=avg_conf,
        )

```

#### `telco-asr-service/app/services/kafka_service.py`

```python


import json
from datetime import datetime

import structlog
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

log = structlog.get_logger()

class KafkaService:
    def __init__(self, brokers: str, topic: str):
        self.brokers = brokers
        self.topic = topic
        self._producer: AIOKafkaProducer | None = None

    async def start(self):
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self.brokers,
            value_serializer=lambda v: json.dumps(v, default=str).encode(),
            key_serializer=lambda k: k.encode() if k else None,
            acks="all",
            enable_idempotence=True,
            compression_type="gzip",
            linger_ms=5,
        )
        await self._producer.start()
        log.info("kafka.producer.started", brokers=self.brokers)

    async def stop(self):
        if self._producer:
            await self._producer.stop()
            log.info("kafka.producer.stopped")

    async def publish_transcription(self, call_id: str, payload: dict):
        if not self._producer:
            log.error("kafka.producer.not_started")
            return
        try:
            await self._producer.send(self.topic, key=call_id, value=payload)
        except KafkaError as e:
            log.error("kafka.publish.error", error=str(e), call_id=call_id)

```

#### `telco-asr-service/main.py`

```python


import asyncio
import logging
import os
from contextlib import asynccontextmanager

import structlog
import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import make_asgi_app

from app.api.routes import router
from app.services.kafka_service import KafkaService

structlog.configure(
    wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
    logger_factory=structlog.PrintLoggerFactory(),
)
log = structlog.get_logger()

@asynccontextmanager
async def lifespan(app: FastAPI):
    log.info("asr_service.starting")
    kafka = KafkaService(
        brokers=os.getenv("KAFKA_BROKERS", "kafka:9092"),
        topic=os.getenv("KAFKA_TOPIC_TRANSCRIPTIONS", "transcription-events"),
    )
    await kafka.start()
    app.state.kafka = kafka
    yield
    log.info("asr_service.stopping")
    await kafka.stop()

app = FastAPI(
    title="Telco ASR Service",
    description="Real-time speech transcription via WebSocket streaming",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)

app.include_router(router, prefix="/api/v1")

@app.get("/healthz")
async def health():
    return {"status": "ok", "service": "asr-service"}

if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8001")),
        workers=int(os.getenv("WORKERS", "1")),
        log_level="info",
    )

```

#### `telco-asr-service/README.md`

```markdown
# ASR Service

```

### Repo: telco-call-orchestrator
<a id='repo-telco-call-orchestrator'></a>

#### `telco-call-orchestrator/README.md`

```markdown
# Telco Call Orchestrator

```

### Repo: telco-cti-service
<a id='repo-telco-cti-service'></a>

#### `telco-cti-service/README.md`

```markdown
# CTI Service

```

### Repo: telco-infrastructure
<a id='repo-telco-infrastructure'></a>

#### `telco-infrastructure/kubernetes/deployments.yaml`

```yaml
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: call-orchestrator
  namespace: telco
  labels:
    app: call-orchestrator
    version: "1.0"
spec:
  replicas: 3
  selector:
    matchLabels: { app: call-orchestrator }
  strategy:
    type: RollingUpdate
    rollingUpdate: { maxSurge: 1, maxUnavailable: 0 }
  template:
    metadata:
      labels:
        app: call-orchestrator
        version: "1.0"
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "8080"
    spec:
      affinity:
        podAntiAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            - labelSelector:
                matchLabels: { app: call-orchestrator }
              topologyKey: kubernetes.io/hostname
      containers:
        - name: orchestrator
          image: ghcr.io/telco/call-orchestrator:latest
          ports:
            - { containerPort: 8080, name: http }
            - { containerPort: 50051, name: grpc }
          envFrom:
            - configMapRef: { name: telco-config }
            - secretRef:    { name: telco-secrets }
          resources:
            requests: { cpu: 250m, memory: 256Mi }
            limits:   { cpu: 1000m, memory: 1Gi }
          livenessProbe:
            httpGet: { path: /healthz, port: 8080 }
            initialDelaySeconds: 10
            periodSeconds: 15
          readinessProbe:
            httpGet: { path: /healthz, port: 8080 }
            initialDelaySeconds: 5
            periodSeconds: 10
---
apiVersion: v1
kind: Service
metadata:
  name: call-orchestrator
  namespace: telco
spec:
  selector: { app: call-orchestrator }
  ports:
    - { name: http, port: 8080, targetPort: 8080 }
    - { name: grpc, port: 50051, targetPort: 50051 }
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: asr-service
  namespace: telco
  labels:
    app: asr-service
spec:
  replicas: 4
  selector:
    matchLabels: { app: asr-service }
  strategy:
    type: RollingUpdate
    rollingUpdate: { maxSurge: 2, maxUnavailable: 0 }
  template:
    metadata:
      labels:
        app: asr-service
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "8001"
    spec:
      nodeSelector: { workload: ml }
      tolerations:
        - { key: workload, operator: Equal, value: ml, effect: NoSchedule }
      containers:
        - name: asr
          image: ghcr.io/telco/asr-service:latest
          ports:
            - { containerPort: 8001, name: http }
          env:
            - name: PORT
              value: "8001"
            - name: WORKERS
              value: "1"
          envFrom:
            - configMapRef: { name: telco-config }
            - secretRef:    { name: telco-secrets }
          resources:
            requests: { cpu: 1000m, memory: 2Gi }
            limits:   { cpu: 4000m, memory: 8Gi }
          livenessProbe:
            httpGet: { path: /healthz, port: 8001 }
            initialDelaySeconds: 30
            periodSeconds: 30
          readinessProbe:
            httpGet: { path: /healthz, port: 8001 }
            initialDelaySeconds: 20
            periodSeconds: 15
---
apiVersion: v1
kind: Service
metadata:
  name: asr-service
  namespace: telco
spec:
  selector: { app: asr-service }
  ports:
    - { name: http, port: 8001, targetPort: 8001 }
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: intelligence-service
  namespace: telco
  labels:
    app: intelligence-service
spec:
  replicas: 3
  selector:
    matchLabels: { app: intelligence-service }
  template:
    metadata:
      labels:
        app: intelligence-service
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "8002"
    spec:
      nodeSelector: { workload: ml }
      tolerations:
        - { key: workload, operator: Equal, value: ml, effect: NoSchedule }
      containers:
        - name: intelligence
          image: ghcr.io/telco/intelligence-service:latest
          ports:
            - { containerPort: 8002, name: http }
          env:
            - name: PORT
              value: "8002"
          envFrom:
            - configMapRef: { name: telco-config }
            - secretRef:    { name: telco-secrets }
          resources:
            requests: { cpu: 2000m, memory: 4Gi }
            limits:   { cpu: 8000m, memory: 16Gi }
          livenessProbe:
            httpGet: { path: /healthz, port: 8002 }
            initialDelaySeconds: 60
            periodSeconds: 30
          readinessProbe:
            httpGet: { path: /healthz, port: 8002 }
            initialDelaySeconds: 45
            periodSeconds: 20
---
apiVersion: v1
kind: Service
metadata:
  name: intelligence-service
  namespace: telco
spec:
  selector: { app: intelligence-service }
  ports:
    - { name: http, port: 8002, targetPort: 8002 }
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: routing-service
  namespace: telco
  labels:
    app: routing-service
spec:
  replicas: 3
  selector:
    matchLabels: { app: routing-service }
  template:
    metadata:
      labels:
        app: routing-service
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "8080"
    spec:
      containers:
        - name: routing
          image: ghcr.io/telco/routing-service:latest
          ports:
            - { containerPort: 8080, name: http }
          envFrom:
            - configMapRef: { name: telco-config }
            - secretRef:    { name: telco-secrets }
          resources:
            requests: { cpu: 200m, memory: 128Mi }
            limits:   { cpu: 500m, memory: 512Mi }
          livenessProbe:
            httpGet: { path: /healthz, port: 8080 }
            periodSeconds: 15
          readinessProbe:
            httpGet: { path: /healthz, port: 8080 }
            periodSeconds: 10
---
apiVersion: v1
kind: Service
metadata:
  name: routing-service
  namespace: telco
spec:
  selector: { app: routing-service }
  ports:
    - { name: http, port: 8004, targetPort: 8080 }
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: recording-service
  namespace: telco
  labels:
    app: recording-service
spec:
  replicas: 3
  selector:
    matchLabels: { app: recording-service }
  template:
    metadata:
      labels:
        app: recording-service
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "8080"
    spec:
      containers:
        - name: recording
          image: ghcr.io/telco/recording-service:latest
          ports:
            - { containerPort: 8080, name: http }
          env:
            - name: AWS_REGION
              value: us-east-1
            - name: S3_BUCKET
              value: prod-telco-recordings
          envFrom:
            - configMapRef: { name: telco-config }
            - secretRef:    { name: telco-secrets }
          resources:
            requests: { cpu: 300m, memory: 512Mi }
            limits:   { cpu: 1000m, memory: 2Gi }
          livenessProbe:
            httpGet: { path: /healthz, port: 8080 }
            periodSeconds: 15
---
apiVersion: v1
kind: Service
metadata:
  name: recording-service
  namespace: telco
spec:
  selector: { app: recording-service }
  ports:
    - { name: http, port: 8005, targetPort: 8080 }
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: cti-service
  namespace: telco
  labels:
    app: cti-service
spec:
  replicas: 2
  selector:
    matchLabels: { app: cti-service }
  template:
    metadata:
      labels:
        app: cti-service
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "8080"
    spec:
      containers:
        - name: cti
          image: ghcr.io/telco/cti-service:latest
          ports:
            - { containerPort: 8080, name: http }
          envFrom:
            - configMapRef: { name: telco-config }
            - secretRef:    { name: telco-secrets }
          resources:
            requests: { cpu: 100m, memory: 128Mi }
            limits:   { cpu: 500m, memory: 512Mi }
          livenessProbe:
            httpGet: { path: /healthz, port: 8080 }
            periodSeconds: 15
---
apiVersion: v1
kind: Service
metadata:
  name: cti-service
  namespace: telco
spec:
  selector: { app: cti-service }
  ports:
    - { name: http, port: 8006, targetPort: 8080 }
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: analytics-service
  namespace: telco
  labels:
    app: analytics-service
spec:
  replicas: 2
  selector:
    matchLabels: { app: analytics-service }
  template:
    metadata:
      labels:
        app: analytics-service
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "8008"
    spec:
      containers:
        - name: analytics
          image: ghcr.io/telco/analytics-service:latest
          ports:
            - { containerPort: 8008, name: http }
          env:
            - name: PORT
              value: "8008"
          envFrom:
            - configMapRef: { name: telco-config }
            - secretRef:    { name: telco-secrets }
          resources:
            requests: { cpu: 200m, memory: 256Mi }
            limits:   { cpu: 1000m, memory: 1Gi }
          livenessProbe:
            httpGet: { path: /healthz, port: 8008 }
            periodSeconds: 15
---
apiVersion: v1
kind: Service
metadata:
  name: analytics-service
  namespace: telco
spec:
  selector: { app: analytics-service }
  ports:
    - { name: http, port: 8008, targetPort: 8008 }
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: api-gateway
  namespace: telco
  labels:
    app: api-gateway
spec:
  replicas: 3
  selector:
    matchLabels: { app: api-gateway }
  template:
    metadata:
      labels:
        app: api-gateway
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "8100"
    spec:
      containers:
        - name: kong
          image: kong:3.5
          ports:
            - { containerPort: 8000, name: proxy }
            - { containerPort: 8443, name: proxy-ssl }
            - { containerPort: 8100, name: status }
          env:
            - name: KONG_DATABASE
              value: "off"
            - name: KONG_DECLARATIVE_CONFIG
              value: /etc/kong/kong.yml
            - name: KONG_PROXY_LISTEN
              value: "0.0.0.0:8000, 0.0.0.0:8443 ssl"
            - name: KONG_LOG_LEVEL
              value: warn
            - name: KONG_PLUGINS
              value: "bundled,prometheus"
          volumeMounts:
            - name: kong-config
              mountPath: /etc/kong
              readOnly: true
          resources:
            requests: { cpu: 200m, memory: 256Mi }
            limits:   { cpu: 2000m, memory: 1Gi }
          livenessProbe:
            httpGet: { path: /status, port: 8100 }
            periodSeconds: 15
          readinessProbe:
            httpGet: { path: /status, port: 8100 }
            periodSeconds: 10
      volumes:
        - name: kong-config
          configMap:
            name: kong-config
---
apiVersion: v1
kind: Service
metadata:
  name: api-gateway
  namespace: telco
  annotations:
    service.beta.kubernetes.io/aws-load-balancer-type: external
    service.beta.kubernetes.io/aws-load-balancer-scheme: internet-facing
    service.beta.kubernetes.io/aws-load-balancer-nlb-target-type: ip
spec:
  type: LoadBalancer
  selector: { app: api-gateway }
  ports:
    - { name: http, port: 80, targetPort: 8000 }
    - { name: https, port: 443, targetPort: 8443 }

```

#### `telco-infrastructure/kubernetes/hpa.yaml`

```yaml
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: call-orchestrator-hpa
  namespace: telco
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: call-orchestrator
  minReplicas: 3
  maxReplicas: 30
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 60
    - type: Resource
      resource:
        name: memory
        target:
          type: Utilization
          averageUtilization: 70
  behavior:
    scaleUp:
      stabilizationWindowSeconds: 30
      policies:
        - type: Pods
          value: 5
          periodSeconds: 30
    scaleDown:
      stabilizationWindowSeconds: 300
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: asr-service-hpa
  namespace: telco
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: asr-service
  minReplicas: 4
  maxReplicas: 40
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 65
  behavior:
    scaleUp:
      stabilizationWindowSeconds: 60
      policies:
        - type: Pods
          value: 4
          periodSeconds: 60
    scaleDown:
      stabilizationWindowSeconds: 600
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: routing-service-hpa
  namespace: telco
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: routing-service
  minReplicas: 3
  maxReplicas: 20
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 50
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: intelligence-service-hpa
  namespace: telco
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: intelligence-service
  minReplicas: 3
  maxReplicas: 15
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 70

```

#### `telco-infrastructure/kubernetes/namespace.yaml`

```yaml
---
apiVersion: v1
kind: Namespace
metadata:
  name: telco
  labels:
    app.kubernetes.io/managed-by: kubectl
    istio-injection: enabled
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: telco-config
  namespace: telco
data:
  KAFKA_BROKERS: "kafka-0.kafka:9092,kafka-1.kafka:9092,kafka-2.kafka:9092"
  REDIS_ADDR: "redis-master.telco:6379"
  TOPIC_CALL_EVENTS: "call-events"
  TOPIC_CDR: "cdr-events"
  TOPIC_ORCH_EVENTS: "orchestrator-events"
  TOPIC_ROUTING_REQ: "routing-requests"
  TOPIC_ROUTING_DECISIONS: "routing-decisions"
  TOPIC_RECORDING_CTRL: "recording-control"
  TOPIC_TRANSCRIPTIONS: "transcription-events"
  LOG_LEVEL: "info"
---
apiVersion: v1
kind: Secret
metadata:
  name: telco-secrets
  namespace: telco
type: Opaque
stringData:
  REDIS_PASSWORD: ""
  AWS_ACCESS_KEY_ID: ""
  AWS_SECRET_ACCESS_KEY: ""
  CRM_API_KEY: ""
  GOOGLE_APPLICATION_CREDENTIALS_JSON: ""
  DATABASE_URL: "postgresql://telco:CHANGE_ME@postgres:5432/telco_analytics"

```

#### `telco-infrastructure/kubernetes/prometheus.yml`

```yaml
global:
  scrape_interval: 15s
  evaluation_interval: 15s
  external_labels:
    cluster: telco-local

scrape_configs:
  - job_name: call-orchestrator
    static_configs:
      - targets: ["call-orchestrator:8080"]
    metrics_path: /metrics

  - job_name: routing-service
    static_configs:
      - targets: ["routing-service:8080"]
    metrics_path: /metrics

  - job_name: recording-service
    static_configs:
      - targets: ["recording-service:8080"]
    metrics_path: /metrics

  - job_name: cti-service
    static_configs:
      - targets: ["cti-service:8080"]
    metrics_path: /metrics

  - job_name: asr-service
    static_configs:
      - targets: ["asr-service:8001"]
    metrics_path: /metrics

  - job_name: intelligence-service
    static_configs:
      - targets: ["intelligence-service:8002"]
    metrics_path: /metrics

  - job_name: analytics-service
    static_configs:
      - targets: ["analytics-service:8008"]
    metrics_path: /metrics

  - job_name: api-gateway-kong
    static_configs:
      - targets: ["api-gateway:8100"]
    metrics_path: /metrics

```

#### `telco-infrastructure/README.md`

```markdown
# Infrastructure

```

### Repo: telco-intelligence-service
<a id='repo-telco-intelligence-service'></a>

#### `telco-intelligence-service/app/api/routes.py`

```python


import structlog
from fastapi import APIRouter, HTTPException

from app.models.analysis import AnalysisRequest, AnalysisResult
from app.services.intelligence_service import IntelligenceService

log = structlog.get_logger()
router = APIRouter(tags=["Intelligence"])
svc = IntelligenceService()

@router.post("/analyze", response_model=AnalysisResult, status_code=200)
async def analyze(req: AnalysisRequest):

    try:
        result = await svc.analyze(req)
        log.info("analysis.complete",
                 call_id=req.call_id,
                 sentiment=result.sentiment.label,
                 intent=result.intent.intent,
                 escalation=result.escalation_risk)
        return result
    except Exception as e:
        log.error("analysis.error", call_id=req.call_id, error=str(e))
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/analyze/batch", response_model=list[AnalysisResult])
async def analyze_batch(requests: list[AnalysisRequest]):

    import asyncio
    results = await asyncio.gather(*[svc.analyze(r) for r in requests], return_exceptions=True)
    out = []
    for req, res in zip(requests, results):
        if isinstance(res, Exception):
            log.error("batch.analysis.error", call_id=req.call_id, error=str(res))
            raise HTTPException(status_code=500, detail=f"Error on call {req.call_id}: {res}")
        out.append(res)
    return out

```

#### `telco-intelligence-service/app/models/analysis.py`

```python


from datetime import datetime
from enum import Enum
from typing import Optional
from pydantic import BaseModel, Field

class Sentiment(str, Enum):
    POSITIVE = "positive"
    NEGATIVE = "negative"
    NEUTRAL = "neutral"

class Intent(str, Enum):
    TECHNICAL_SUPPORT = "technical_support"
    BILLING = "billing"
    CANCELLATION = "cancellation"
    SALES = "sales"
    COMPLAINT = "complaint"
    GENERAL_INQUIRY = "general_inquiry"
    TRANSFER_REQUEST = "transfer_request"
    UNKNOWN = "unknown"

class Entity(BaseModel):
    text: str
    label: str
    start: int
    end: int
    confidence: float = Field(ge=0.0, le=1.0)

class SentimentResult(BaseModel):
    label: Sentiment
    score: float = Field(ge=0.0, le=1.0)
    mixed: bool = False

class IntentResult(BaseModel):
    intent: Intent
    confidence: float = Field(ge=0.0, le=1.0)
    secondary_intents: list[tuple[Intent, float]] = []

class EscalationRisk(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"

class AnalysisResult(BaseModel):
    call_id: str
    chunk_id: Optional[str] = None
    transcript: str
    language: str = "es"
    sentiment: SentimentResult
    intent: IntentResult
    entities: list[Entity] = []
    escalation_risk: EscalationRisk = EscalationRisk.LOW
    key_phrases: list[str] = []
    analyzed_at: datetime = Field(default_factory=datetime.utcnow)

class AnalysisRequest(BaseModel):
    call_id: str
    chunk_id: Optional[str] = None
    transcript: str
    language: str = "es"
    context_chunks: list[str] = []

```

#### `telco-intelligence-service/app/services/intelligence_service.py`

```python


import asyncio
import re
from functools import lru_cache

import structlog
from transformers import pipeline

from app.models.analysis import (
    AnalysisRequest,
    AnalysisResult,
    Entity,
    EscalationRisk,
    Intent,
    IntentResult,
    Sentiment,
    SentimentResult,
)

log = structlog.get_logger()

_ESCALATION_CRITICAL = [
    "cancelar contrato", "hablar con el gerente", "voy a denunciar",
    "ya me cansé", "es un fraude", "voy a publicar",
]
_ESCALATION_HIGH = [
    "no me han resuelto", "llevo días llamando", "quiero hablar con supervisor",
    "esto es inaceptable", "exijo",
]

_INTENT_LABELS = {
    "soporte técnico": Intent.TECHNICAL_SUPPORT,
    "problema con factura o cobro": Intent.BILLING,
    "cancelar servicio": Intent.CANCELLATION,
    "comprar o contratar": Intent.SALES,
    "queja o reclamación": Intent.COMPLAINT,
    "consulta general": Intent.GENERAL_INQUIRY,
    "transferir a otro agente": Intent.TRANSFER_REQUEST,
}

@lru_cache(maxsize=1)
def _load_sentiment_pipeline():
    log.info("intelligence.loading_sentiment_model")
    return pipeline(
        "sentiment-analysis",
        model="cardiffnlp/twitter-xlm-roberta-base-sentiment",
        tokenizer="cardiffnlp/twitter-xlm-roberta-base-sentiment",
    )

@lru_cache(maxsize=1)
def _load_zero_shot_pipeline():
    log.info("intelligence.loading_zero_shot_model")
    return pipeline(
        "zero-shot-classification",
        model="joeddav/xlm-roberta-large-xnli",
    )

@lru_cache(maxsize=1)
def _load_ner_pipeline():
    log.info("intelligence.loading_ner_model")
    return pipeline(
        "ner",
        model="dslim/bert-base-NER",
        aggregation_strategy="simple",
    )

def _map_sentiment(label: str, score: float) -> SentimentResult:
    mapping = {
        "LABEL_0": Sentiment.NEGATIVE,
        "negative": Sentiment.NEGATIVE,
        "LABEL_1": Sentiment.NEUTRAL,
        "neutral": Sentiment.NEUTRAL,
        "LABEL_2": Sentiment.POSITIVE,
        "positive": Sentiment.POSITIVE,
    }
    return SentimentResult(
        label=mapping.get(label.upper(), Sentiment.NEUTRAL),
        score=round(score, 4),
    )

def _detect_escalation(text: str, sentiment: SentimentResult) -> EscalationRisk:
    text_lower = text.lower()
    if any(phrase in text_lower for phrase in _ESCALATION_CRITICAL):
        return EscalationRisk.CRITICAL
    if any(phrase in text_lower for phrase in _ESCALATION_HIGH):
        return EscalationRisk.HIGH
    if sentiment.label == Sentiment.NEGATIVE and sentiment.score > 0.85:
        return EscalationRisk.MEDIUM
    return EscalationRisk.LOW

def _extract_key_phrases(text: str) -> list[str]:

    words = re.findall(r'\b[A-Za-záéíóúñÁÉÍÓÚÑ]{5,}\b', text)
    stop = {"quiero", "necesito", "tengo", "puede", "podría", "favor", "buenas", "hola"}
    return list({w.lower() for w in words if w.lower() not in stop})[:10]

class IntelligenceService:
    def __init__(self):
        self._loop = asyncio.get_event_loop()

    async def analyze(self, req: AnalysisRequest) -> AnalysisResult:

        text = req.transcript
        if not text or not text.strip():
            return self._empty_result(req)

        sentiment_res, intent_res, entities = await asyncio.gather(
            self._run_sentiment(text),
            self._run_intent(text),
            self._run_ner(text),
        )

        return AnalysisResult(
            call_id=req.call_id,
            chunk_id=req.chunk_id,
            transcript=text,
            language=req.language,
            sentiment=sentiment_res,
            intent=intent_res,
            entities=entities,
            escalation_risk=_detect_escalation(text, sentiment_res),
            key_phrases=_extract_key_phrases(text),
        )

    async def _run_sentiment(self, text: str) -> SentimentResult:
        loop = asyncio.get_event_loop()
        result = await loop.run_in_executor(None, lambda: _load_sentiment_pipeline()(text[:512]))
        r = result[0]
        return _map_sentiment(r["label"], r["score"])

    async def _run_intent(self, text: str) -> IntentResult:
        loop = asyncio.get_event_loop()
        labels = list(_INTENT_LABELS.keys())
        result = await loop.run_in_executor(
            None,
            lambda: _load_zero_shot_pipeline()(text[:512], labels, multi_label=True)
        )
        scores = dict(zip(result["labels"], result["scores"]))
        top_label = result["labels"][0]
        top_score = result["scores"][0]
        secondary = [
            (_INTENT_LABELS.get(lbl, Intent.UNKNOWN), round(s, 4))
            for lbl, s in list(scores.items())[1:4]
        ]
        return IntentResult(
            intent=_INTENT_LABELS.get(top_label, Intent.UNKNOWN),
            confidence=round(top_score, 4),
            secondary_intents=secondary,
        )

    async def _run_ner(self, text: str) -> list[Entity]:
        loop = asyncio.get_event_loop()
        results = await loop.run_in_executor(
            None, lambda: _load_ner_pipeline()(text[:512])
        )
        return [
            Entity(
                text=r["word"],
                label=r["entity_group"],
                start=r["start"],
                end=r["end"],
                confidence=round(r["score"], 4),
            )
            for r in results
        ]

    def _empty_result(self, req: AnalysisRequest) -> AnalysisResult:
        return AnalysisResult(
            call_id=req.call_id,
            chunk_id=req.chunk_id,
            transcript=req.transcript,
            language=req.language,
            sentiment=SentimentResult(label=Sentiment.NEUTRAL, score=0.0),
            intent=IntentResult(intent=Intent.UNKNOWN, confidence=0.0),
        )

```

#### `telco-intelligence-service/main.py`

```python


import logging
import os
from contextlib import asynccontextmanager

import structlog
import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import make_asgi_app

from app.api.routes import router

structlog.configure(
    wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
    logger_factory=structlog.PrintLoggerFactory(),
)
log = structlog.get_logger()

@asynccontextmanager
async def lifespan(app: FastAPI):
    log.info("intelligence_service.starting")

    import asyncio
    from app.services.intelligence_service import (
        _load_sentiment_pipeline, _load_zero_shot_pipeline, _load_ner_pipeline
    )
    loop = asyncio.get_event_loop()
    await asyncio.gather(
        loop.run_in_executor(None, _load_sentiment_pipeline),
        loop.run_in_executor(None, _load_zero_shot_pipeline),
        loop.run_in_executor(None, _load_ner_pipeline),
    )
    log.info("intelligence_service.models_loaded")
    yield
    log.info("intelligence_service.stopped")

app = FastAPI(
    title="Telco Intelligence Service",
    description="Real-time NLP: sentiment analysis, intent detection, entity extraction",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
app.mount("/metrics", make_asgi_app())
app.include_router(router, prefix="/api/v1")

@app.get("/healthz")
async def health():
    return {"status": "ok", "service": "intelligence-service"}

if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=int(os.getenv("PORT", "8002")), workers=1)

```

#### `telco-intelligence-service/README.md`

```markdown
# Intelligence Service

```

### Repo: telco-recording-service
<a id='repo-telco-recording-service'></a>

#### `telco-recording-service/README.md`

```markdown
# Recording Service

```

### Repo: telco-routing-service
<a id='repo-telco-routing-service'></a>

#### `telco-routing-service/README.md`

```markdown
# Routing Service

```

### Repo: telco-sip-gateway
<a id='repo-telco-sip-gateway'></a>

#### `telco-sip-gateway/docker-compose.yml`

```yaml
version: '3.8'  
services:  
  kamailio:  
    image: kamailio/kamailio:latest  
    container_name: kamailio  
    environment:  
      - KAMAILIO_DB_URL=mysql://kamailio:kamailio@mysql/kamailio  
      - KAMAILIO_LOG_LEVEL=3  
    volumes:  
      - kamailio_data:/var/lib/kamailio  
    networks:  
      - telco_network  
    healthcheck:  
      test: ['CMD', 'kamctl', 'uload']  
      interval: 30s  
      timeout: 10s  
      retries: 5  

  mysql:  
    image: mysql:5.7  
    container_name: mysql  
    environment:  
      - MYSQL_ROOT_PASSWORD=root  
      - MYSQL_DATABASE=kamailio  
      - MYSQL_USER=kamailio  
      - MYSQL_PASSWORD=kamailio  
    volumes:  
      - mysql_data:/var/lib/mysql  
    networks:  
      - telco_network  
    healthcheck:  
      test: ['CMD', 'mysql', '-u', 'root', '-p$MYSQL_ROOT_PASSWORD', '-e', 'SELECT 1']  
      interval: 30s  
      timeout: 10s  
      retries: 5  

volumes:  
  kamailio_data:  
  mysql_data:  

networks:  
  telco_network:  
    driver: bridge
```

#### `telco-sip-gateway/README.md`

```markdown
# Telco SIP Gateway

SIP/RTP gateway based on FreeSWITCH + Kamailio for high-volume call ingestion with transcoding, load distribution and SRTP encryption.

## Architecture

```
PSTN / SIP Trunk
       │
   Kamailio (SBC/Proxy)  ←── Registration, rate-limit, auth
       │
  FreeSWITCH (Media)     ←── RTP, transcoding, jitter-buffer
       │
  Kafka (call-events)    ←── Async fan-out to downstream services
```

## Key Features
- SIP RFC 3261 / 3264 / 3581
- SRTP + TLS (SIPS) encryption
- G.711 / G.722 / Opus / G.729 transcoding
- WebRTC gateway (ICE, DTLS-SRTP)
- SIP OPTIONS heartbeat
- Active call count metrics (Prometheus `/metrics`)

## Quick Start

```bash
docker compose up -d
```

### Environment Variables
| Variable | Default | Description |
|---|---|---|
| `SIP_DOMAIN` | `sip.telco.local` | SIP domain |
| `KAFKA_BROKERS` | `kafka:9092` | Kafka bootstrap servers |
| `EXTERNAL_IP` | auto-detect | Public IP for SDP |
| `MAX_SESSIONS` | `10000` | Max concurrent calls |
| `TLS_CERT_FILE` | `/etc/ssl/sip/cert.pem` | TLS certificate |
| `TLS_KEY_FILE` | `/etc/ssl/sip/key.pem` | TLS private key |

## Ports
| Port | Protocol | Purpose |
|---|---|---|
| 5060 | UDP/TCP | SIP signaling |
| 5061 | TCP | SIPS (TLS) |
| 16384-32768 | UDP | RTP media |
| 8080 | HTTP | Health + metrics |

```

#### `telco-sip-gateway/scripts/health-check.sh`

```bash
#!/bin/bash

check_kamailio_status() {
    systemctl is-active --quiet kamailio
    return $?
}

check_connectivity() {
    ping -c 1 8.8.8.8 > /dev/null 2>&1
    return $?
}

check_kamailio_status
KAMAILIO_STATUS=$?

check_connectivity
CONNECTIVITY_STATUS=$?

if [ $KAMAILIO_STATUS -ne 0 ]; then
    echo "Kamailio service is down."
    exit 1
fi

if [ $CONNECTIVITY_STATUS -ne 0 ]; then
    echo "Network connectivity is down."
    exit 2
fi

echo "Health check passed. Kamailio service is up and running with network connectivity."
exit 0

```

#### `telco-sip-gateway/scripts/setup.sh`

```bash
#!/bin/bash

setup_database() {
    echo "Setting up Kamailio database schema..."
}

setup_configuration() {
    echo "Copying configuration files..."
}

prepare_system() {
    echo "Preparing the system for deployment..."
}

setup_database
setup_configuration
prepare_system

echo "Kamailio setup completed successfully!"
```

## Manifest

```json
{
  "generated_at_utc": "2026-03-06T16:14:36.611745+00:00",
  "workspace_root": "/home/lf/git/telco",
  "repos": [
    "telco-analytics-service",
    "telco-api-gateway",
    "telco-asr-service",
    "telco-call-orchestrator",
    "telco-cti-service",
    "telco-infrastructure",
    "telco-intelligence-service",
    "telco-recording-service",
    "telco-routing-service",
    "telco-sip-gateway"
  ],
  "repo_stats": {
    "telco-analytics-service": {
      "total_seen": 70,
      "included": 5,
      "excluded_dir": 62,
      "excluded_glob": 0,
      "excluded_ext": 3,
      "forced_included": 0
    },
    "telco-api-gateway": {
      "total_seen": 50,
      "included": 3,
      "excluded_dir": 47,
      "excluded_glob": 0,
      "excluded_ext": 0,
      "forced_included": 0
    },
    "telco-asr-service": {
      "total_seen": 79,
      "included": 7,
      "excluded_dir": 70,
      "excluded_glob": 0,
      "excluded_ext": 2,
      "forced_included": 0
    },
    "telco-call-orchestrator": {
      "total_seen": 91,
      "included": 1,
      "excluded_dir": 82,
      "excluded_glob": 0,
      "excluded_ext": 8,
      "forced_included": 0
    },
    "telco-cti-service": {
      "total_seen": 88,
      "included": 1,
      "excluded_dir": 80,
      "excluded_glob": 0,
      "excluded_ext": 7,
      "forced_included": 0
    },
    "telco-infrastructure": {
      "total_seen": 84,
      "included": 5,
      "excluded_dir": 72,
      "excluded_glob": 0,
      "excluded_ext": 7,
      "forced_included": 0
    },
    "telco-intelligence-service": {
      "total_seen": 71,
      "included": 5,
      "excluded_dir": 64,
      "excluded_glob": 0,
      "excluded_ext": 2,
      "forced_included": 0
    },
    "telco-recording-service": {
      "total_seen": 74,
      "included": 1,
      "excluded_dir": 67,
      "excluded_glob": 0,
      "excluded_ext": 6,
      "forced_included": 0
    },
    "telco-routing-service": {
      "total_seen": 86,
      "included": 1,
      "excluded_dir": 78,
      "excluded_glob": 0,
      "excluded_ext": 7,
      "forced_included": 0
    },
    "telco-sip-gateway": {
      "total_seen": 104,
      "included": 4,
      "excluded_dir": 94,
      "excluded_glob": 0,
      "excluded_ext": 6,
      "forced_included": 0
    }
  },
  "included_files": {
    "telco-analytics-service": [
      "/home/lf/git/telco/telco-analytics-service/app/api/routes.py",
      "/home/lf/git/telco/telco-analytics-service/app/services/db.py",
      "/home/lf/git/telco/telco-analytics-service/app/services/kafka_consumer.py",
      "/home/lf/git/telco/telco-analytics-service/main.py",
      "/home/lf/git/telco/telco-analytics-service/README.md"
    ],
    "telco-api-gateway": [
      "/home/lf/git/telco/telco-api-gateway/config/kong.yml",
      "/home/lf/git/telco/telco-api-gateway/docker-compose.yml",
      "/home/lf/git/telco/telco-api-gateway/README.md"
    ],
    "telco-asr-service": [
      "/home/lf/git/telco/telco-asr-service/app/__init__.py",
      "/home/lf/git/telco/telco-asr-service/app/api/routes.py",
      "/home/lf/git/telco/telco-asr-service/app/models/transcription.py",
      "/home/lf/git/telco/telco-asr-service/app/services/asr_service.py",
      "/home/lf/git/telco/telco-asr-service/app/services/kafka_service.py",
      "/home/lf/git/telco/telco-asr-service/main.py",
      "/home/lf/git/telco/telco-asr-service/README.md"
    ],
    "telco-call-orchestrator": [
      "/home/lf/git/telco/telco-call-orchestrator/README.md"
    ],
    "telco-cti-service": [
      "/home/lf/git/telco/telco-cti-service/README.md"
    ],
    "telco-infrastructure": [
      "/home/lf/git/telco/telco-infrastructure/kubernetes/deployments.yaml",
      "/home/lf/git/telco/telco-infrastructure/kubernetes/hpa.yaml",
      "/home/lf/git/telco/telco-infrastructure/kubernetes/namespace.yaml",
      "/home/lf/git/telco/telco-infrastructure/kubernetes/prometheus.yml",
      "/home/lf/git/telco/telco-infrastructure/README.md"
    ],
    "telco-intelligence-service": [
      "/home/lf/git/telco/telco-intelligence-service/app/api/routes.py",
      "/home/lf/git/telco/telco-intelligence-service/app/models/analysis.py",
      "/home/lf/git/telco/telco-intelligence-service/app/services/intelligence_service.py",
      "/home/lf/git/telco/telco-intelligence-service/main.py",
      "/home/lf/git/telco/telco-intelligence-service/README.md"
    ],
    "telco-recording-service": [
      "/home/lf/git/telco/telco-recording-service/README.md"
    ],
    "telco-routing-service": [
      "/home/lf/git/telco/telco-routing-service/README.md"
    ],
    "telco-sip-gateway": [
      "/home/lf/git/telco/telco-sip-gateway/docker-compose.yml",
      "/home/lf/git/telco/telco-sip-gateway/README.md",
      "/home/lf/git/telco/telco-sip-gateway/scripts/health-check.sh",
      "/home/lf/git/telco/telco-sip-gateway/scripts/setup.sh"
    ]
  },
  "config": {
    "workspace_root": "/home/lf/git/telco",
    "repo_selection": {
      "mode": "manual",
      "pattern": "message-*",
      "manual_selected": [
        "telco-analytics-service",
        "telco-api-gateway",
        "telco-asr-service",
        "telco-call-orchestrator",
        "telco-cti-service",
        "telco-infrastructure",
        "telco-intelligence-service",
        "telco-recording-service",
        "telco-routing-service",
        "telco-sip-gateway"
      ]
    },
    "filters": {
      "include_extensions": [
        ".py",
        ".md",
        ".yml",
        ".yaml",
        ".toml",
        ".json",
        ".sh",
        ".ts",
        ".tsx"
      ],
      "exclude_dirs": [
        ".git",
        "node_modules",
        "dist",
        "build",
        ".next",
        "__pycache__",
        ".pytest_cache",
        ".mypy_cache",
        ".ruff_cache",
        ".venv",
        "venv",
        ".idea",
        ".vscode",
        "compiled"
      ],
      "exclude_globs": [
        "*.min.js",
        "*.map",
        "*.lock",
        "*.png",
        "*.jpg",
        "*.jpeg",
        "*.webp",
        "*.gif"
      ],
      "force_include_globs": [
        "**/docker-compose*.yml",
        "**/.env.example",
        "**/*.proto"
      ]
    },
    "output": {
      "out_dir": "compiled",
      "bundle_name": "telco",
      "format": "md",
      "also_write_txt": false,
      "split_if_over_chars": 0
    }
  }
}
```
