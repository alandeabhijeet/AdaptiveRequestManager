# Adaptive Request Controller for FastAPI

`adaptive` is a lightweight, in-process admission controller for FastAPI. It protects request deadlines and preserves useful responses under load by selecting one of three execution modes before the endpoint runs:

| Mode | Behaviour |
|---|---|
| **FULL** | Executes the complete request |
| **DEGRADED** | Executes the core request and skips work marked as optional |
| **REJECTED** | Returns `503 Service Unavailable` before application work begins |

The controller learns recent behaviour independently for each normalized route. It combines route latency, dependency health, event-loop utilization, thread-pool saturation, file-descriptor pressure, and circuit state without storing individual requests or requiring an external data service.

## Key capabilities

- Deadline-aware admission before endpoint execution
- Graceful degradation through `@adaptive.optional`
- Route-level circuit isolation with controlled recovery
- Adaptive estimates based on recent P95 latency
- CPU, database, and external-service pressure signals
- Constant memory per route and bounded request-local state
- Lock-free system reads and healthy-circuit admission
- No service endpoint, dashboard, database, or network dependency in the core
- Optional, independently enabled monitoring over HTTP and gRPC (`adaptive.monitoring`)

---

## Installation

```bash
pip install adaptive
```

Requirements: Python 3.10 or later and FastAPI.

---

## Quick start

### Instrument the application

```python
from fastapi import FastAPI
from adaptive import Adaptive

app = FastAPI()
adaptive = Adaptive()
adaptive.instrument(app)
```

`instrument()` installs the admission middleware and integrates the background system sampler with the application's lifespan.

### Describe dependency work

Dependency instrumentation helps the estimator distinguish CPU-heavy routes from database and external-service routes.

```python
@adaptive.track("database")
async def load_user(user_id: int):
    ...


@adaptive.track("external")
async def call_payment_provider(order):
    ...


@adaptive.track("cpu")
def hash_password(raw_password: str):
    ...
```

Supported categories are `cpu`, `database`, and `external`.

### Define graceful fallbacks

```python
@adaptive.optional(fallback_factory=list)
@adaptive.track("external")
async def recommendations(user_id: int):
    ...


@app.get("/users/{user_id}/feed")
async def user_feed(user_id: int):
    user = await load_user(user_id)
    related = await recommendations(user_id)
    return {"user": user, "recommendations": related}
```

When the request runs in degraded mode, `recommendations()` is not invoked and returns a fresh empty list. The core response remains available.

Use `fallback` for immutable values:

```python
@adaptive.optional(fallback=None)
async def generate_summary(document):
    ...
```

Use the request mode directly when optional work spans several statements:

```python
if not adaptive.is_degraded():
    response["summary"] = await generate_summary(document)
```

Place `@adaptive.optional` above `@adaptive.track`. A skipped optional function is then excluded from dependency-call statistics.

Outside an adaptive request, optional functions execute normally. This preserves predictable behaviour in scripts, tests, background jobs, and management commands.

### Supply a deadline

Clients or gateways may send the remaining request budget in milliseconds:

```http
GET /users/42/feed HTTP/1.1
x-request-deadline-ms: 800
```

Accepted headers, in precedence order:

1. `x-request-deadline-ms`
2. `x-timeout-ms`
3. `x-request-timeout`

A missing header means no time deadline unless `default_deadline_ms` is configured. Requests without a deadline may still be degraded or rejected by system-load and circuit policies.

---

## Execution model

```mermaid
flowchart LR
    C["Client or gateway"] --> M["Adaptive middleware"]
    M --> R["Resolve normalized route"]
    R --> A["Admission engine"]

    S["Background system sampler"] -->|"Immutable load sample"| A
    T["Per-route recent state"] -->|"P95, optional time, failures, dependencies"| A
    CB["Per-route circuit"] -->|"Circuit state"| A

    A -->|"FULL"| F["Run complete endpoint"]
    A -->|"DEGRADED"| D["Run endpoint and skip optional work"]
    A -->|"REJECTED"| X["Return 503"]

    F --> O["Classify outcome and update route state"]
    D --> O
    O --> T
    O --> CB
```

### Request lifecycle

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant MW as AdaptiveMiddleware
    participant RR as RouteResolver
    participant AE as AdmissionEngine
    participant ST as ApplicationState
    participant RT as RouteTracker
    participant CB as RouteCircuitBreaker
    participant EP as Endpoint

    C->>MW: HTTP request with optional deadline header
    MW->>RR: resolve(scope)
    RR-->>MW: normalized route template
    MW->>AE: evaluate(scope, route)
    AE->>AE: Read deadline header
    AE->>ST: get_system_snapshot()

    alt Event-loop CPU or open files over the hard limit
        AE-->>MW: REJECTED, SYSTEM_OVERLOADED
        MW-->>C: 503 Service Unavailable
    else System within limits
        AE->>RT: control_view()
        RT-->>AE: P95, optional time, dependency rates, circuit evidence
        AE->>CB: admit(evidence)
        alt Circuit is not admitting traffic
            AE-->>MW: REJECTED, CIRCUIT_OPEN
            MW-->>C: 503 Service Unavailable
        else Probe permit granted
            AE-->>MW: FULL with probe permit
        else Normal or recovery admission
            AE->>AE: Estimate full and degraded duration, choose mode
            alt Neither estimate fits the deadline
                AE->>CB: Release any recovery permit as neutral
                AE-->>MW: REJECTED, DEADLINE_EXCEEDED
                MW-->>C: 503 Service Unavailable
            else Full or degraded estimate fits
                AE-->>MW: FULL or DEGRADED
            end
        end
    end

    opt Request was admitted
        MW->>MW: Create request context with the chosen mode
        MW->>EP: Call endpoint
        Note over EP: Tracked calls are counted. In DEGRADED mode, optional functions return their fallback without running.
        EP-->>MW: Response
        MW-->>C: Response, with x-adaptive-degraded header when degraded
        MW->>RT: record_completion(duration, outcome, dependency use, mode)
        opt Probe or recovery permit present
            MW->>AE: complete_circuit_request(route, permit, outcome)
            AE->>CB: complete(permit, outcome, evidence)
        end
        MW->>MW: Reset request context
    end
```

The middleware performs admission before request-body validation and endpoint execution. A rejected request does not consume database connections, external API quota, CPU-intensive application work, or optional AI inference.

Learning happens after the response has been sent, so recording a completion never adds latency to that response. The permit release and the context reset run in `finally` blocks, so they also run when the endpoint raises an exception.

---

## UML model

### Package structure

Dependencies point in one direction. The core does not depend on monitoring, and monitoring only uses the core's read-only views.

```mermaid
flowchart TB
    App["Your FastAPI application"]

    subgraph Core["adaptive (core)"]
        SDK["sdk: Adaptive"]
        MW["middleware: AdaptiveMiddleware, RouteResolver"]
        ADM["admission: AdmissionEngine, RouteCircuitBreaker, estimator"]
        MET["metrics: RouteTracker, DecayedHistogram"]
        RUN["runtime: ApplicationState, RequestContext"]
        SYS["system: BackgroundSampler"]
        INS["instrumentation: track, optional"]
        CFG["configuration: AdaptiveConfig, AdmissionConfig, CircuitConfig"]
    end

    subgraph Mon["adaptive.monitoring (optional)"]
        MRT["runtime: Monitoring"]
        MSN["snapshot: SnapshotProvider"]
        MHT["http_server: Starlette app, embedded uvicorn"]
        MGR["grpc_server: grpc.aio service"]
        MAU["auth and config: TokenVerifier, MonitoringConfig"]
    end

    App --> SDK
    App --> INS
    App -.->|"only if enabled"| MRT
    SDK --> MW
    SDK --> SYS
    MW --> ADM
    MW --> RUN
    ADM --> MET
    RUN --> MET
    SYS --> RUN
    INS --> RUN
    ADM --> CFG
    MRT --> MSN
    MRT --> MHT
    MRT -.->|"lazy import"| MGR
    MHT --> MAU
    MGR --> MAU
    MSN -->|"read-only views"| SDK
```

### Core classes

```mermaid
classDiagram
    direction LR

    class Adaptive {
        +AdaptiveConfig config
        +AdmissionConfig admission_config
        +ApplicationState state
        +AdmissionEngine admission_engine
        +BackgroundSampler sampler
        +instrument(app)
        +track(resource)$
        +optional(fallback, fallback_factory)$
        +is_degraded()$ bool
    }

    class AdaptiveMiddleware {
        <<ASGI middleware>>
    }

    class RouteResolver {
        +resolve(scope) str
    }

    class AdmissionEngine {
        +evaluate(scope, route) AdmissionDecision
        +complete_circuit_request(route, permit, outcome) CircuitState
        +extract_deadline_ms(scope) float
        +circuits() tuple
    }

    class RouteCircuitBreaker {
        +CircuitState state
        +admit(evidence) tuple
        +complete(permit, outcome, evidence) tuple
        +describe() CircuitDescription
    }

    class ApplicationState {
        +get_or_create_route_tracker(route) RouteTracker
        +get_system_snapshot() SystemMetricsSnapshot
        +update_system_snapshot(snapshot)
        +route_trackers() tuple
    }

    class RouteTracker {
        +record_completion(duration, outcome, usage, degraded, optional_ms)
        +control_view() tuple
        +circuit_evidence() CircuitEvidence
        +reset_stage_evidence()
    }

    class DecayedHistogram {
        +record(duration_ms, now)
        +p95 float
    }

    class BackgroundSampler {
        +start()
        +stop()
    }

    class LoopCpuMeter {
        +read() float
    }

    class FdUsageMeter {
        +read() float
    }

    class RequestContext {
        +bool degraded
        +record_resource(resource, success)
        +record_optional(duration_ms)
    }

    class AdmissionDecision {
        <<frozen dataclass>>
        +bool accepted
        +AdmissionReason reason
        +float estimated_duration_ms
        +bool degraded
        +CircuitPermit circuit_permit
    }

    class RouteControlSnapshot {
        <<frozen dataclass>>
        +float sample_size
        +float p95_latency_ms
        +float optional_ms_per_request
        +bool cpu_heavy
        +bool uses_database
    }

    class CircuitEvidence {
        <<frozen dataclass>>
        +float stable_failure_rate_percent
        +float fast_failure_rate_percent
        +int stage_eligible_count
    }

    class SystemMetricsSnapshot {
        <<frozen dataclass>>
        +float cpu_percent
        +float thread_pool_usage
        +float fd_usage_percent
    }

    class CircuitState {
        <<enumeration>>
        CLOSED
        OPEN
        HALF_OPEN
        RECOVERY
    }

    Adaptive *-- ApplicationState
    Adaptive *-- AdmissionEngine
    Adaptive *-- BackgroundSampler
    Adaptive ..> AdaptiveMiddleware : installs
    AdaptiveMiddleware --> RouteResolver
    AdaptiveMiddleware --> AdmissionEngine
    AdaptiveMiddleware --> ApplicationState
    AdaptiveMiddleware ..> RequestContext : creates per request
    AdmissionEngine --> ApplicationState
    AdmissionEngine "1" *-- "many" RouteCircuitBreaker
    AdmissionEngine ..> AdmissionDecision : returns
    ApplicationState "1" *-- "many" RouteTracker
    ApplicationState o-- SystemMetricsSnapshot
    RouteTracker *-- DecayedHistogram
    RouteTracker ..> RouteControlSnapshot : produces
    RouteTracker ..> CircuitEvidence : produces
    RouteCircuitBreaker --> CircuitState
    BackgroundSampler *-- LoopCpuMeter
    BackgroundSampler *-- FdUsageMeter
    BackgroundSampler --> ApplicationState : publishes samples
```

### Monitoring classes

```mermaid
classDiagram
    direction LR

    class Monitoring {
        +MonitoringConfig config
        +SnapshotProvider provider
        +http_port int
        +grpc_port int
        +running bool
        +start()
        +stop()
        +attach(app) Monitoring
    }

    class MonitoringConfig {
        <<frozen dataclass>>
        +str host
        +int http_port
        +int grpc_port
        +bool allow_insecure_remote
        +float snapshot_cache_seconds
        +int max_concurrent_requests
        -bytes _token_digest
        +from_env(variable)$ MonitoringConfig
        +verifier TokenVerifier
        +clamp_watch_interval(seconds) float
    }

    class TokenVerifier {
        -bytes _digest
        +verify(token) bool
        +verify_authorization(header) bool
    }

    class SnapshotProvider {
        +get() MonitoringSnapshot
    }

    class MonitoringSnapshot {
        <<frozen dataclass>>
        +int schema_version
        +float generated_at_unix
        +ProcessInfo process
        +SystemInfo system
        +tuple~RouteInfo~ routes
    }

    class RouteInfo {
        <<frozen dataclass>>
        +str route
        +RouteLearning learning
        +RouteEvidence evidence
        +CircuitInfo circuit
    }

    class EmbeddedHttpServer {
        +bound_port int
        +start()
        +stop()
    }

    class BearerAuthMiddleware {
        <<ASGI middleware>>
    }

    class EmbeddedGrpcServer {
        +bound_port int
        +start()
        +stop()
    }

    class TokenAuthInterceptor {
        +intercept_service(continuation, details)
    }

    class MonitoringServicer {
        +GetSnapshot(request, context) Snapshot
        +WatchSnapshot(request, context) stream
    }

    Monitoring *-- MonitoringConfig
    Monitoring *-- SnapshotProvider
    Monitoring *-- EmbeddedHttpServer
    Monitoring *-- EmbeddedGrpcServer
    Monitoring --> Adaptive : reads
    MonitoringConfig ..> TokenVerifier : creates
    SnapshotProvider ..> MonitoringSnapshot : builds and caches
    MonitoringSnapshot "1" *-- "many" RouteInfo
    EmbeddedHttpServer --> BearerAuthMiddleware
    BearerAuthMiddleware --> TokenVerifier
    EmbeddedGrpcServer --> TokenAuthInterceptor
    EmbeddedGrpcServer --> MonitoringServicer
    TokenAuthInterceptor --> TokenVerifier
    MonitoringServicer --> SnapshotProvider
    EmbeddedHttpServer --> SnapshotProvider
```

### Deployment

Everything runs inside one worker process, on one event loop.

```mermaid
flowchart LR
    Client["API clients"] -->|"application port"| AppServer
    Operator["Operators and collectors"] -->|"127.0.0.1:9180, HTTP"| MonHttp
    Operator -->|"127.0.0.1:9181, gRPC"| MonGrpc

    subgraph Worker["One worker process, one event loop"]
        AppServer["Application server, for example uvicorn"]
        AppServer --> Middleware["AdaptiveMiddleware"]
        Middleware --> Endpoints["FastAPI endpoints"]
        Sampler["BackgroundSampler task, every 1 s"]
        MonHttp["Monitoring HTTP task"]
        MonGrpc["Monitoring gRPC server"]
        State[("Per-route state and circuits")]
        Middleware --> State
        Sampler --> State
        MonHttp -->|"read-only"| State
        MonGrpc -->|"read-only"| State
    end
```

### Monitoring request

```mermaid
sequenceDiagram
    autonumber
    participant Op as Operator
    participant Auth as Bearer middleware or gRPC interceptor
    participant SP as SnapshotProvider
    participant Core as Adaptive core state

    Op->>Auth: GET /v1/snapshot or GetSnapshot, with the token
    Auth->>Auth: SHA-256 of the presented token, constant-time compare
    alt Token missing, malformed, or wrong
        Auth-->>Op: 401 or UNAUTHENTICATED, fixed message
    else Token valid
        Auth->>SP: get()
        alt Cached snapshot younger than 250 ms
            SP-->>Auth: cached snapshot
        else Cache expired
            SP->>Core: route_trackers(), circuits(), get_system_snapshot()
            Core-->>SP: read-only views
            SP-->>Auth: new snapshot
        end
        Auth-->>Op: JSON or protobuf snapshot
    end
```

---

## Admission policy

### System hard limits

A request is rejected before route execution when either condition is true:

```text
event-loop CPU >= emergency_cpu_percent
file-descriptor usage >= emergency_fd_percent
```

File-descriptor pressure is available on Linux and macOS. On platforms without a comparable per-process limit, this signal is absent rather than approximated.

### Full and degraded estimates

The estimator calculates two durations:

$$E_{full} = P95 \times M$$

$$E_{degraded} = \max(0, P95 - O) \times M$$

Where:

- $P95$ is the route's recent P95 duration from full requests.
- $O$ is the recent average time spent in optional work per full request.
- $M$ is the current pressure multiplier.

$$M = 1 + P_{cpu} + P_{database} + P_{pool} + P_{external}$$

The individual penalties are:

$$P_{cpu} = \frac{CPU - 70}{30}$$

when event-loop CPU exceeds 70% and the route recently performed tracked CPU work; otherwise it is zero.

$$P_{dependency} = \min(2, 3 \times errorRate)$$

for database and external dependencies.

$$P_{pool} = (poolUsage - 0.8) \times 5$$

when the route uses the database and the default worker pool is more than 80% occupied; otherwise it is zero.

### Mode selection

```mermaid
flowchart TD
    Start["Request"] --> Hard{"Hard system limit exceeded?"}
    Hard -->|"Yes"| RejectSystem["Reject: SYSTEM_OVERLOADED"]
    Hard -->|"No"| Open{"Route circuit admits?"}
    Open -->|"No"| RejectCircuit["Reject: CIRCUIT_OPEN"]
    Open -->|"Yes"| FitFull{"Full estimate fits deadline?"}
    FitFull -->|"Yes and load normal"| Full["FULL"]
    FitFull -->|"Yes but load high"| Optional{"Route has learned optional work?"}
    Optional -->|"No"| Full
    Optional -->|"Yes"| FitDegraded{"Degraded estimate fits deadline?"}
    FitFull -->|"No"| FitDegraded
    FitDegraded -->|"Yes"| Degraded["DEGRADED"]
    FitDegraded -->|"No"| RejectDeadline["Reject: DEADLINE_EXCEEDED"]
```

High load means event-loop CPU is at least 70% or the default worker pool is at least 80% occupied. If no deadline exists, duration estimates always fit; system pressure can still select degraded mode.

Routes with fewer than five recent full requests use a 10 ms cold-start estimate. Probe requests execute in full because their purpose is to verify route health.

---

## Circuit isolation and recovery

Each normalized route owns an independent circuit. A failing payment route therefore does not disable login, health, or catalogue routes.

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN: Stable or fast failure threshold
    OPEN --> HALF_OPEN: Probe backoff elapsed
    HALF_OPEN --> OPEN: Probe failed or neutral
    HALF_OPEN --> RECOVERY: Required probes succeeded
    RECOVERY --> OPEN: Recovery request failed
    RECOVERY --> RECOVERY: Advance 10% to 35% to 70%
    RECOVERY --> CLOSED: Final stage remained healthy
```

Opening uses two recency-weighted signals:

| Signal | Default memory | Opening rule |
|---|---:|---|
| Stable | 20 s time constant | At least 20 effective requests and at least 50% failures |
| Fast | 3 s time constant | At least 10 effective requests and at least 70% failures |

Only 5xx responses and uncaught exceptions are failures. A 4xx response is a client outcome, not a service failure. Cancellation is neutral.

Probes use exponential backoff:

$$delay_k = \min(maximum, initial \times multiplier^k)$$

With the default policy, waits progress through approximately 1 s, 1 s, 2 s, 4 s, and continue up to 30 s. A completed recovery resets the backoff.

Recovery admits deterministic shares of traffic: 10%, then 35%, then 70%. A stage advances only after enough time, enough requests, and an acceptable failure rate. Stage evidence is exact and resets at each transition, so stale failures cannot influence the next stage.

---

## Performance-oriented implementation

### Exponentially decayed state in O(1)

A fixed 60-second window commonly uses one bucket per second. Reading it requires an O(B) scan, and its memory is O(B × H), where B is the number of time buckets and H is the number of latency ranges. Storing raw requests requires unbounded O(n) memory.

`adaptive` represents recent counters as exponentially decayed sums:

$$N(t) = \sum_k w_k e^{-(t-t_k)/\tau}$$

The complete history does not need to be stored. Given the previous value, one update is:

$$N \leftarrow N e^{-\Delta t/\tau} + w$$

By induction, this recurrence equals the complete weighted sum. The constant-time implementation therefore changes storage and execution cost without approximating the sum itself.

All stable counters on one route share a timestamp, and all fast counters share that same timestamp with a second decay factor. Updating the complete route state costs two exponential calculations and a fixed set of multiplications, independent of route traffic and process lifetime.

With τ = 20 seconds:

$$e^{-60/20} = e^{-3} \approx 0.05$$

An event retains approximately 5% of its weight after 60 seconds. This provides a smooth recent window without hard expiry boundaries.

Error and call counters decay by the same factor, which cancels in their ratio:

$$\frac{E e^{-\Delta t/\tau}}{C e^{-\Delta t/\tau}} = \frac{E}{C}$$

A presence gate suppresses dependency error rates after recent call weight falls below 0.01. Without this gate, a single historical failure would preserve the same ratio indefinitely while numerator and denominator decayed together.

| Representation | Update | Read | Memory per route | Background expiry |
|---|---:|---:|---:|---:|
| Event history | O(1) | O(n) | O(n) | Required |
| 60-bucket ring | O(1) amortized | O(B × H) | O(B × H) | Required |
| Lazy exponential state | **O(1)** | **O(1)** | **O(H)** | **None** |

### Forward-decay latency histogram

P95 drives both duration estimates. Raw samples would need O(n) storage and sorting. A traditional decayed histogram would multiply every range on every request.

The implementation uses forward decay. New samples receive a weight relative to a fixed origin:

$$w(t) = e^{(t-t_0)/\tau}$$

Only relative weights affect a percentile. Increasing new weights is mathematically equivalent to decreasing old weights, but avoids touching every stored range during decay.

- Record: one exponential calculation, O(log H) range lookup, and O(H) cumulative scan.
- Read: O(1), because P95 is cached after each completed full request.
- Memory: O(H); the default H is 16, so this is constant per route.

The reported value is the largest recent latency in the range containing the weighted 95th percentile. If the true percentile $q$ is in range $i$:

$$b_{i-1} < q \le max_i \le b_i$$

`max_i` is therefore a conservative upper bound, but is substantially tighter than returning the configured range limit. For example, recent values between 101 and 112 ms report 112 ms rather than the 250 ms range boundary.

Forward weights are rescaled when the exponent exceeds $\ln(10^{12})$. The implementation checks the exponent before calling `exp`, preventing overflow when the next request follows a long idle period. The rescale preserves every relative weight, so it does not change P95.

### Event-loop CPU instead of process CPU per core

Python async request handling runs on one event-loop thread. Process CPU divided by the machine's core count under-reports saturation: on a 22-core host, one fully occupied event-loop thread would appear approximately 5% busy. Host core counts are also misleading inside CPU-limited containers.

The sampler measures the event-loop thread directly:

$$U = \frac{\Delta threadTime}{\Delta wallTime} \times 100\%$$

100% means that the event-loop thread was continuously executing work during the sample interval, independent of host core count or container limits. The measurement uses two standard-library clock reads per sampling interval.

### Queueing model correction

An earlier design added an estimated queue delay using Little's law:

$$W = \frac{L}{\lambda}$$

That term was removed. Route P95 already includes observed waiting, and asynchronous requests do not execute in one serial queue. On a quiet route with a low measured arrival rate, the formula could estimate tens of seconds for a request that completed in tens of milliseconds. The current model avoids double counting and relies on observed P95, event-loop CPU, and worker-pool saturation.

### Stable degradation feedback

Degradation changes the measurement being controlled: a degraded request is faster because it skips work. Feeding that duration back into P95 would reduce the estimate, restore full mode, increase latency, and create an oscillation.

The controller prevents that feedback loop by learning P95 and optional duration only from full requests. Degraded successes remain successes for circuit evidence; graceful degradation cannot trip the circuit and turn partial availability into an outage.

If all full-mode evidence becomes stale, its effective count drops below the presence gate. The route stops relying on its old optional-time estimate and relearns in full mode.

### Concurrency strategy

| Path | Implementation |
|---|---|
| System load | Background sampler publishes one immutable snapshot by reference replacement; admission reads it without a lock |
| Route lookup | Lock-free dictionary read; double-checked locking only when a route is first observed |
| Healthy circuit | Lock-free closed-state check; a concurrent transition may admit a bounded number of extra requests |
| Route state | One short lock around arithmetic; no I/O and no history scan |
| Request context | `ContextVar` isolation plus a request-local lock for calls completed by worker threads |
| Circuit probes | Unique permits are atomically created and consumed exactly once |

The middleware releases probe and recovery permits from a `finally` block. A failure while recording route metrics cannot leave a circuit permanently waiting for a permit.

### Complexity summary

Let N be the number of registered application routes, R the number of routes observed, H the fixed number of latency ranges (16 by default), D the number of request headers, and K the supported dependency categories (3).

| Operation | Time | Memory |
|---|---:|---:|
| Resolve route template | O(N) | O(1) |
| Parse deadline | O(D) | O(1), except up to three matching headers |
| Read system load | O(1) | O(1) |
| Read route state | O(1) | O(1) result |
| Healthy circuit check | O(1) | O(1) |
| Estimates and mode selection | O(1) | O(1) |
| Tracked call | O(1) | O(1) update |
| Optional call | O(1) | O(1) |
| Completion | O(H), constant for fixed H | O(1) |
| Route state | — | O(H), independent of request volume |
| Request-local state | — | O(K), at most three entries |
| All route state | — | O(R × H) |

Route resolution is the only request step whose cost grows with application route count. All learning and decision operations are independent of traffic history.

---

## System design principles

| Principle | Application |
|---|---|
| Admission control | Rejects before consuming application dependencies |
| Graceful degradation | Removes optional work before removing availability |
| Bulkhead isolation | Independent state and circuit per normalized route |
| Circuit breaker | Stops repeated calls to a failing route |
| Controlled recovery | Atomic probes, exponential backoff, deterministic staged traffic |
| Bounded resources | Constant route state and request-local state; no event history |
| Measurement off the hot path | System signals sampled in the background |
| Conservative estimation | P95 and upper-bound histogram estimates rather than averages |
| Stable feedback control | Full-only latency learning prevents mode oscillation |
| Fail-safe cleanup | Permit release and context reset are protected by `finally` blocks |
| Explicit semantics | No default deadline unless configured; neutral outcomes do not become failures |
| Minimal operational surface | No endpoint, sidecar, database, or remote dependency in the core; monitoring is opt-in |

---

## Performance

`test/performance/test_overhead.py` runs the same FastAPI application with and without `adaptive`. Requests are invoked directly through ASGI, excluding network and server noise. Each benchmark request executes two tracked CPU calls and one tracked database call.

A quiet-machine measurement produced:

| Scenario | Without library | With library | Added time |
|---|---:|---:|---:|
| One route | 55 µs | 94 µs | 39 µs |
| 50 routes, first route | 60 µs | 90 µs | 30 µs |
| 50 routes, last route | 88 µs | 153 µs | 65 µs |
| 50 routes, all routes in rotation | 76 µs | 128 µs | 52 µs |
| 50 routes, 50 concurrent requests | 77 µs | 128 µs | 51 µs |

Isolated steps on the same run:

| Step | Time |
|---|---:|
| Route resolution, first of 50 | 3.3 µs |
| Route resolution, last of 50 | 31 µs |
| System, circuit, estimate, and mode decision | 5–9 µs |
| Record completion | 2–3.5 µs |

Absolute times depend on hardware and current machine load. The relevant comparison is the paired “without” and “with” result from the same run. The benchmark has generous regression limits: 300 µs total added time and 100 µs for an individual control step.

For a 10 ms API request, 30–65 µs is approximately 0.3–0.7%. For external APIs, database calls, and AI inference measured in tens of milliseconds to seconds, the controller's decision cost is small relative to the work it can avoid.

```bash
pytest test/performance -s
```

---

## Optional monitoring

`adaptive.monitoring` exposes the controller's complete live state on separate ports, over HTTP/JSON, gRPC/protobuf, or both. It is a separate package that reads the core's state through read-only views. The core never imports it, and it adds no work to the request path.

```bash
pip install "adaptive[monitoring]"
export ADAPTIVE_MONITOR_TOKEN="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
```

```python
from adaptive import Adaptive
from adaptive.monitoring import Monitoring, MonitoringConfig

adaptive = Adaptive()
adaptive.instrument(app)
Monitoring(adaptive, MonitoringConfig.from_env()).attach(app)
```

The servers start after the application's startup and stop before its shutdown, on the application's own event loop.

```mermaid
flowchart LR
    Core["Core state: system sample, routes, circuits"] -->|"read-only, cached 250 ms"| Snap["Snapshot"]
    Snap --> HTTP["HTTP 127.0.0.1:9180"]
    Snap --> GRPC["gRPC 127.0.0.1:9181"]
    HTTP --> H["Authorization: Bearer token"]
    GRPC --> G["authorization metadata"]
```

### What is exposed

| Section | Content |
|---|---|
| `system` | Event-loop CPU, thread-pool usage, open-file usage |
| `routes[].learning` | Sample size, P95, optional time, dependency markers and error rates |
| `routes[].evidence` | Stable, fast, and recovery-stage failure evidence |
| `routes[].circuit` | State, active permits, backoff, half-open successes, recovery stage, time until next probe |
| `process` | PID, library version, monitor uptime |

### Endpoints

| Purpose | HTTP | gRPC (`adaptive.monitoring.v1.MonitoringService`) |
|---|---|---|
| Current state | `GET /v1/snapshot` | `GetSnapshot` |
| Live updates | `GET /v1/watch?interval=1` (Server-Sent Events) | `WatchSnapshot` (server streaming) |
| Liveness | `GET /healthz` (no token, no data) | — |

```bash
curl -H "Authorization: Bearer $ADAPTIVE_MONITOR_TOKEN" http://127.0.0.1:9180/v1/snapshot

grpcurl -plaintext -import-path src/adaptive/monitoring/proto -proto monitoring.proto \
  -H "authorization: Bearer $ADAPTIVE_MONITOR_TOKEN" \
  127.0.0.1:9181 adaptive.monitoring.v1.MonitoringService/GetSnapshot
```

Both protocols carry identical content; a test asserts that the protobuf message, converted to JSON, equals the HTTP response.

### Security

- The token is required (at least 32 characters) and is kept only as a SHA-256 digest. It never appears in `repr`, logs, or responses.
- Tokens are compared in constant time (`hmac.compare_digest` over equal-length digests).
- Only the `Authorization` header or `authorization` metadata is accepted, never a query string.
- Missing, malformed, and wrong tokens receive the same `401` or `UNAUTHENTICATED` response.
- TLS is not yet supported. Servers bind to `127.0.0.1` by default, and binding any other address requires `allow_insecure_remote=True`.
- Concurrency is limited per protocol (`503` or `RESOURCE_EXHAUSTED` when full), so monitoring cannot crowd out application traffic.

### Configuration

| Field | Default | Description |
|---|---|---|
| `api_token` | required | Use `MonitoringConfig.from_env("ADAPTIVE_MONITOR_TOKEN")` |
| `host` | `127.0.0.1` | Bind address |
| `http_port` / `grpc_port` | `9180` / `9181` | `None` disables a protocol; `0` picks a free port |
| `allow_insecure_remote` | `False` | Required for non-loopback hosts |
| `snapshot_cache_seconds` | `0.25` | Clients within this window share one snapshot build |
| `max_concurrent_requests` | `8` | Open requests and streams per protocol |
| `watch_interval_seconds` / `min_watch_interval_seconds` | `1.0` / `0.25` | Default and minimum streaming interval |

HTTP-only monitoring does not require `grpcio`. Each worker process serves its own state; with several workers, give each one its own ports.

### HTTP vs gRPC

Measured by `test/performance/test_monitoring_protocols.py` on loopback:

| Metric | 50 routes: HTTP | 50 routes: gRPC | 500 routes: HTTP | 500 routes: gRPC |
|---|---:|---:|---:|---:|
| Payload | 28.5 KB | 4.8 KB | 283.6 KB | 47.9 KB |
| Request round trip | 7.5 ms | 1.8 ms | 23.5 ms | 8.7 ms |
| Snapshot build | 0.74 ms | (shared) | 7.1 ms | (shared) |

Protobuf payloads are about six times smaller, and gRPC round trips are 2.7–4 times faster, mostly because the client decodes binary instead of parsing JSON text. HTTP remains the simpler choice for people, scripts, and generic proxies. Design decisions are recorded in `brainstroming/MONITORING_ARCHITECTURE.md`.

---

## Configuration reference

### `AdaptiveConfig`

| Field | Default | Description |
|---|---|---|
| `sampling_interval_seconds` | `1.0` | Interval for event-loop CPU, thread-pool, and open-file sampling |
| `latency_histogram_bounds_ms` | 1 to 60,000 ms across 15 bounds | Fixed P95 ranges plus overflow |
| `stable_decay_seconds` | `20.0` | Time constant for P95, optional time, dependency rates, and stable circuit evidence |
| `fast_decay_seconds` | `3.0` | Time constant for fast circuit evidence |

### `AdmissionConfig`

| Field | Default | Description |
|---|---:|---|
| `emergency_cpu_percent` | `90.0` | Hard event-loop CPU limit; rejects requests |
| `emergency_fd_percent` | `90.0` | Hard open-file limit; rejects requests on Linux/macOS |
| `degrade_cpu_percent` | `70.0` | Soft event-loop CPU limit; skips optional work where available |
| `degrade_thread_pool_usage` | `0.8` | Soft worker-pool limit; skips optional work where available |
| `default_deadline_ms` | `None` | Budget for requests without a header; `None` means no time deadline |
| `min_samples_for_prediction` | `5` | Recent full requests required before using learned estimates |
| `circuit` | `CircuitConfig()` | Route circuit policy |

### `CircuitConfig`

| Field | Default | Description |
|---|---:|---|
| `stable_min_eligible_requests` | `20` | Stable evidence gate |
| `stable_open_error_percent` | `50.0` | Stable opening threshold |
| `fast_min_eligible_requests` | `10` | Fast evidence gate |
| `fast_open_error_percent` | `70.0` | Fast opening threshold |
| `initial_probe_backoff_seconds` | `1.0` | Initial probe delay |
| `maximum_probe_backoff_seconds` | `30.0` | Maximum probe delay |
| `backoff_multiplier` | `2.0` | Failed-probe backoff multiplier |
| `max_half_open_probes` | `1` | Concurrent probes |
| `half_open_successes_required` | `3` | Probe successes before recovery |
| `recovery_stage_percentages` | `(10, 35, 70)` | Traffic shares during recovery |
| `recovery_stage_min_requests` | `20` | Minimum requests before stage advance |
| `recovery_stage_min_seconds` | `2.0` | Minimum stage duration |
| `recovery_stage_max_error_percent` | `10.0` | Maximum failure rate for stage advance |

Configuration objects are frozen and validated during construction. Invalid thresholds fail during application startup rather than during traffic.

---

## HTTP contract

### Degraded response

The application controls the fallback body and status. The middleware adds:

```http
x-adaptive-degraded: 1
```

### Rejected response

```http
HTTP/1.1 503 Service Unavailable
content-type: application/json
retry-after: 1
x-adaptive-action: shed
x-adaptive-reason: DEADLINE_EXCEEDED

{
  "error": "Service Overloaded (Load Shedding)",
  "reason": "DEADLINE_EXCEEDED",
  "estimated_duration_ms": 152.4,
  "remaining_deadline_ms": 60.0,
  "circuit_state": "CLOSED"
}
```

| Reason | Meaning |
|---|---|
| `SYSTEM_OVERLOADED` | Event-loop CPU or open-file usage crossed a hard limit |
| `CIRCUIT_OPEN` | The normalized route is failing and is not admitting traffic |
| `DEADLINE_EXCEEDED` | The request cannot satisfy its deadline even with optional work removed |

WebSocket and lifespan events pass through unchanged.

---

## Verification

The test suite covers deterministic unit behaviour, real-server behaviour, concurrency, numerical stability, and overhead.

| Suite | Coverage |
|---|---|
| Route state | Decay vs. direct weighted sums, P95 vs. brute-force weighted quantiles, numerical rescaling, long-idle overflow, dependency presence gates, full-only learning, concurrent writers |
| Admission | Every pressure penalty, every mode branch, header precedence, no-deadline semantics, lock-free healthy circuit |
| Circuit | Stable and fast opening, atomic permits, backoff, staged recovery, stale permit handling |
| Degradation | Sync and async optional work, fresh fallbacks, timing, response headers, inline mode checks |
| Sampler | Controlled-clock and real event-loop CPU, thread-pool usage, open-file percentage |
| Middleware | Fixed rejection contract, exception cleanup, permit release after recording failure |
| Integration | Real uvicorn traffic, 460-request mixed load, route normalization, circuit isolation and recovery, deadline rejection, degraded fallback |
| Performance | Paired with/without measurements across one route, 50 routes, and concurrent requests |

Run all tests:

```bash
pytest
```

The core has no service endpoint or telemetry dependency. For a live view of the controller's state, enable the optional [monitoring module](#optional-monitoring).

---

## Scope and known limitations

- State is local to each worker process. This is intentional for local admission and fault isolation; multiple workers learn independently.
- Route resolution scans registered FastAPI routes before dispatch and is O(N). It currently repeats FastAPI's own route matching and is the largest variable overhead. Moving the decision immediately after FastAPI's routing is the primary performance opportunity.
- The deadline is evaluated at admission. The middleware does not cancel an already-running handler when its budget expires.
- Deadline headers represent a remaining duration, not an absolute end time; time already spent in upstream gateways is included only if the gateway reduces the forwarded budget.
- The degraded estimate subtracts mean optional time from P95 latency. This is a deliberate low-cost approximation and is biased towards the full estimate.
- Default pressure coefficients are engineering starting points and should be validated against production workloads.