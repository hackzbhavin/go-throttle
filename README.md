# go-throttle

Production-grade, per-entity throttling in Go.

Built after studying how Shopify and Netflix handle throttling at scale — not a tutorial, an actual system with failure modes, a 3-mode state machine, and k6 load tests.

---

## The Problem

No API gateway. Throttling must happen at the app layer, scoped to `entity_id`, so one customer being throttled has **zero effect** on others.

The tricky part: two servers sharing Redis is easy. But when Redis goes down, two in-memory stores diverge and silently **double your effective limit**. This repo solves that.

---

## Architecture

### 3-Mode State Machine

```
REDIS ──(3 failures)──► PEER SYNC ──(5 failures)──► LOCAL / NODE_COUNT
  ▲                          │                              │
  └──────── Redis ping ok ───┴──────────────────────────────┘
```

| Mode | Enforcement | Tradeoff |
|------|-------------|----------|
| **REDIS** | Lua atomic token bucket. One source of truth. | ~5-20ms cross-DC latency on each request |
| **PEER** | Nodes gossip snapshots every 100ms. Min tokens wins. | Max overshoot window = 1 gossip cycle |
| **LOCAL** | Each node enforces `limit / node_count`. | Halved capacity, but zero downtime |

### Token Bucket (in-memory)

Tokens refill continuously based on elapsed time. No goroutines per entity — just a mutex-protected map, refill on read.

```go
func (b *Bucket) Consume(entityID string, cost int) (allowed bool, remaining int) {
    b.mu.Lock()
    defer b.mu.Unlock()

    now := time.Now()
    e, ok := b.buckets[entityID]
    if !ok {
        e = &entry{tokens: float64(b.limit), lastRefill: now}
        b.buckets[entityID] = e
    }

    elapsed := now.Sub(e.lastRefill).Seconds()
    e.tokens = math.Min(float64(b.limit), e.tokens+elapsed*b.refillRate)
    e.lastRefill = now

    if e.tokens < float64(cost) {
        return false, int(e.tokens)
    }

    e.tokens -= float64(cost)
    return true, int(e.tokens)
}
```

### Redis Lua Script

`GET` + `SET` is not atomic. `EVAL` is. The Lua script runs as a single Redis command — no race between two servers reading the same key.

Also uses Redis server `TIME` instead of app-side timestamps. Clock skew between nodes becomes irrelevant.

---

## Project Structure

```
go-throttle/
├── main.go                  # wired-up HTTP server
├── throttle/
│   ├── bucket.go            # in-memory token bucket (Mutex + map)
│   ├── redis.go             # Redis Lua token bucket
│   └── circuit.go           # 3-mode state machine
├── middleware/
│   └── throttle.go          # HTTP middleware (reads X-Entity-ID header)
├── k6/
│   └── load_test.js         # 3-entity load test — one bad actor, two normal
├── docker-compose.yml
└── Dockerfile
```

---

## Running Locally

```bash
# Start Redis
docker-compose up redis -d

# Run the server
go run main.go

# Hit it
curl -H "X-Entity-ID: tenant_abc" http://localhost:8080/api/data
```

Response headers tell you the current state:
```
X-RateLimit-Remaining: 98
X-RateLimit-Mode: REDIS
```

When throttled:
```json
{"error":"rate limit exceeded","entity":"tenant_abc","remaining":0,"mode":"REDIS"}
```

---

## Load Test

```bash
k6 run k6/load_test.js
```

Three concurrent entities:
- `entity_a` — 50 req/s (normal)
- `entity_b` — 50 req/s (normal)
- `entity_c` — 500 req/s (bad actor)

Expected result: `entity_a` and `entity_b` see 0% error rate. `entity_c` gets 429s. The k6 threshold enforces this.

---

## Key Design Decisions

**Why token bucket over leaky bucket?**  
Bursts are real. A customer running a batch job at startup should be allowed to spend accumulated tokens, not be immediately throttled. Token bucket permits controlled bursts; leaky bucket doesn't.

**Why Lua for Redis?**  
Redis is single-threaded. Lua scripts run atomically — the read-modify-write cycle for a token bucket cannot be interrupted by another client. This eliminates the race condition you'd get with a plain `GET` + `SET`.

**Why minimum tokens in PEER mode?**  
If node A has 30 tokens and node B has 80 tokens for the same entity, the true remaining is 30 (node B is stale). Taking the minimum is conservative but correct — it prevents the two nodes from combined allowing 110 tokens on a 100-token limit.

**Why `limit / node_count` in LOCAL mode?**  
When both Redis and peers are unreachable, each node enforces independently. Without splitting the limit, two nodes would each allow 100 tokens = 200 combined. The split halves capacity but keeps the combined limit correct.

---

`Go` `Redis Lua` `Circuit Breaker` `Token Bucket` `Peer Sync` `k6` `Docker`
