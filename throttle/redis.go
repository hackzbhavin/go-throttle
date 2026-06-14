package throttle

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// luaTokenBucket is an atomic token bucket implemented in Lua.
// Running inside EVAL means GET + SET is a single atomic operation —
// no race between two servers reading the same key simultaneously.
var luaTokenBucket = redis.NewScript(`
    local key        = KEYS[1]
    local limit      = tonumber(ARGV[1])
    local rate       = tonumber(ARGV[2])   -- tokens per second
    local cost       = tonumber(ARGV[3])
    local now_ms     = tonumber(ARGV[4])   -- unix ms from server TIME

    local data       = redis.call("HMGET", key, "tokens", "last_refill")
    local tokens     = tonumber(data[1]) or limit
    local lastRefill = tonumber(data[2]) or now_ms

    local elapsed    = (now_ms - lastRefill) / 1000.0
    tokens           = math.min(limit, tokens + elapsed * rate)

    if tokens < cost then
        redis.call("HMSET", key, "tokens", tokens, "last_refill", now_ms)
        redis.call("EXPIRE", key, 3600)
        return {0, math.floor(tokens)}
    end

    tokens = tokens - cost
    redis.call("HMSET", key, "tokens", tokens, "last_refill", now_ms)
    redis.call("EXPIRE", key, 3600)
    return {1, math.floor(tokens)}
`)

// RedisThrottle wraps the Lua token bucket with a Redis client.
type RedisThrottle struct {
	rdb        *redis.Client
	limit      int
	refillRate float64
}

func NewRedisThrottle(rdb *redis.Client, limit int, refillRate float64) *RedisThrottle {
	return &RedisThrottle{rdb: rdb, limit: limit, refillRate: refillRate}
}

// Consume runs the Lua script against Redis.
// Uses Redis server TIME so clock skew between app servers is irrelevant.
func (r *RedisThrottle) Consume(ctx context.Context, entityID string, cost int) (allowed bool, remaining int, err error) {
	key := fmt.Sprintf("throttle:%s", entityID)

	// Ask Redis for its own time — eliminates clock drift between nodes
	timeCmd := r.rdb.Time(ctx)
	if timeCmd.Err() != nil {
		return false, 0, timeCmd.Err()
	}
	nowMs := timeCmd.Val().UnixMilli()

	res, err := luaTokenBucket.Run(ctx, r.rdb,
		[]string{key},
		r.limit,
		r.refillRate,
		cost,
		nowMs,
	).Int64Slice()

	if err != nil {
		return false, 0, err
	}

	return res[0] == 1, int(res[1]), nil
}

// Ping checks if Redis is reachable.
func (r *RedisThrottle) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	return r.rdb.Ping(ctx).Err()
}
