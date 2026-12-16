package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

// tokenBucketScript implements an atomic Redis-backed token bucket using
// Redis server TIME so multiple API replicas share a consistent clock.
var tokenBucketScript = redis.NewScript(`
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])

local t = redis.call("TIME")
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local vals = redis.call("HMGET", key, "tokens", "last_refill")
local tokens = tonumber(vals[1])
local last_refill = tonumber(vals[2])

if tokens == nil or last_refill == nil then
	tokens = burst
	last_refill = now_ms
else
	local elapsed_sec = math.max(0, now_ms - last_refill) / 1000.0
	tokens = math.min(burst, tokens + elapsed_sec * rate)
	last_refill = now_ms
end

local allowed = 0
if tokens >= 1 then
	tokens = tokens - 1
	allowed = 1
end

redis.call("HSET", key, "tokens", tostring(tokens), "last_refill", tostring(last_refill))
redis.call("PEXPIRE", key, 60000)

return {allowed, math.floor(tokens)}
`)

// RateLimiter enforces per-service_name token-bucket rate limits in Redis.
type RateLimiter struct {
	client *redis.Client
	rate   float64
	burst  float64
}

// NewRateLimiter connects to Redis and initializes a token-bucket RateLimiter.
func NewRateLimiter(addr string, rate, burst float64) (*RateLimiter, error) {
	client := redis.NewClient(&redis.Options{
		Addr:         addr,
		DialTimeout:  3 * time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, err
	}

	return &RateLimiter{
		client: client,
		rate:   rate,
		burst:  burst,
	}, nil
}

// Allow consumes one token from the bucket for serviceName.
// Returns (allowed, remainingTokens). On transient Redis errors, it logs and fails open.
func (rl *RateLimiter) Allow(ctx context.Context, serviceName string) (bool, int64) {
	if rl == nil {
		return true, 0
	}

	key := fmt.Sprintf("ratelimit:%s", serviceName)
	res, err := tokenBucketScript.Run(ctx, rl.client, []string{key}, rl.rate, rl.burst).Int64Slice()
	if err != nil {
		log.Printf("[ratelimiter] redis error for service=%s (failing open): %v", serviceName, err)
		return true, 0
	}

	if len(res) < 2 {
		return true, 0
	}
	return res[0] == 1, res[1]
}

// Close closes the underlying Redis client.
func (rl *RateLimiter) Close() error {
	if rl == nil || rl.client == nil {
		return nil
	}
	return rl.client.Close()
}
