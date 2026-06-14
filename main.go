package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/hackzbhavin/go-throttle/middleware"
	"github.com/hackzbhavin/go-throttle/throttle"
	"github.com/redis/go-redis/v9"
)

func main() {
	rdb := redis.NewClient(&redis.Options{
		Addr: getEnv("REDIS_ADDR", "localhost:6379"),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Printf("[warn] redis not reachable at startup: %v", err)
	}

	// 100 tokens per entity, refill at 10 tokens/sec
	bucket := throttle.NewBucket(100, 10)

	cb := throttle.NewCircuit(rdb, bucket, throttle.CircuitConfig{
		RedisFailThreshold: 3,
		PeerFailThreshold:  5,
		NodeCount:          2,
		GossipInterval:     100 * time.Millisecond,
		FlushInterval:      5 * time.Second,
	})
	cb.Start()
	defer cb.Stop()

	r := chi.NewRouter()
	r.Use(middleware.Throttle(cb))

	r.Get("/api/data", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, `{"status":"ok"}`)
	})

	port := getEnv("PORT", "8080")
	log.Printf("[go-throttle] listening on :%s", port)
	log.Fatal(http.ListenAndServe(":"+port, r))
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// compile-time sanity — keep this so the import isn't flagged unused during early dev
var _ = strconv.Itoa
