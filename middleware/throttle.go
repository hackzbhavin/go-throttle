// Package middleware provides HTTP middleware for per-entity throttling.
// Entity ID is read from the X-Entity-ID header.
// In production this would typically come from a JWT claim or API key lookup.
package middleware

import (
	"fmt"
	"net/http"

	"github.com/hackzbhavin/go-throttle/throttle"
)

// Throttle returns an http.Handler middleware that enforces per-entity rate limits.
// Requests missing X-Entity-ID are rejected with 400.
// Throttled requests receive 429 with a Retry-After hint.
func Throttle(c *throttle.Circuit) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			entityID := r.Header.Get("X-Entity-ID")
			if entityID == "" {
				http.Error(w, `{"error":"missing X-Entity-ID header"}`, http.StatusBadRequest)
				return
			}

			allowed, remaining := c.Allow(r.Context(), entityID, 1)

			w.Header().Set("X-RateLimit-Remaining", fmt.Sprintf("%d", remaining))
			w.Header().Set("X-RateLimit-Mode", c.CurrentMode().String())

			if !allowed {
				w.Header().Set("Retry-After", "1")
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				fmt.Fprintf(w, `{"error":"rate limit exceeded","entity":%q,"remaining":%d,"mode":%q}`,
					entityID, remaining, c.CurrentMode().String())
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}
