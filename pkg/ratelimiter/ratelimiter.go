package ratelimiter

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/go-redis/redis/v8"
)

// Global variable to hold the compiled Lua script
var rateLimitScript *redis.Script

func init() {
	// Load the script from the file system when the package is initialized
	scriptBytes, err := os.ReadFile("lua/rate_limit.lua")
	if err != nil {
		// Fatal error if the script cannot be loaded. The worker cannot function safely.
		panic("Failed to read rate_limit.lua: " + err.Error())
	}
	rateLimitScript = redis.NewScript(string(scriptBytes))
}

// IsAllowed checks if a request should be processed based on the fixed window counter.
// bucketKey: The unique identifier for the rate limit (e.g., "rate:email_api").
// maxRequests: The maximum number of requests allowed per window.
// windowSeconds: The duration of the window in seconds.
func IsAllowed(ctx context.Context, rdb *redis.Client, bucketKey string, maxRequests int64, windowSeconds int64) (bool, int64, error) {
	keys := []string{bucketKey}
	
	args := []interface{}{
		maxRequests,
		windowSeconds,
		time.Now().Unix(),
	}

	// Execute the Lua script atomically
	result, err := rateLimitScript.Run(ctx, rdb, keys, args...).Result()
	
	if err != nil {
		return false, 0, err
	}

	// The script returns an array: {1 or 0 (allowed), new count}
	resSlice, ok := result.([]interface{})
	if !ok || len(resSlice) != 2 {
		return false, 0, fmt.Errorf("unexpected script result format")
	}

	allowed := resSlice[0].(int64) == 1
	currentCount := resSlice[1].(int64)
	
	return allowed, currentCount, nil
}