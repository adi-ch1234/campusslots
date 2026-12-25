package database

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

func NewRedisClient(ctx context.Context, addr string) (*redis.Client, error) {
	client := redis.NewClient(&redis.Options{
		Addr:          addr,
		PoolSize:      20,
		DialTimeout:   200 * time.Millisecond,
		ReadTimeout:   150 * time.Millisecond,
		WriteTimeout:  150 * time.Millisecond,
		PoolTimeout:   200 * time.Millisecond,
		MaxRetries:    -1, // -1 disables command retries (0 uses default of 3)
		DialerRetries: 1,  // 1 dial attempt instead of default 5
	})

	pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		// Still return the client along with the error so the caller can decide
		// whether to fail fast or degrade gracefully (go-redis auto-reconnects later).
		return client, fmt.Errorf("ping redis: %w", err)
	}
	return client, nil
}
