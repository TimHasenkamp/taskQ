package taskq

import (
	"fmt"
	"strings"

	"github.com/redis/go-redis/v9"
)

// RedisConfig describes how to reach the Redis-protocol-compatible backend
// (Valkey recommended, Redis works identically).
//
// Three mutually exclusive ways to connect, checked in this order:
//
//  1. SentinelMaster + SentinelAddrs: high availability via Redis
//     Sentinel (or a Sentinel-compatible Valkey setup). The client follows
//     the current master across failovers.
//  2. URL: redis://, rediss:// (TLS), valkey:// or valkeys:// URL.
//  3. Addr (+ Username/Password/DB): plain host:port, default
//     "127.0.0.1:6379".
//
// Redis Cluster is intentionally not supported: taskq's atomic state
// transitions are multi-key Lua scripts whose keys (queue lists, task
// hashes) would land on different cluster slots. Sentinel covers the HA
// story without giving up those atomicity guarantees.
type RedisConfig struct {
	URL      string
	Addr     string // host:port, default "127.0.0.1:6379"
	Username string
	Password string
	DB       int

	// SentinelMaster is the master set name announced by Sentinel (e.g.
	// "mymaster"). Setting it switches to Sentinel mode.
	SentinelMaster string
	// SentinelAddrs are the host:port addresses of the Sentinel processes.
	SentinelAddrs []string
	// SentinelPassword authenticates against the Sentinel processes
	// themselves (Username/Password authenticate against the data nodes).
	SentinelPassword string
}

func (c RedisConfig) client() (*redis.Client, error) {
	if c.SentinelMaster != "" || len(c.SentinelAddrs) > 0 {
		if c.SentinelMaster == "" || len(c.SentinelAddrs) == 0 {
			return nil, fmt.Errorf("taskq: sentinel mode needs both SentinelMaster and SentinelAddrs")
		}
		return redis.NewFailoverClient(&redis.FailoverOptions{
			MasterName:       c.SentinelMaster,
			SentinelAddrs:    c.SentinelAddrs,
			SentinelPassword: c.SentinelPassword,
			Username:         c.Username,
			Password:         c.Password,
			DB:               c.DB,
		}), nil
	}
	if c.URL != "" {
		u := c.URL
		// go-redis only knows redis:// and rediss://; valkey URLs speak the
		// same protocol.
		if strings.HasPrefix(u, "valkey://") {
			u = "redis://" + strings.TrimPrefix(u, "valkey://")
		} else if strings.HasPrefix(u, "valkeys://") {
			u = "rediss://" + strings.TrimPrefix(u, "valkeys://")
		}
		opt, err := redis.ParseURL(u)
		if err != nil {
			return nil, fmt.Errorf("taskq: invalid backend URL: %w", err)
		}
		return redis.NewClient(opt), nil
	}
	addr := c.Addr
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	return redis.NewClient(&redis.Options{
		Addr:     addr,
		Username: c.Username,
		Password: c.Password,
		DB:       c.DB,
	}), nil
}
