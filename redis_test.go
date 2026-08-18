package taskq

import (
	"strings"
	"testing"
)

func TestRedisConfigURLSchemes(t *testing.T) {
	for _, url := range []string{
		"redis://127.0.0.1:6379/2",
		"valkey://127.0.0.1:6379/2",
	} {
		c, err := RedisConfig{URL: url}.client()
		if err != nil {
			t.Errorf("client(%q) failed: %v", url, err)
			continue
		}
		opts := c.Options()
		if opts.Addr != "127.0.0.1:6379" || opts.DB != 2 {
			t.Errorf("client(%q) resolved to addr=%q db=%d", url, opts.Addr, opts.DB)
		}
		_ = c.Close()
	}
}

func TestRedisConfigInvalidURL(t *testing.T) {
	if _, err := (RedisConfig{URL: "http://nope"}).client(); err == nil {
		t.Error("http:// URL should be rejected")
	}
}

func TestRedisConfigDefaultAddr(t *testing.T) {
	c, err := RedisConfig{}.client()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if got := c.Options().Addr; got != "127.0.0.1:6379" {
		t.Errorf("default addr = %q", got)
	}
}

func TestRedisConfigSentinel(t *testing.T) {
	// Constructing the failover client must not require a live Sentinel;
	// connections are made lazily on first use.
	c, err := RedisConfig{
		SentinelMaster: "mymaster",
		SentinelAddrs:  []string{"127.0.0.1:26379", "127.0.0.1:26380"},
	}.client()
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	// Half-configured sentinel mode is an explicit error.
	for _, cfg := range []RedisConfig{
		{SentinelMaster: "mymaster"},
		{SentinelAddrs: []string{"127.0.0.1:26379"}},
	} {
		if _, err := cfg.client(); err == nil || !strings.Contains(err.Error(), "sentinel") {
			t.Errorf("half-configured sentinel %+v: err = %v, want sentinel error", cfg, err)
		}
	}
}
