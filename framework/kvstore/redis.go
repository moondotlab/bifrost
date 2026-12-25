package kvstore

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	defaultRedisKeyPrefix    = "bifrost:kv:"
	defaultRedisDialTimeout  = 3 * time.Second
	defaultRedisReadTimeout  = 2 * time.Second
	defaultRedisWriteTimeout = 2 * time.Second
	defaultRedisPoolSize     = 50
)

// RedisConfig configures an optional Redis or Redis Cluster backend for Store.
// When ForceCluster is true or Addrs contains multiple addresses, a cluster
// client is created; otherwise a standalone client is created. Note that Redis
// Cluster only supports DB 0.
type RedisConfig struct {
	Addrs        []string
	ForceCluster bool
	Password     string
	Username     string
	DB           int
	KeyPrefix    string
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	PoolSize     int
	TLSEnabled   bool
}

func (c *RedisConfig) normalized() RedisConfig {
	out := *c
	addrs := make([]string, 0, len(c.Addrs))
	for _, addr := range c.Addrs {
		if trimmed := strings.TrimSpace(addr); trimmed != "" {
			addrs = append(addrs, trimmed)
		}
	}
	out.Addrs = addrs
	if out.KeyPrefix == "" {
		out.KeyPrefix = defaultRedisKeyPrefix
	}
	if out.DialTimeout <= 0 {
		out.DialTimeout = defaultRedisDialTimeout
	}
	if out.ReadTimeout <= 0 {
		out.ReadTimeout = defaultRedisReadTimeout
	}
	if out.WriteTimeout <= 0 {
		out.WriteTimeout = defaultRedisWriteTimeout
	}
	if out.PoolSize <= 0 {
		out.PoolSize = defaultRedisPoolSize
	}
	return out
}

type redisBackend struct {
	client       redis.UniversalClient
	prefix       string
	readTimeout  time.Duration
	writeTimeout time.Duration
}

func newRedisBackend(cfg RedisConfig) (*redisBackend, error) {
	nc := cfg.normalized()
	if len(nc.Addrs) == 0 {
		return nil, errors.New("kvstore redis backend requires at least one address")
	}

	opts := &redis.UniversalOptions{
		Addrs:         nc.Addrs,
		IsClusterMode: nc.ForceCluster || len(nc.Addrs) > 1,
		Username:      nc.Username,
		Password:      nc.Password,
		DB:            nc.DB,
		DialTimeout:   nc.DialTimeout,
		ReadTimeout:   nc.ReadTimeout,
		WriteTimeout:  nc.WriteTimeout,
		PoolSize:      nc.PoolSize,
	}
	if nc.TLSEnabled {
		opts.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}

	client := redis.NewUniversalClient(opts)
	pingCtx, cancel := context.WithTimeout(context.Background(), nc.DialTimeout)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		_ = client.Close()
		return nil, err
	}
	return &redisBackend{
		client:       client,
		prefix:       nc.KeyPrefix,
		readTimeout:  nc.ReadTimeout,
		writeTimeout: nc.WriteTimeout,
	}, nil
}

func (r *redisBackend) fullKey(key string) string {
	return r.prefix + key
}

func (r *redisBackend) get(key string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), r.readTimeout)
	defer cancel()

	data, err := r.client.Get(ctx, r.fullKey(key)).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return data, nil
}

func (r *redisBackend) set(key string, value []byte, ttl time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), r.writeTimeout)
	defer cancel()

	return r.client.Set(ctx, r.fullKey(key), value, ttl).Err()
}

func (r *redisBackend) setNX(key string, value []byte, ttl time.Duration) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), r.writeTimeout)
	defer cancel()

	return r.client.SetNX(ctx, r.fullKey(key), value, ttl).Result()
}

var getDelLuaScript = redis.NewScript(`local v = redis.call('GET', KEYS[1]); if v then redis.call('DEL', KEYS[1]) end; return v`)

func (r *redisBackend) getDel(key string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), r.writeTimeout)
	defer cancel()

	full := r.fullKey(key)
	data, err := r.client.GetDel(ctx, full).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, ErrNotFound
		}
		// Fallback for Redis < 6.2 which lacks GETDEL.
		if strings.Contains(strings.ToLower(err.Error()), "unknown command") {
			res, luaErr := getDelLuaScript.Run(ctx, r.client, []string{full}).Text()
			if luaErr != nil {
				if errors.Is(luaErr, redis.Nil) {
					return nil, ErrNotFound
				}
				return nil, luaErr
			}
			return []byte(res), nil
		}
		return nil, err
	}
	return data, nil
}

func (r *redisBackend) del(key string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), r.writeTimeout)
	defer cancel()

	deleted, err := r.client.Del(ctx, r.fullKey(key)).Result()
	if err != nil {
		return false, err
	}
	return deleted > 0, nil
}

func (r *redisBackend) close() error {
	return r.client.Close()
}
