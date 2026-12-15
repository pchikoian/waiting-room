// Package store keeps all shared waiting-room state in Redis. Every decision
// (admit, enqueue, poll, touch) runs as one Lua script per site, so it stays
// atomic across any number of instances.
package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Limits are a site's effective admission limits.
type Limits struct {
	MaxActive       int     `json:"max_active"`
	AdmitRatePerMin float64 `json:"admit_rate_per_min"` // 0 = no rate limit
	AdmitBurst      int     `json:"admit_burst"`
	Paused          bool    `json:"paused"`
}

// Params is everything a script needs to decide for one site.
type Params struct {
	Limits
	IdleTTL    time.Duration
	MaxTTL     time.Duration
	AbandonTTL time.Duration
}

// Result is the outcome of Enter or Poll.
type Result struct {
	Admitted  bool
	Unknown   bool  // Poll only: the ticket is no longer queued (abandoned/expired)
	Position  int64 // 1-based queue position; 0 if not queued
	Expired   int64 // active sessions expired during this call
	Abandoned int64 // queue tickets dropped during this call
	Now       time.Time
}

// Observer receives Redis call timings (implemented by metrics).
type Observer interface {
	ObserveRedis(op string, d time.Duration, err error)
}

// Store is the Redis-backed state store.
type Store struct {
	rdb redis.UniversalClient
	obs Observer
}

// New returns a Store. obs may be nil.
func New(rdb redis.UniversalClient, obs Observer) *Store { return &Store{rdb: rdb, obs: obs} }

func keys(site string) []string {
	p := "wr:{" + site + "}:"
	return []string{p + "active", p + "queue", p + "queue:seen", p + "rate", p + "seq"}
}

func configKey(site string) string { return "wr:{" + site + "}:config" }

// prelude: clock, arguments, cleanup of expired sessions and abandoned
// tickets, and a token bucket. Cleanup is bounded per call to keep scripts short.
const prelude = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local active, queue, seen, rate, seq = KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5]
local max_active   = tonumber(ARGV[1])
local rate_per_min = tonumber(ARGV[2])
local burst        = tonumber(ARGV[3])
local paused       = ARGV[4] == '1'
local abandon_ms   = tonumber(ARGV[5])
local sid          = ARGV[6]
local session_ms   = tonumber(ARGV[7])
local ticket       = ARGV[8]

local expired = redis.call('ZREMRANGEBYSCORE', active, '-inf', now)
local stale = redis.call('ZRANGEBYSCORE', seen, '-inf', now - abandon_ms, 'LIMIT', 0, 500)
for i = 1, #stale do
  redis.call('ZREM', queue, stale[i])
  redis.call('ZREM', seen, stale[i])
end
local abandoned = #stale

local function take_token()
  if rate_per_min <= 0 then return true end
  local cap = math.max(burst, 1)
  local b = redis.call('HMGET', rate, 'tokens', 'ts')
  local tokens, ts = tonumber(b[1]), tonumber(b[2])
  if tokens == nil or ts == nil then tokens, ts = cap, now end
  tokens = math.min(cap, tokens + math.max(now - ts, 0) * rate_per_min / 60000)
  local ok = tokens >= 1
  if ok then tokens = tokens - 1 end
  redis.call('HSET', rate, 'tokens', tostring(tokens), 'ts', tostring(now))
  redis.call('PEXPIRE', rate, 3600000)
  return ok
end

local function admit()
  redis.call('ZADD', active, now + session_ms, sid)
end
`

// enterScript: a new visitor. Admit directly only when nobody is waiting
// (FIFO fairness), there is a free slot and a rate token. Otherwise queue
// them if ARGV[9] == '1'.
var enterScript = redis.NewScript(prelude + `
local qlen = redis.call('ZCARD', queue)
if not paused and qlen == 0 and redis.call('ZCARD', active) < max_active and take_token() then
  admit()
  return {1, 0, expired, abandoned, now}
end
if ARGV[9] ~= '1' then
  return {0, 0, expired, abandoned, now}
end
redis.call('ZADD', queue, redis.call('INCR', seq), ticket)
redis.call('ZADD', seen, now, ticket)
return {0, qlen + 1, expired, abandoned, now}
`)

// pollScript: a queued visitor checks in. The first `free` people in line may
// be admitted (one rate token each); everyone else gets their position.
var pollScript = redis.NewScript(prelude + `
local rank = redis.call('ZRANK', queue, ticket)
if not rank then
  return {-1, 0, expired, abandoned, now}
end
redis.call('ZADD', seen, now, ticket)
local free = max_active - redis.call('ZCARD', active)
if not paused and rank < free and take_token() then
  redis.call('ZREM', queue, ticket)
  redis.call('ZREM', seen, ticket)
  admit()
  return {1, 0, expired, abandoned, now}
end
return {0, rank + 1, expired, abandoned, now}
`)

// touchScript: extend an active session; returns 0 if it already expired.
var touchScript = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not score or tonumber(score) <= now then return 0 end
local exp = math.min(now + tonumber(ARGV[2]), tonumber(ARGV[3]))
if exp <= now then
  redis.call('ZREM', KEYS[1], ARGV[1])
  return 0
end
redis.call('ZADD', KEYS[1], exp, ARGV[1])
return 1
`)

// statsScript: live active sessions and queue length.
var statsScript = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
return {redis.call('ZCOUNT', KEYS[1], '(' .. now, '+inf'), redis.call('ZCARD', KEYS[2])}
`)

func (s *Store) args(p Params, sid, ticket string) []any {
	paused := "0"
	if p.Paused {
		paused = "1"
	}
	session := min(p.IdleTTL, p.MaxTTL)
	return []any{
		p.MaxActive, strconv.FormatFloat(p.AdmitRatePerMin, 'f', -1, 64), p.AdmitBurst, paused,
		p.AbandonTTL.Milliseconds(), sid, session.Milliseconds(), ticket,
	}
}

// Enter handles a visitor with no valid session or ticket. sid is used if
// they are admitted, ticket if they are queued (only when enqueue is true).
func (s *Store) Enter(ctx context.Context, site string, p Params, sid, ticket string, enqueue bool) (Result, error) {
	flag := "0"
	if enqueue {
		flag = "1"
	}
	return s.decide(ctx, "enter", enterScript, site, append(s.args(p, sid, ticket), flag))
}

// Poll checks a queued ticket in and admits it (as sid) if its turn has come.
func (s *Store) Poll(ctx context.Context, site string, p Params, sid, ticket string) (Result, error) {
	return s.decide(ctx, "poll", pollScript, site, s.args(p, sid, ticket))
}

func (s *Store) decide(ctx context.Context, op string, sc *redis.Script, site string, args []any) (Result, error) {
	start := time.Now()
	v, err := sc.Run(ctx, s.rdb, keys(site), args...).Int64Slice()
	s.observe(op, start, err)
	if err != nil {
		return Result{}, fmt.Errorf("store %s: %w", op, err)
	}
	if len(v) != 5 {
		return Result{}, fmt.Errorf("store %s: unexpected reply %v", op, v)
	}
	return Result{
		Admitted:  v[0] == 1,
		Unknown:   v[0] == -1,
		Position:  v[1],
		Expired:   v[2],
		Abandoned: v[3],
		Now:       time.UnixMilli(v[4]),
	}, nil
}

// Touch extends session sid by idle, never past maxExp. It reports false if
// the session no longer exists or has expired.
func (s *Store) Touch(ctx context.Context, site, sid string, idle time.Duration, maxExp time.Time) (bool, error) {
	start := time.Now()
	n, err := touchScript.Run(ctx, s.rdb, keys(site)[:1], sid, idle.Milliseconds(), maxExp.UnixMilli()).Int64()
	s.observe("touch", start, err)
	if err != nil {
		return false, fmt.Errorf("store touch: %w", err)
	}
	return n == 1, nil
}

// Stats returns the number of live active sessions and queued tickets.
func (s *Store) Stats(ctx context.Context, site string) (active, queued int64, err error) {
	start := time.Now()
	v, err := statsScript.Run(ctx, s.rdb, keys(site)[:2]).Int64Slice()
	s.observe("stats", start, err)
	if err != nil {
		return 0, 0, fmt.Errorf("store stats: %w", err)
	}
	if len(v) != 2 {
		return 0, 0, fmt.Errorf("store stats: unexpected reply %v", v)
	}
	return v[0], v[1], nil
}

// Overrides are runtime limit changes made via the admin API, shared by all
// instances. Nil fields mean "use the value from the sites file".
type Overrides struct {
	MaxActive       *int     `json:"max_active,omitempty"`
	AdmitRatePerMin *float64 `json:"admit_rate_per_min,omitempty"`
	AdmitBurst      *int     `json:"admit_burst,omitempty"`
	Paused          *bool    `json:"paused,omitempty"`
}

// Validate rejects nonsensical values.
func (o Overrides) Validate() error {
	var errs []error
	if o.MaxActive != nil && *o.MaxActive <= 0 {
		errs = append(errs, errors.New("max_active must be > 0"))
	}
	if o.AdmitRatePerMin != nil && (*o.AdmitRatePerMin < 0 || math.IsNaN(*o.AdmitRatePerMin) || math.IsInf(*o.AdmitRatePerMin, 0)) {
		errs = append(errs, errors.New("admit_rate_per_min must be >= 0"))
	}
	if o.AdmitBurst != nil && *o.AdmitBurst < 1 {
		errs = append(errs, errors.New("admit_burst must be >= 1"))
	}
	return errors.Join(errs...)
}

// GetOverrides loads a site's runtime overrides.
func (s *Store) GetOverrides(ctx context.Context, site string) (Overrides, error) {
	start := time.Now()
	m, err := s.rdb.HGetAll(ctx, configKey(site)).Result()
	s.observe("get_config", start, err)
	if err != nil {
		return Overrides{}, fmt.Errorf("store get overrides: %w", err)
	}
	var o Overrides
	if v, ok := m["max_active"]; ok {
		if n, err := strconv.Atoi(v); err == nil {
			o.MaxActive = &n
		}
	}
	if v, ok := m["admit_rate_per_min"]; ok {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			o.AdmitRatePerMin = &f
		}
	}
	if v, ok := m["admit_burst"]; ok {
		if n, err := strconv.Atoi(v); err == nil {
			o.AdmitBurst = &n
		}
	}
	if v, ok := m["paused"]; ok {
		b := v == "1"
		o.Paused = &b
	}
	return o, nil
}

// SetOverrides merges the non-nil fields of o into a site's overrides.
func (s *Store) SetOverrides(ctx context.Context, site string, o Overrides) error {
	var kv []any
	if o.MaxActive != nil {
		kv = append(kv, "max_active", *o.MaxActive)
	}
	if o.AdmitRatePerMin != nil {
		kv = append(kv, "admit_rate_per_min", strconv.FormatFloat(*o.AdmitRatePerMin, 'f', -1, 64))
	}
	if o.AdmitBurst != nil {
		kv = append(kv, "admit_burst", *o.AdmitBurst)
	}
	if o.Paused != nil {
		p := "0"
		if *o.Paused {
			p = "1"
		}
		kv = append(kv, "paused", p)
	}
	if len(kv) == 0 {
		return nil
	}
	start := time.Now()
	err := s.rdb.HSet(ctx, configKey(site), kv...).Err()
	s.observe("set_config", start, err)
	if err != nil {
		return fmt.Errorf("store set overrides: %w", err)
	}
	return nil
}

// ClearOverrides removes all of a site's runtime overrides.
func (s *Store) ClearOverrides(ctx context.Context, site string) error {
	start := time.Now()
	err := s.rdb.Del(ctx, configKey(site)).Err()
	s.observe("set_config", start, err)
	if err != nil {
		return fmt.Errorf("store clear overrides: %w", err)
	}
	return nil
}

// Ping checks Redis connectivity.
func (s *Store) Ping(ctx context.Context) error {
	start := time.Now()
	err := s.rdb.Ping(ctx).Err()
	s.observe("ping", start, err)
	return err
}

func (s *Store) observe(op string, start time.Time, err error) {
	if s.obs != nil {
		s.obs.ObserveRedis(op, time.Since(start), err)
	}
}
