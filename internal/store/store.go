// Package store keeps all shared waiting-room state in Redis. Every decision
// (admit, enqueue, poll, touch) runs as one Lua script per site, so it stays
// atomic across any number of instances.
package store

import (
	"context"
	"fmt"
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

// ExpireResult is the outcome of Expire.
type ExpireResult struct {
	Found     bool
	Removed   bool
	Shortened bool
	Changed   bool
	ExpiresAt time.Time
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
	return []string{p + "active", p + "queue", p + "queue:seen", p + "rate", p + "seq", p + "active:cap"}
}

func activeKeys(site string) []string {
	p := "wr:{" + site + "}:"
	return []string{p + "active", p + "active:cap"}
}

// prelude: clock, arguments, cleanup of expired sessions and abandoned
// tickets, and a token bucket. Cleanup is bounded per call to keep scripts short.
const prelude = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local active, queue, seen, rate, seq, cap = KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5], KEYS[6]
local max_active   = tonumber(ARGV[1])
local rate_per_min = tonumber(ARGV[2])
local burst        = tonumber(ARGV[3])
local paused       = ARGV[4] == '1'
local abandon_ms   = tonumber(ARGV[5])
local sid          = ARGV[6]
local session_ms   = tonumber(ARGV[7])
local ticket       = ARGV[8]

local expired = redis.call('ZREMRANGEBYSCORE', active, '-inf', now)
redis.call('ZREMRANGEBYSCORE', cap, '-inf', now)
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

// touchScript: extend an active session, honoring any grace-period cap in KEYS[2];
// returns 0 if it already expired.
var touchScript = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not score or tonumber(score) <= now then return 0 end
local max_exp = tonumber(ARGV[3])
local cap = redis.call('ZSCORE', KEYS[2], ARGV[1])
if cap then
  max_exp = math.min(max_exp, tonumber(cap))
end
local exp = math.min(now + tonumber(ARGV[2]), max_exp)
if exp <= now then
  redis.call('ZREM', KEYS[1], ARGV[1])
  redis.call('ZREM', KEYS[2], ARGV[1])
  return 0
end
redis.call('ZADD', KEYS[1], exp, ARGV[1])
return 1
`)

// expireScript: remove a session immediately (grace <= 0) or monotonically cap
// its expiry in both active (KEYS[1]) and active:cap (KEYS[2]).
var expireScript = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local active, cap, sid = KEYS[1], KEYS[2], ARGV[1]
local grace_ms = tonumber(ARGV[2])
local score = redis.call('ZSCORE', active, sid)
if not score or tonumber(score) <= now then
  return {0, 0, 0, now}
end
if grace_ms <= 0 then
  redis.call('ZREM', active, sid)
  redis.call('ZREM', cap, sid)
  return {1, 0, 1, now}
end
local cur = tonumber(score)
local new_exp = math.min(cur, now + grace_ms)
local existing_cap = redis.call('ZSCORE', cap, sid)
if existing_cap then
  new_exp = math.min(new_exp, tonumber(existing_cap))
end
local changed = 0
if not existing_cap or new_exp < cur or (existing_cap and new_exp < tonumber(existing_cap)) then
  changed = 1
end
redis.call('ZADD', active, new_exp, sid)
redis.call('ZADD', cap, new_exp, sid)
return {2, new_exp, changed, now}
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

// Touch extends session sid by idle, never past maxExp or any grace cap.
// It reports false if the session no longer exists or has expired.
func (s *Store) Touch(ctx context.Context, site, sid string, idle time.Duration, maxExp time.Time) (bool, error) {
	start := time.Now()
	n, err := touchScript.Run(ctx, s.rdb, activeKeys(site), sid, idle.Milliseconds(), maxExp.UnixMilli()).Int64()
	s.observe("touch", start, err)
	if err != nil {
		return false, fmt.Errorf("store touch: %w", err)
	}
	return n == 1, nil
}

// Expire removes session sid immediately when grace <= 0, or monotonically caps
// its remaining expiry to now+grace in both active and active:cap.
func (s *Store) Expire(ctx context.Context, site, sid string, grace time.Duration) (ExpireResult, error) {
	start := time.Now()
	v, err := expireScript.Run(ctx, s.rdb, activeKeys(site), sid, grace.Milliseconds()).Int64Slice()
	s.observe("expire", start, err)
	if err != nil {
		return ExpireResult{}, fmt.Errorf("store expire: %w", err)
	}
	if len(v) != 4 {
		return ExpireResult{}, fmt.Errorf("store expire: unexpected reply %v", v)
	}
	res := ExpireResult{
		Found:     v[0] != 0,
		Removed:   v[0] == 1,
		Shortened: v[0] == 2,
		Changed:   v[2] == 1,
		Now:       time.UnixMilli(v[3]),
	}
	if v[1] > 0 {
		res.ExpiresAt = time.UnixMilli(v[1])
	}
	return res, nil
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
