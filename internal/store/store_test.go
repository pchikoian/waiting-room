package store

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// clock drives miniredis time: FastForward alone doesn't move what Lua's
// TIME returns, so SetTime is needed too.
type clock struct {
	mr  *miniredis.Miniredis
	now time.Time
}

func (c *clock) FastForward(d time.Duration) {
	c.now = c.now.Add(d)
	c.mr.SetTime(c.now)
	c.mr.FastForward(d)
}

func newStore(t *testing.T) (*Store, *clock) {
	t.Helper()
	mr := miniredis.RunT(t)
	c := &clock{mr: mr, now: time.Unix(1_700_000_000, 0)}
	mr.SetTime(c.now)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return New(rdb, nil), c
}

func params(maxActive int, rate float64, burst int) Params {
	return Params{
		Limits:  Limits{MaxActive: maxActive, AdmitRatePerMin: rate, AdmitBurst: burst},
		IdleTTL: time.Minute, MaxTTL: 10 * time.Minute, AbandonTTL: 30 * time.Second,
	}
}

func TestEnterAdmitsUntilFullThenQueuesFIFO(t *testing.T) {
	s, _ := newStore(t)
	ctx := context.Background()
	p := params(2, 0, 1)

	for i, want := range []bool{true, true, false, false} {
		res, err := s.Enter(ctx, "a", p, "s"+string(rune('0'+i)), "t"+string(rune('0'+i)), true)
		if err != nil {
			t.Fatal(err)
		}
		if res.Admitted != want {
			t.Fatalf("visitor %d: admitted=%v, want %v", i, res.Admitted, want)
		}
	}
	active, queued, err := s.Stats(ctx, "a")
	if err != nil || active != 2 || queued != 2 {
		t.Fatalf("stats = %d,%d,%v; want 2,2,nil", active, queued, err)
	}

	// Still full: polls report positions in join order.
	for i, tk := range []string{"t2", "t3"} {
		res, err := s.Poll(ctx, "a", p, "x", tk)
		if err != nil || res.Admitted || res.Position != int64(i+1) {
			t.Fatalf("poll %s = %+v, %v; want position %d", tk, res, err, i+1)
		}
	}
}

func TestPollAdmitsHeadWhenSlotFrees(t *testing.T) {
	s, mr := newStore(t)
	ctx := context.Background()
	p := params(1, 0, 1) // idle 60s, abandon 30s

	mustEnter(t, s, p, "s0", "t0")
	mustEnter(t, s, p, "s1", "t1")
	mustEnter(t, s, p, "s2", "t2")

	// Both keep polling while s0 idles out at 60s.
	for range 2 {
		mr.FastForward(25 * time.Second)
		for _, tk := range []string{"t1", "t2"} {
			if res, _ := s.Poll(ctx, "a", p, "n", tk); res.Admitted {
				t.Fatalf("%s admitted while full", tk)
			}
		}
	}
	mr.FastForward(15 * time.Second) // 65s: s0 expired, slot free

	// Second in line can't jump ahead.
	res, _ := s.Poll(ctx, "a", p, "n2", "t2")
	if res.Admitted || res.Position != 2 || res.Expired != 1 {
		t.Fatalf("t2 = %+v; want queued at 2, 1 expired", res)
	}
	res, err := s.Poll(ctx, "a", p, "n1", "t1")
	if err != nil || !res.Admitted || res.Expired != 0 {
		t.Fatalf("t1 = %+v %v; want admitted, expiry not counted twice", res, err)
	}
	if res, _ := s.Poll(ctx, "a", p, "n2", "t2"); res.Admitted || res.Position != 1 {
		t.Fatalf("t2 = %+v; want queued at 1", res)
	}
}

func TestNoDirectEntryWhileOthersWait(t *testing.T) {
	s, mr := newStore(t)
	ctx := context.Background()
	p := params(1, 0, 1) // idle 60s, abandon 30s
	mustEnter(t, s, p, "s0", "t0")
	mustEnter(t, s, p, "s1", "t1") // queued

	// Keep t1 alive while s0 idles out.
	for _, d := range []time.Duration{25 * time.Second, 25 * time.Second} {
		mr.FastForward(d)
		if res, _ := s.Poll(ctx, "a", p, "n1", "t1"); res.Admitted {
			t.Fatal("admitted while full")
		}
	}
	mr.FastForward(15 * time.Second) // s0 expired (65s), t1 seen 15s ago

	// A slot is free, but t1 waits: the newcomer must queue behind it.
	res := mustEnter(t, s, p, "s2", "t2")
	if res.Admitted || res.Position != 2 || res.Expired != 1 {
		t.Fatalf("newcomer = %+v; want queued at 2 with 1 expired", res)
	}
	if res, _ := s.Poll(ctx, "a", p, "n1", "t1"); !res.Admitted {
		t.Fatalf("t1 = %+v; want admitted", res)
	}
}

func TestAbandonedTicketsDontBlock(t *testing.T) {
	s, mr := newStore(t)
	p := params(1, 0, 1)
	mustEnter(t, s, p, "s0", "t0")
	mustEnter(t, s, p, "s1", "t1") // queued, never polls again
	mr.FastForward(2 * time.Minute)
	res := mustEnter(t, s, p, "s2", "t2")
	if !res.Admitted || res.Abandoned != 1 || res.Expired != 1 {
		t.Fatalf("enter = %+v; want admitted, 1 abandoned, 1 expired", res)
	}
}

func TestRateLimit(t *testing.T) {
	s, mr := newStore(t)
	ctx := context.Background()
	p := params(100, 60, 2) // 1/s, burst 2
	enter := func(i int) bool {
		id := string(rune('a' + i))
		res, err := s.Enter(ctx, "a", p, "s"+id, "t"+id, false) // don't queue
		if err != nil {
			t.Fatal(err)
		}
		return res.Admitted
	}
	got := 0
	for i := range 5 {
		if enter(i) {
			got++
		}
	}
	if got != 2 {
		t.Fatalf("admitted %d in burst, want 2", got)
	}
	mr.FastForward(time.Second)
	if !enter(10) {
		t.Fatal("expected one token after 1s")
	}
	if enter(11) {
		t.Fatal("expected no second token")
	}
}

func TestPaused(t *testing.T) {
	s, _ := newStore(t)
	p := params(10, 0, 1)
	p.Paused = true
	if res := mustEnter(t, s, p, "s", "t"); res.Admitted || res.Position != 1 {
		t.Fatalf("paused enter = %+v", res)
	}
}

func TestTouchExtendsUntilMax(t *testing.T) {
	s, mr := newStore(t)
	ctx := context.Background()
	p := params(1, 0, 1)
	res := mustEnter(t, s, p, "s", "t")
	maxExp := res.Now.Add(90 * time.Second)

	mr.FastForward(50 * time.Second)
	if ok, err := s.Touch(ctx, "a", "s", time.Minute, maxExp); err != nil || !ok {
		t.Fatalf("touch = %v %v", ok, err)
	}
	mr.FastForward(30 * time.Second) // 80s: past the original 60s idle expiry, before maxExp (90s)
	if ok, _ := s.Touch(ctx, "a", "s", time.Minute, maxExp); !ok {
		t.Fatal("session should still be alive")
	}
	mr.FastForward(time.Minute) // past maxExp
	if ok, _ := s.Touch(ctx, "a", "s", time.Minute, maxExp); ok {
		t.Fatal("session should have hit max TTL")
	}
	if ok, _ := s.Touch(ctx, "a", "unknown", time.Minute, maxExp); ok {
		t.Fatal("unknown session touched")
	}
}

func TestSitesAreIsolated(t *testing.T) {
	s, _ := newStore(t)
	p := params(1, 0, 1)
	mustEnterSite(t, s, "a", p, "s1", "t1")
	if res := mustEnterSite(t, s, "b", p, "s2", "t2"); !res.Admitted {
		t.Fatal("site b affected by site a")
	}
}

func TestPollUnknownTicket(t *testing.T) {
	s, _ := newStore(t)
	res, err := s.Poll(context.Background(), "a", params(1, 0, 1), "s", "nope")
	if err != nil || !res.Unknown {
		t.Fatalf("poll = %+v %v; want unknown", res, err)
	}
}

func TestOverridesRoundTrip(t *testing.T) {
	s, _ := newStore(t)
	ctx := context.Background()
	n, r, b := 5, 12.5, 3
	paused := true
	if err := s.SetOverrides(ctx, "a", Overrides{MaxActive: &n, AdmitRatePerMin: &r}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetOverrides(ctx, "a", Overrides{AdmitBurst: &b, Paused: &paused}); err != nil {
		t.Fatal(err)
	}
	o, err := s.GetOverrides(ctx, "a")
	if err != nil || *o.MaxActive != 5 || *o.AdmitRatePerMin != 12.5 || *o.AdmitBurst != 3 || !*o.Paused {
		t.Fatalf("overrides = %+v %v", o, err)
	}
	if err := s.ClearOverrides(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if o, _ := s.GetOverrides(ctx, "a"); o.MaxActive != nil {
		t.Fatal("not cleared")
	}
	bad := -1
	if (Overrides{MaxActive: &bad}).Validate() == nil {
		t.Fatal("expected validation error")
	}
}

func mustEnter(t *testing.T, s *Store, p Params, sid, tid string) Result {
	t.Helper()
	return mustEnterSite(t, s, "a", p, sid, tid)
}

func mustEnterSite(t *testing.T, s *Store, site string, p Params, sid, tid string) Result {
	t.Helper()
	res, err := s.Enter(context.Background(), site, p, sid, tid, true)
	if err != nil {
		t.Fatal(err)
	}
	return res
}
