package metrics

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestInitSiteCreatesZeroSeries(t *testing.T) {
	m := New()
	m.InitSite("concert-hall")
	if v := testutil.ToFloat64(m.Admitted.WithLabelValues("concert-hall", "queue")); v != 0 {
		t.Fatalf("admitted = %v", v)
	}
	// 2 via labels for admitted, 4 reasons for rejected.
	if n := testutil.CollectAndCount(m.Admitted); n != 2 {
		t.Errorf("admitted series = %d, want 2", n)
	}
	if n := testutil.CollectAndCount(m.Rejected); n != 4 {
		t.Errorf("rejected series = %d, want 4", n)
	}
	if v := testutil.ToFloat64(m.SessionEarlyExpires.WithLabelValues("concert-hall")); v != 0 {
		t.Fatalf("session_early_expires = %v, want 0", v)
	}
	if n := testutil.CollectAndCount(m.SessionEarlyExpires); n != 1 {
		t.Errorf("session_early_expires series = %d, want 1", n)
	}
	fams, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, f := range fams {
		if f.GetName() == "waiting_room_session_early_expires_total" {
			found = true
		}
	}
	if !found {
		t.Error("metric waiting_room_session_early_expires_total not registered")
	}
}

func TestObserveRedis(t *testing.T) {
	m := New()
	m.ObserveRedis("enter", 2*time.Millisecond, nil)
	m.ObserveRedis("enter", 3*time.Millisecond, errors.New("boom"))
	m.ObserveRedis("poll", time.Millisecond, nil)
	if v := testutil.ToFloat64(m.RedisErrors.WithLabelValues("enter")); v != 1 {
		t.Errorf("enter errors = %v, want 1", v)
	}
	if n := testutil.CollectAndCount(m.RedisErrors); n != 1 {
		t.Errorf("error series = %d, want 1 (no poll errors)", n)
	}
	if n := testutil.CollectAndCount(m.RedisDuration); n != 2 {
		t.Errorf("duration series = %d, want 2", n)
	}
}

// fakeSnapshots is fake scrape-time data for three sites.
func fakeSnapshots(calls *atomic.Int32) SnapshotFunc {
	return func(context.Context) []SiteSnapshot {
		calls.Add(1)
		return []SiteSnapshot{
			{Site: "concert-hall", Active: 1500, Queued: 4213, StatsOK: true, MaxActive: 1500, AdmitRatePerMin: 300},
			{Site: "football-club", Active: 12, Queued: 0, StatsOK: true, MaxActive: 800, Paused: true},
			{Site: "theatre-42", StatsOK: false, MaxActive: 50, AdmitRatePerMin: 30}, // Redis read failed
		}
	}
}

func TestSiteGauges(t *testing.T) {
	m := New()
	var calls atomic.Int32
	m.RegisterSiteGauges(fakeSnapshots(&calls), time.Minute)

	want := `
# HELP waiting_room_active_sessions Users currently admitted (same value on every instance: use max by (site)).
# TYPE waiting_room_active_sessions gauge
waiting_room_active_sessions{site="concert-hall"} 1500
waiting_room_active_sessions{site="football-club"} 12
# HELP waiting_room_paused 1 if admission is paused.
# TYPE waiting_room_paused gauge
waiting_room_paused{site="concert-hall"} 0
waiting_room_paused{site="football-club"} 1
waiting_room_paused{site="theatre-42"} 0
# HELP waiting_room_queue_length Users waiting in the queue (same value on every instance: use max by (site)).
# TYPE waiting_room_queue_length gauge
waiting_room_queue_length{site="concert-hall"} 4213
waiting_room_queue_length{site="football-club"} 0
`
	err := testutil.GatherAndCompare(m.Registry, strings.NewReader(want),
		"waiting_room_active_sessions", "waiting_room_queue_length", "waiting_room_paused")
	if err != nil {
		t.Fatal(err)
	}

	// Cached: more scrapes within the TTL don't call the snapshot func again.
	for range 3 {
		if _, err := m.Registry.Gather(); err != nil {
			t.Fatal(err)
		}
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("snapshot called %d times, want 1 (cached)", n)
	}
}

func TestSiteGaugesRefreshAfterTTL(t *testing.T) {
	m := New()
	var calls atomic.Int32
	m.RegisterSiteGauges(fakeSnapshots(&calls), 0)
	for range 3 {
		if _, err := m.Registry.Gather(); err != nil {
			t.Fatal(err)
		}
	}
	if n := calls.Load(); n != 3 {
		t.Fatalf("snapshot called %d times, want 3 (no cache)", n)
	}
}
