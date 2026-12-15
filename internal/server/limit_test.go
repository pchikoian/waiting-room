package server

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	"waitingroom/internal/config"
	"waitingroom/internal/metrics"
	"waitingroom/internal/site"
	"waitingroom/internal/store"
	"waitingroom/internal/token"
)

// cluster is two waiting-room instances sharing one (fake) Redis, like wr1
// and wr2 behind nginx, in front of a fake ticket system.
type cluster struct {
	mr        *miniredis.Miniredis
	now       time.Time
	instances []*httptest.Server
	metrics   []*metrics.Metrics
	upstream  atomic.Int64 // requests that reached the ticket system
}

const limitHost = "tickets.test"

func newCluster(t *testing.T, maxActive int) *cluster {
	t.Helper()
	c := &cluster{mr: miniredis.RunT(t), now: time.Now()}
	c.mr.SetTime(c.now)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.upstream.Add(1)
		_, _ = io.WriteString(w, "ticket system")
	}))
	t.Cleanup(up.Close)

	// No rate limit, so only max_active decides. Sessions idle out after 1m;
	// queue tickets live long enough that time jumps don't abandon them.
	sites, err := config.ParseSites(fmt.Appendf(nil, `
sites:
  - id: tickets
    hosts: [%s]
    upstream: %s
    max_active: %d
    admit_rate_per_min: 0
    session_idle_ttl: 1m
    session_max_ttl: 1m
    queue_abandon_ttl: 1h
`, limitHost, up.URL, maxActive))
	if err != nil {
		t.Fatal(err)
	}
	signer := token.NewSigner(strings.Repeat("k", 32)) // shared secret, like COOKIE_SECRET
	for range 2 {
		rdb := redis.NewClient(&redis.Options{Addr: c.mr.Addr(), PoolSize: 100})
		t.Cleanup(func() { _ = rdb.Close() })
		m := metrics.New()
		s := New(Options{
			Registry: site.NewRegistry(sites), Store: store.New(rdb, m), Signer: signer,
			Metrics: m, Log: slog.New(slog.DiscardHandler),
		})
		ts := httptest.NewServer(s.Public())
		t.Cleanup(ts.Close)
		c.instances = append(c.instances, ts)
		c.metrics = append(c.metrics, m)
	}
	return c
}

// advance moves Redis time forward (Lua TIME follows SetTime).
func (c *cluster) advance(d time.Duration) {
	c.now = c.now.Add(d)
	c.mr.SetTime(c.now)
}

// sum adds a counter across both instances.
func (c *cluster) sum(f func(*metrics.Metrics) float64) float64 {
	var v float64
	for _, m := range c.metrics {
		v += f(m)
	}
	return v
}

// user is one browser with its own cookies. Each request goes to the next
// instance in turn, like nginx round-robin.
type user struct {
	name    string
	c       *cluster
	next    int
	cookies map[string]string
}

func (c *cluster) newUser(i int) *user {
	return &user{name: fmt.Sprintf("user-%02d", i), c: c, next: i, cookies: map[string]string{}}
}

func (u *user) do(path, accept string) (int, string, error) {
	base := u.c.instances[u.next%len(u.c.instances)].URL
	u.next++
	req, _ := http.NewRequest(http.MethodGet, base+path, nil)
	req.Host = limitHost
	req.Header.Set("Accept", accept)
	for k, v := range u.cookies {
		req.AddCookie(&http.Cookie{Name: k, Value: v})
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	for _, ck := range resp.Cookies() {
		if ck.MaxAge < 0 {
			delete(u.cookies, ck.Name)
		} else {
			u.cookies[ck.Name] = ck.Value
		}
	}
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), err
}

// visit loads the site's home page. inside reports whether it reached the
// ticket system; otherwise the waiting room was served.
func (u *user) visit() (inside bool, err error) {
	code, body, err := u.do("/", "text/html")
	if err != nil {
		return false, err
	}
	switch {
	case code == http.StatusOK && body == "ticket system":
		return true, nil
	case code == http.StatusTooManyRequests && strings.Contains(body, "/__wr/status"):
		return false, nil // the default 429 waiting page
	default:
		return false, fmt.Errorf("%s: neither ticket system nor 429 waiting page: %d %.80q", u.name, code, body)
	}
}

type status struct {
	Admitted bool  `json:"admitted"`
	Position int64 `json:"position"`
}

// poll is what the waiting page's JavaScript does every few seconds.
func (u *user) poll() (status, error) {
	var s status
	code, body, err := u.do("/__wr/status", "application/json")
	if err != nil {
		return s, err
	}
	if err := json.Unmarshal([]byte(body), &s); err != nil {
		return s, err
	}
	if want := map[bool]int{true: http.StatusOK, false: http.StatusTooManyRequests}[s.Admitted]; code != want {
		return s, fmt.Errorf("%s: status %d, want %d: %s", u.name, code, want, body)
	}
	return s, nil
}

// TestUsersOverLimitGoToWaitingRoom: users arrive one by one. The first
// max_active get in; everyone after that is put in the waiting room, in order.
func TestUsersOverLimitGoToWaitingRoom(t *testing.T) {
	const maxActive, total = 3, 10
	c := newCluster(t, maxActive)

	users := make([]*user, total)
	for i := range users {
		users[i] = c.newUser(i)
		inside, err := users[i].visit()
		if err != nil {
			t.Fatal(err)
		}
		if want := i < maxActive; inside != want {
			t.Fatalf("%s: inside=%v, want %v", users[i].name, inside, want)
		}
	}

	// Waiting users see their place in line, in arrival order.
	for i := maxActive; i < total; i++ {
		s, err := users[i].poll()
		if err != nil {
			t.Fatal(err)
		}
		if want := int64(i - maxActive + 1); s.Admitted || s.Position != want {
			t.Errorf("%s: %+v, want waiting at position %d", users[i].name, s, want)
		}
	}

	// Users already inside keep access while the site is full.
	for _, u := range users[:maxActive] {
		if inside, err := u.visit(); err != nil || !inside {
			t.Errorf("%s lost access: inside=%v err=%v", u.name, inside, err)
		}
	}

	if got := c.upstream.Load(); got != 2*maxActive {
		t.Errorf("ticket system got %d requests, want %d (only admitted users)", got, 2*maxActive)
	}
	direct := c.sum(func(m *metrics.Metrics) float64 {
		return testutil.ToFloat64(m.Admitted.WithLabelValues("tickets", "direct"))
	})
	queued := c.sum(func(m *metrics.Metrics) float64 { return testutil.ToFloat64(m.Enqueued.WithLabelValues("tickets")) })
	if direct != maxActive || queued != total-maxActive {
		t.Errorf("metrics: admitted direct=%v enqueued=%v, want %d and %d", direct, queued, maxActive, total-maxActive)
	}
}

// TestBurstOverLimit: many users hit the site at the same moment through both
// instances. Exactly max_active get in and everyone else gets a unique place
// in line, so the shared limit holds under concurrency.
func TestBurstOverLimit(t *testing.T) {
	const maxActive, total = 5, 60
	c := newCluster(t, maxActive)

	users := make([]*user, total)
	inside := make([]bool, total)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range users {
		users[i] = c.newUser(i)
		wg.Go(func() {
			<-start
			var err error
			if inside[i], err = users[i].visit(); err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()

	admitted := 0
	var positions []int
	for i, u := range users {
		if inside[i] {
			admitted++
			continue
		}
		s, err := u.poll()
		if err != nil {
			t.Fatal(err)
		}
		if s.Admitted {
			t.Fatalf("%s admitted while site is full", u.name)
		}
		positions = append(positions, int(s.Position))
	}
	if admitted != maxActive {
		t.Fatalf("admitted %d users, want exactly %d", admitted, maxActive)
	}
	sort.Ints(positions)
	for i, p := range positions {
		if p != i+1 {
			t.Fatalf("queue positions not 1..%d without gaps or duplicates: %v", total-maxActive, positions)
		}
	}
	if got := c.upstream.Load(); got != maxActive {
		t.Errorf("ticket system got %d requests, want %d", got, maxActive)
	}
}

// TestWaitingRoomDrainsInOrder: when admitted users' sessions expire, the
// people at the front of the line get in next, however the pollers race.
func TestWaitingRoomDrainsInOrder(t *testing.T) {
	const maxActive, total = 4, 14
	c := newCluster(t, maxActive)

	var waiting []*user // in arrival order = queue order
	for i := range total {
		u := c.newUser(i)
		in, err := u.visit()
		if err != nil {
			t.Fatal(err)
		}
		if !in {
			waiting = append(waiting, u)
		}
	}

	for round := 1; len(waiting) > 0; round++ {
		c.advance(2 * time.Minute) // everyone inside idles out, freeing all slots

		// All waiting pages poll, in random order.
		order := rand.Perm(len(waiting))
		admittedNow := map[*user]bool{}
		for _, i := range order {
			s, err := waiting[i].poll()
			if err != nil {
				t.Fatal(err)
			}
			if s.Admitted {
				admittedNow[waiting[i]] = true
			}
		}

		want := min(maxActive, len(waiting))
		if len(admittedNow) != want {
			t.Fatalf("round %d: %d admitted, want %d", round, len(admittedNow), want)
		}
		for _, u := range waiting[:want] {
			if !admittedNow[u] {
				t.Fatalf("round %d: %s was at the front but not admitted", round, u.name)
			}
			if in, err := u.visit(); err != nil || !in {
				t.Fatalf("round %d: %s admitted but can't reach the site: %v", round, u.name, err)
			}
		}
		waiting = waiting[want:]

		// Those still waiting moved up the line.
		for i, u := range waiting {
			s, err := u.poll()
			if err != nil {
				t.Fatal(err)
			}
			if s.Position != int64(i+1) {
				t.Fatalf("round %d: %s at position %d, want %d", round, u.name, s.Position, i+1)
			}
		}
	}

	wait := c.sum(func(m *metrics.Metrics) float64 {
		return testutil.ToFloat64(m.Admitted.WithLabelValues("tickets", "queue"))
	})
	if wait != total-maxActive {
		t.Errorf("admitted from queue = %v, want %d", wait, total-maxActive)
	}
}
