package nundb

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// mockServer simulates NunDB's TCP (:3014) and HTTP (:3013) text wire protocol.
type mockServer struct {
	mu       sync.Mutex
	user     string
	password string
	dbs      map[string]map[string]mockEntry
	watchers map[string][]chan Event
}

type mockEntry struct {
	val string
	ver int64
}

func newMockServer(user, pwd string) *mockServer {
	return &mockServer{
		user:     user,
		password: pwd,
		dbs: map[string]map[string]mockEntry{
			"default": {},
		},
		watchers: make(map[string][]chan Event),
	}
}

func (m *mockServer) handleLine(state *mockSession, line string) string {
	line = strings.TrimSpace(line)
	if line == "" {
		return ""
	}
	parts := strings.SplitN(line, " ", 2)
	cmd := strings.ToLower(parts[0])
	rest := ""
	if len(parts) == 2 {
		rest = parts[1]
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	switch cmd {
	case "auth":
		f := strings.Fields(rest)
		if len(f) == 2 && f[0] == m.user && f[1] == m.password {
			state.authed = true
			return "valid auth"
		}
		return "invalid auth"
	case "use-db":
		f := strings.Fields(rest)
		if len(f) < 1 {
			return "error no db"
		}
		if _, ok := m.dbs[f[0]]; !ok {
			m.dbs[f[0]] = map[string]mockEntry{}
		}
		state.db = f[0]
		return "ok"
	case "create-db":
		f := strings.Fields(rest)
		if len(f) < 1 {
			return "error missing db"
		}
		if _, ok := m.dbs[f[0]]; !ok {
			m.dbs[f[0]] = map[string]mockEntry{}
		}
		return "ok"
	case "debug":
		if strings.TrimSpace(rest) == "list-dbs" {
			names := make([]string, 0, len(m.dbs))
			for k := range m.dbs {
				names = append(names, k)
			}
			sort.Strings(names)
			return "dbs: " + strings.Join(names, ",")
		}
		return "ok"
	}

	db := m.dbs[state.db]
	if db == nil {
		return "error no database selected"
	}

	switch cmd {
	case "keys":
		pattern := strings.TrimSpace(rest)
		var out []string
		for k := range db {
			if matchNunPattern(k, pattern) {
				out = append(out, k)
			}
		}
		sort.Strings(out)
		return "keys " + strings.Join(out, ",")
	case "get":
		e, ok := db[strings.TrimSpace(rest)]
		if !ok {
			return "empty"
		}
		return "value " + e.val
	case "get-safe":
		e, ok := db[strings.TrimSpace(rest)]
		if !ok {
			return "empty"
		}
		return fmt.Sprintf("value-version %d %s", e.ver, e.val)
	case "set":
		p := strings.SplitN(rest, " ", 2)
		if len(p) < 2 {
			return "error malformed set"
		}
		cur := db[p[0]]
		cur.val = p[1]
		cur.ver++
		db[p[0]] = cur
		m.notifyLocked(p[0], p[1])
		return "ok"
	case "set-safe":
		p := strings.SplitN(rest, " ", 3)
		if len(p) < 3 {
			return "error malformed set-safe"
		}
		wantVer, _ := strconv.ParseInt(p[1], 10, 64)
		cur := db[p[0]]
		if cur.ver != wantVer {
			return "error invalid version"
		}
		cur.val = p[2]
		cur.ver++
		db[p[0]] = cur
		m.notifyLocked(p[0], p[2])
		return "ok"
	case "remove":
		delete(db, strings.TrimSpace(rest))
		return "ok"
	case "increment":
		f := strings.Fields(rest)
		if len(f) != 2 {
			return "error malformed increment"
		}
		delta, _ := strconv.ParseInt(f[1], 10, 64)
		cur := db[f[0]]
		n, _ := strconv.ParseInt(cur.val, 10, 64)
		cur.val = strconv.FormatInt(n+delta, 10)
		cur.ver++
		db[f[0]] = cur
		return "ok"
	default:
		return "error unknown command"
	}
}

func (m *mockServer) notifyLocked(key, val string) {
	for _, ch := range m.watchers[key] {
		select {
		case ch <- Event{Key: key, Value: val}:
		default:
		}
	}
}

func matchNunPattern(key, pattern string) bool {
	if pattern == "" || pattern == "*" {
		return true
	}
	if strings.HasSuffix(pattern, "*") && !strings.HasPrefix(pattern, "*") {
		return strings.HasPrefix(key, strings.TrimSuffix(pattern, "*"))
	}
	if strings.HasPrefix(pattern, "*") && !strings.HasSuffix(pattern, "*") {
		return strings.HasSuffix(key, strings.TrimPrefix(pattern, "*"))
	}
	return strings.Contains(key, strings.Trim(pattern, "*"))
}

type mockSession struct {
	authed bool
	db     string
}

func (m *mockServer) startTCP(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go m.serveConn(conn)
		}
	}()
	return ln.Addr().String()
}

func (m *mockServer) serveConn(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	state := &mockSession{db: "default"}
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "watch ") {
			key := strings.TrimSpace(strings.TrimPrefix(trimmed, "watch "))
			ch := make(chan Event, 8)
			m.mu.Lock()
			m.watchers[key] = append(m.watchers[key], ch)
			m.mu.Unlock()
			for ev := range ch {
				if _, err := fmt.Fprintf(conn, "changed %s %s\n", ev.Key, ev.Value); err != nil {
					return
				}
			}
			return
		}
		resp := m.handleLine(state, trimmed)
		if _, err := io.WriteString(conn, resp+"\n"); err != nil {
			return
		}
	}
}

func (m *mockServer) startHTTP(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		state := &mockSession{db: "default"}
		var out []string
		for _, part := range strings.Split(string(body), ";") {
			if s := strings.TrimSpace(part); s != "" {
				out = append(out, m.handleLine(state, s))
			}
		}
		_, _ = io.WriteString(w, strings.Join(out, "\n")+"\n")
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestTCPFullFlowAndReadOnly(t *testing.T) {
	srv := newMockServer("admin", "secret")
	addr := srv.startTCP(t)
	ctx := context.Background()

	// Auth failure check
	if _, err := Dial(ctx, addr, WithAuth("admin", "wrong")); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("expected ErrAuthFailed, got %v", err)
	}

	// Read-write client
	rw, err := Dial(ctx, addr, WithAuth("admin", "secret"), WithDatabase("app", "tok"))
	if err != nil {
		t.Fatalf("dial rw: %v", err)
	}
	defer rw.Close()

	if err := rw.Set(ctx, "users:1", `{"id":1,"name":"Ada"}`); err != nil {
		t.Fatalf("set: %v", err)
	}
	if err := rw.Set(ctx, "users:2", `{"id":2,"name":"Grace"}`); err != nil {
		t.Fatalf("set: %v", err)
	}
	if err := rw.Set(ctx, "orders:100", `{"id":100,"user_id":1}`); err != nil {
		t.Fatalf("set: %v", err)
	}
	if err := rw.Increment(ctx, "metrics:visits", 5); err != nil {
		t.Fatalf("increment: %v", err)
	}

	// Keys globbing
	userKeys, err := rw.Keys(ctx, "users:*")
	if err != nil || len(userKeys) != 2 {
		t.Fatalf("expected 2 user keys, got %v (err=%v)", userKeys, err)
	}

	// GetSafe + SetSafe optimistic concurrency
	vv, err := rw.GetSafe(ctx, "users:1")
	if err != nil || vv.Version != 1 {
		t.Fatalf("get-safe: got %+v, err=%v", vv, err)
	}
	if err := rw.SetSafe(ctx, "users:1", 99, "bad"); !errors.Is(err, ErrInvalidVersion) {
		t.Fatalf("expected ErrInvalidVersion, got %v", err)
	}
	if err := rw.SetSafe(ctx, "users:1", vv.Version, `{"id":1,"name":"Ada Lovelace"}`); err != nil {
		t.Fatalf("set-safe valid: %v", err)
	}

	// Strict ReadOnly client
	ro, err := Dial(ctx, addr, WithAuth("admin", "secret"), WithDatabase("app", "tok"), WithReadOnly(true))
	if err != nil {
		t.Fatalf("dial ro: %v", err)
	}
	defer ro.Close()

	if !ro.ReadOnly() {
		t.Fatal("expected ReadOnly() == true")
	}
	if err := ro.Set(ctx, "x", "1"); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("expected ErrReadOnly on Set, got %v", err)
	}
	if err := ro.Remove(ctx, "users:1"); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("expected ErrReadOnly on Remove, got %v", err)
	}
	if err := ro.Increment(ctx, "metrics:visits", 1); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("expected ErrReadOnly on Increment, got %v", err)
	}

	val, err := ro.Get(ctx, "users:1")
	if err != nil || !strings.Contains(val, "Ada Lovelace") {
		t.Fatalf("ro.Get: got %q, err=%v", val, err)
	}
	if _, err := ro.Get(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	dbs, err := ro.ListDBs(ctx)
	if err != nil || len(dbs) < 2 {
		t.Fatalf("ListDBs: got %v, err=%v", dbs, err)
	}
}

func TestHTTPTransport(t *testing.T) {
	srv := newMockServer("admin", "secret")
	url := srv.startHTTP(t)
	ctx := context.Background()

	c, err := Dial(ctx, url, WithAuth("admin", "secret"), WithDatabase("shop", "tok"))
	if err != nil {
		t.Fatalf("dial http: %v", err)
	}
	defer c.Close()

	if err := c.Set(ctx, "items:1", `{"sku":"A1"}`); err != nil {
		t.Fatalf("http set: %v", err)
	}
	val, err := c.Get(ctx, "items:1")
	if err != nil || val != `{"sku":"A1"}` {
		t.Fatalf("http get: got %q, err=%v", val, err)
	}
}

func TestWatchRealTimeEvents(t *testing.T) {
	srv := newMockServer("admin", "secret")
	addr := srv.startTCP(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	c, err := Dial(ctx, addr, WithAuth("admin", "secret"), WithDatabase("live", "tok"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	events, err := c.Watch(ctx, "orders:1")
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	time.Sleep(40 * time.Millisecond)

	if err := c.Set(ctx, "orders:1", `{"status":"paid"}`); err != nil {
		t.Fatal(err)
	}

	select {
	case ev := <-events:
		if ev.Key != "orders:1" || ev.Value != `{"status":"paid"}` {
			t.Fatalf("unexpected event: %+v", ev)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for watch event")
	}
}
