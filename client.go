package nundb

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Client is a thread-safe, zero-dependency Go client for NunDB (mateusfreira/nun-db).
type Client struct {
	addr       string
	cfg        config
	httpClient *http.Client

	mu     sync.Mutex
	conn   net.Conn
	reader *bufio.Reader
	closed bool

	// Session state replayed on HTTP transport or TCP reconnect.
	activeDB    string
	activeToken string
	authed      bool
}

// Dial connects to a NunDB instance at addr (e.g. "127.0.0.1:3014" for TCP,
// or "http://127.0.0.1:3013" for HTTP). If WithAuth and/or WithDatabase are
// supplied, they are executed immediately.
func Dial(ctx context.Context, addr string, opts ...Option) (*Client, error) {
	cfg := defaultConfig()
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}

	// Auto-detect HTTP transport when addr has an http(s):// scheme.
	if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
		cfg.transport = TransportHTTP
	}

	c := &Client{
		addr: addr,
		cfg:  cfg,
		httpClient: &http.Client{
			Timeout: cfg.timeout,
		},
	}

	if cfg.transport == TransportTCP {
		if err := c.dialTCP(ctx); err != nil {
			return nil, err
		}
	}

	if cfg.user != "" || cfg.password != "" {
		if err := c.Auth(ctx, cfg.user, cfg.password); err != nil {
			_ = c.Close()
			return nil, err
		}
	}
	if cfg.database != "" {
		if err := c.UseDB(ctx, cfg.database, cfg.dbToken); err != nil {
			_ = c.Close()
			return nil, err
		}
	}
	return c, nil
}

func (c *Client) dialTCP(ctx context.Context) error {
	dialer := &net.Dialer{Timeout: c.cfg.timeout}
	conn, err := dialer.DialContext(ctx, "tcp", c.addr)
	if err != nil {
		return fmt.Errorf("nundb: tcp dial %s: %w", c.addr, err)
	}
	c.conn = conn
	c.reader = bufio.NewReader(conn)
	return nil
}

// ReadOnly reports whether the client enforces read-only mode.
func (c *Client) ReadOnly() bool {
	return c.cfg.readOnly
}

// Close closes any underlying TCP connection.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	if c.conn != nil {
		err := c.conn.Close()
		c.conn = nil
		return err
	}
	return nil
}

// Auth authenticates the session with NunDB (`auth <user> <password>`).
func (c *Client) Auth(ctx context.Context, user, password string) error {
	u, err := sanitizeToken(user)
	if err != nil {
		return err
	}
	p, err := sanitizeToken(password)
	if err != nil {
		return err
	}
	resp, err := c.exec(ctx, fmt.Sprintf("auth %s %s", u, p))
	if err != nil {
		return err
	}
	lower := strings.ToLower(strings.TrimSpace(resp))
	if strings.Contains(lower, "invalid") || strings.HasPrefix(lower, "error") {
		return fmt.Errorf("%w: %s", ErrAuthFailed, strings.TrimSpace(resp))
	}
	c.mu.Lock()
	c.cfg.user = user
	c.cfg.password = password
	c.authed = true
	c.mu.Unlock()
	return nil
}

// UseDB selects the active database (`use-db <name> <token>`).
func (c *Client) UseDB(ctx context.Context, name, token string) error {
	n, err := sanitizeToken(name)
	if err != nil {
		return err
	}
	t, err := sanitizeToken(token)
	if err != nil {
		return err
	}
	cmd := fmt.Sprintf("use-db %s %s", n, t)
	if t == "" {
		cmd = fmt.Sprintf("use-db %s", n)
	}
	resp, err := c.exec(ctx, cmd)
	if err != nil {
		return err
	}
	trimmed := strings.TrimSpace(resp)
	if strings.HasPrefix(strings.ToLower(trimmed), "error") || strings.Contains(strings.ToLower(trimmed), "invalid") {
		return parseServerError(trimmed)
	}
	c.mu.Lock()
	c.activeDB = name
	c.activeToken = token
	c.mu.Unlock()
	return nil
}

// Keys returns all keys matching pattern (empty string returns all keys).
// NunDB supports prefix (`foo*`), suffix (`*foo`), and substring (`foo`) matching.
func (c *Client) Keys(ctx context.Context, pattern string) ([]string, error) {
	cmd := "keys"
	if pattern != "" {
		p, err := sanitizeToken(pattern)
		if err != nil {
			return nil, err
		}
		cmd = "keys " + p
	}
	resp, err := c.exec(ctx, cmd)
	if err != nil {
		return nil, err
	}
	return parseKeysResponse(resp)
}

// Get retrieves the value stored at key. Returns ErrNotFound if absent.
func (c *Client) Get(ctx context.Context, key string) (string, error) {
	k, err := sanitizeToken(key)
	if err != nil {
		return "", err
	}
	resp, err := c.exec(ctx, "get "+k)
	if err != nil {
		return "", err
	}
	return parseValueResponse(resp)
}

// GetSafe retrieves both the value and its optimistic concurrency version (`get-safe <key>`).
func (c *Client) GetSafe(ctx context.Context, key string) (VersionedValue, error) {
	k, err := sanitizeToken(key)
	if err != nil {
		return VersionedValue{}, err
	}
	resp, err := c.exec(ctx, "get-safe "+k)
	if err != nil {
		return VersionedValue{}, err
	}
	return parseVersionedResponse(resp)
}

// ListDBs queries NunDB for available databases (`debug list-dbs`).
func (c *Client) ListDBs(ctx context.Context) ([]string, error) {
	resp, err := c.exec(ctx, "debug list-dbs")
	if err != nil {
		return nil, err
	}
	trimmed := strings.TrimSpace(resp)
	if trimmed == "" || strings.EqualFold(trimmed, "empty") {
		return nil, nil
	}
	if strings.HasPrefix(strings.ToLower(trimmed), "error") {
		return nil, parseServerError(trimmed)
	}
	// Strip optional leading label like "dbs:" or "dbs "
	for _, prefix := range []string{"dbs:", "dbs ", "databases:"} {
		if strings.HasPrefix(strings.ToLower(trimmed), prefix) {
			trimmed = strings.TrimSpace(trimmed[len(prefix):])
			break
		}
	}
	parts := strings.FieldsFunc(trimmed, func(r rune) bool {
		return r == ',' || r == ';' || r == ' ' || r == '\t'
	})
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p != "" {
			out = append(out, p)
		}
	}
	return out, nil
}

// Set assigns value to key. Rejected when WithReadOnly(true) is enabled.
func (c *Client) Set(ctx context.Context, key, value string) error {
	if c.cfg.readOnly {
		return ErrReadOnly
	}
	k, err := sanitizeToken(key)
	if err != nil {
		return err
	}
	v, err := sanitizeValue(value)
	if err != nil {
		return err
	}
	resp, err := c.exec(ctx, fmt.Sprintf("set %s %s", k, v))
	if err != nil {
		return err
	}
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(resp)), "error") {
		return parseServerError(resp)
	}
	return nil
}

// SetSafe performs an optimistic-concurrency write (`set-safe <key> <version> <value>`).
func (c *Client) SetSafe(ctx context.Context, key string, version int64, value string) error {
	if c.cfg.readOnly {
		return ErrReadOnly
	}
	k, err := sanitizeToken(key)
	if err != nil {
		return err
	}
	v, err := sanitizeValue(value)
	if err != nil {
		return err
	}
	resp, err := c.exec(ctx, fmt.Sprintf("set-safe %s %d %s", k, version, v))
	if err != nil {
		return err
	}
	trimmed := strings.TrimSpace(resp)
	if strings.HasPrefix(strings.ToLower(trimmed), "error") || strings.Contains(strings.ToLower(trimmed), "invalid version") {
		return parseServerError(trimmed)
	}
	return nil
}

// Remove deletes key from the active database.
func (c *Client) Remove(ctx context.Context, key string) error {
	if c.cfg.readOnly {
		return ErrReadOnly
	}
	k, err := sanitizeToken(key)
	if err != nil {
		return err
	}
	resp, err := c.exec(ctx, "remove "+k)
	if err != nil {
		return err
	}
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(resp)), "error") {
		return parseServerError(resp)
	}
	return nil
}

// Increment atomically adds delta to a numeric key (`increment <key> <delta>`).
func (c *Client) Increment(ctx context.Context, key string, delta int64) error {
	if c.cfg.readOnly {
		return ErrReadOnly
	}
	k, err := sanitizeToken(key)
	if err != nil {
		return err
	}
	resp, err := c.exec(ctx, "increment "+k+" "+strconv.FormatInt(delta, 10))
	if err != nil {
		return err
	}
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(resp)), "error") {
		return parseServerError(resp)
	}
	return nil
}

// CreateDB creates a new database (`create-db <name> <token>`).
func (c *Client) CreateDB(ctx context.Context, name, token string) error {
	if c.cfg.readOnly {
		return ErrReadOnly
	}
	n, err := sanitizeToken(name)
	if err != nil {
		return err
	}
	t, err := sanitizeToken(token)
	if err != nil {
		return err
	}
	resp, err := c.exec(ctx, fmt.Sprintf("create-db %s %s", n, t))
	if err != nil {
		return err
	}
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(resp)), "error") {
		return parseServerError(resp)
	}
	return nil
}

// Snapshot triggers a disk snapshot (`snapshot <reclaim>`).
func (c *Client) Snapshot(ctx context.Context, reclaim bool) error {
	if c.cfg.readOnly {
		return ErrReadOnly
	}
	resp, err := c.exec(ctx, fmt.Sprintf("snapshot %t", reclaim))
	if err != nil {
		return err
	}
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(resp)), "error") {
		return parseServerError(resp)
	}
	return nil
}

// Watch subscribes to real-time updates for key over a dedicated TCP connection.
// The returned channel closes automatically when ctx is cancelled or the connection ends.
func (c *Client) Watch(ctx context.Context, key string) (<-chan Event, error) {
	if c.cfg.transport != TransportTCP {
		return nil, fmt.Errorf("%w: Watch requires TCP transport", ErrProtocol)
	}
	k, err := sanitizeToken(key)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	user, pwd := c.cfg.user, c.cfg.password
	dbName, dbToken := c.activeDB, c.activeToken
	addr := c.addr
	timeout := c.cfg.timeout
	c.mu.Unlock()

	dialer := &net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("nundb: watch dial %s: %w", addr, err)
	}

	reader := bufio.NewReader(conn)
	sendLine := func(cmd string) (string, error) {
		_ = conn.SetDeadline(time.Now().Add(timeout))
		if _, err := io.WriteString(conn, cmd+"\n"); err != nil {
			return "", err
		}
		line, err := reader.ReadString('\n')
		return strings.TrimRight(line, "\r\n"), err
	}

	if user != "" || pwd != "" {
		if resp, err := sendLine(fmt.Sprintf("auth %s %s", user, pwd)); err != nil {
			_ = conn.Close()
			return nil, err
		} else if strings.Contains(strings.ToLower(resp), "invalid") {
			_ = conn.Close()
			return nil, ErrAuthFailed
		}
	}
	if dbName != "" {
		cmd := fmt.Sprintf("use-db %s %s", dbName, dbToken)
		if dbToken == "" {
			cmd = "use-db " + dbName
		}
		if _, err := sendLine(cmd); err != nil {
			_ = conn.Close()
			return nil, err
		}
	}
	if _, err := io.WriteString(conn, "watch "+k+"\n"); err != nil {
		_ = conn.Close()
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})

	ch := make(chan Event, 16)
	go func() {
		defer close(ch)
		defer conn.Close()

		// Close connection when ctx cancels so ReadString unblocks immediately.
		done := make(chan struct{})
		defer close(done)
		go func() {
			select {
			case <-ctx.Done():
				_ = conn.Close()
			case <-done:
			}
		}()

		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				return
			}
			trimmed := strings.TrimSpace(line)
			if strings.HasPrefix(trimmed, "changed ") {
				rest := strings.TrimPrefix(trimmed, "changed ")
				parts := strings.SplitN(rest, " ", 2)
				ev := Event{Key: parts[0]}
				if len(parts) == 2 {
					ev.Value = parts[1]
				}
				select {
				case ch <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return ch, nil
}

// exec dispatches a single NunDB command over the configured transport.
func (c *Client) exec(ctx context.Context, cmd string) (string, error) {
	if c.cfg.transport == TransportHTTP {
		return c.execHTTP(ctx, cmd)
	}
	return c.execTCP(ctx, cmd)
}

func (c *Client) execTCP(ctx context.Context, cmd string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return "", ErrClosed
	}
	if c.conn == nil {
		if err := c.dialTCP(ctx); err != nil {
			return "", err
		}
	}

	deadline := time.Now().Add(c.cfg.timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = c.conn.SetDeadline(deadline)
	defer func() { _ = c.conn.SetDeadline(time.Time{}) }()

	if _, err := io.WriteString(c.conn, cmd+"\n"); err != nil {
		_ = c.conn.Close()
		c.conn = nil
		return "", fmt.Errorf("nundb: write %q: %w", cmd, err)
	}

	line, err := c.reader.ReadString('\n')
	if err != nil {
		_ = c.conn.Close()
		c.conn = nil
		return "", fmt.Errorf("nundb: read response for %q: %w", cmd, err)
	}
	return strings.TrimRight(line, "\r\n"), nil
}

func (c *Client) execHTTP(ctx context.Context, cmd string) (string, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return "", ErrClosed
	}
	// NunDB HTTP endpoint accepts semicolon-separated command batches so auth + use-db
	// context can accompany stateless HTTP calls.
	var batch []string
	if !strings.HasPrefix(cmd, "auth ") && (c.cfg.user != "" || c.cfg.password != "") {
		batch = append(batch, fmt.Sprintf("auth %s %s", c.cfg.user, c.cfg.password))
	}
	if !strings.HasPrefix(cmd, "use-db ") && !strings.HasPrefix(cmd, "auth ") && c.activeDB != "" {
		if c.activeToken != "" {
			batch = append(batch, fmt.Sprintf("use-db %s %s", c.activeDB, c.activeToken))
		} else {
			batch = append(batch, "use-db "+c.activeDB)
		}
	}
	batch = append(batch, cmd)
	payload := strings.Join(batch, ";")
	url := c.addr
	c.mu.Unlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewBufferString(payload))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "text/plain")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("nundb: http request: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return "", err
	}
	if resp.StatusCode >= 400 {
		return "", fmt.Errorf("%w: http %d: %s", ErrProtocol, resp.StatusCode, strings.TrimSpace(string(body)))
	}

	// Return the last non-empty response line (corresponding to the requested cmd).
	lines := strings.Split(strings.ReplaceAll(string(body), "\r\n", "\n"), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if s := strings.TrimSpace(lines[i]); s != "" {
			return s, nil
		}
	}
	return "", nil
}
