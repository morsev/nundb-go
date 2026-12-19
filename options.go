package nundb

import "time"

// Transport selects the wire protocol used to talk to NunDB.
type Transport int

const (
	// TransportTCP connects directly to NunDB's raw TCP text socket (default port 3014).
	TransportTCP Transport = iota
	// TransportHTTP sends commands over NunDB's HTTP endpoint (default port 3013).
	TransportHTTP
)

type config struct {
	transport Transport
	timeout   time.Duration
	readOnly  bool
	user      string
	password  string
	database  string
	dbToken   string
}

func defaultConfig() config {
	return config{
		transport: TransportTCP,
		timeout:   10 * time.Second,
	}
}

// Option configures a Client.
type Option func(*config)

// WithTransport chooses between TCP (default, :3014) and HTTP (:3013).
func WithTransport(t Transport) Option {
	return func(c *config) {
		c.transport = t
	}
}

// WithTimeout sets the per-operation network timeout (default 10s).
func WithTimeout(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.timeout = d
		}
	}
}

// WithReadOnly enforces strict read-only mode. Any mutating method returns ErrReadOnly
// locally without sending bytes to the server.
func WithReadOnly(ro bool) Option {
	return func(c *config) {
		c.readOnly = ro
	}
}

// WithAuth configures credentials sent automatically during Dial.
func WithAuth(user, password string) Option {
	return func(c *config) {
		c.user = user
		c.password = password
	}
}

// WithDatabase configures the initial database selected via use-db during Dial.
func WithDatabase(name, token string) Option {
	return func(c *config) {
		c.database = name
		c.dbToken = token
	}
}
