package nundb

import "errors"

var (
	// ErrReadOnly is returned when a mutating command is attempted on a read-only client.
	ErrReadOnly = errors.New("nundb: write operation rejected in read-only mode")

	// ErrNotFound is returned when a key does not exist (NunDB returns "<Empty>" or "empty").
	ErrNotFound = errors.New("nundb: key not found")

	// ErrAuthFailed is returned when server authentication fails.
	ErrAuthFailed = errors.New("nundb: authentication failed")

	// ErrInvalidVersion is returned when set-safe fails optimistic version verification.
	ErrInvalidVersion = errors.New("nundb: invalid version")

	// ErrNoDatabase is returned when a command requires an active database via UseDB.
	ErrNoDatabase = errors.New("nundb: no database selected")

	// ErrProtocol is returned when the server sends an unexpected or malformed response.
	ErrProtocol = errors.New("nundb: protocol error")

	// ErrClosed is returned when operating on a closed client.
	ErrClosed = errors.New("nundb: client closed")
)
