package nundb

import (
	"fmt"
	"strconv"
	"strings"
)

// VersionedValue represents a value paired with its optimistic concurrency version
// returned by get-safe.
type VersionedValue struct {
	Version int64
	Value   string
}

// Event represents a real-time change delivered by Watch.
type Event struct {
	Key   string
	Value string
}

// sanitizeToken rejects CR/LF or spaces in single-token protocol arguments to prevent
// command injection on the line-delimited wire protocol.
func sanitizeToken(arg string) (string, error) {
	if strings.ContainsAny(arg, "\r\n \t") {
		return "", fmt.Errorf("%w: argument %q contains whitespace or newline", ErrProtocol, arg)
	}
	return arg, nil
}

// sanitizeValue rejects CR/LF in single-line values.
func sanitizeValue(val string) (string, error) {
	if strings.ContainsAny(val, "\r\n") {
		return "", fmt.Errorf("%w: value contains newline", ErrProtocol)
	}
	return val, nil
}

// parseValueResponse parses NunDB's response to `get <key>`.
// Expected forms:
//   - "value <payload>"
//   - "empty" / "<Empty>"
//   - "error <msg>"
func parseValueResponse(line string) (string, error) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" || strings.EqualFold(trimmed, "empty") || trimmed == "<Empty>" || trimmed == "value <Empty>" {
		return "", ErrNotFound
	}
	if strings.HasPrefix(trimmed, "error") {
		return "", parseServerError(trimmed)
	}
	if strings.HasPrefix(trimmed, "value ") {
		val := strings.TrimPrefix(trimmed, "value ")
		if val == "<Empty>" || val == "empty" {
			return "", ErrNotFound
		}
		return val, nil
	}
	return trimmed, nil
}

// parseVersionedResponse parses NunDB's response to `get-safe <key>`.
// Expected forms: "value-version <ver> <payload>" or "empty" / "<Empty>".
func parseVersionedResponse(line string) (VersionedValue, error) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" || strings.EqualFold(trimmed, "empty") || trimmed == "<Empty>" {
		return VersionedValue{}, ErrNotFound
	}
	if strings.HasPrefix(trimmed, "error") {
		return VersionedValue{}, parseServerError(trimmed)
	}
	if strings.HasPrefix(trimmed, "value-version ") {
		rest := strings.TrimPrefix(trimmed, "value-version ")
		parts := strings.SplitN(rest, " ", 2)
		if len(parts) < 1 {
			return VersionedValue{}, fmt.Errorf("%w: malformed value-version %q", ErrProtocol, line)
		}
		ver, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			return VersionedValue{}, fmt.Errorf("%w: invalid version %q", ErrProtocol, parts[0])
		}
		val := ""
		if len(parts) == 2 {
			val = parts[1]
		}
		if val == "<Empty>" {
			return VersionedValue{}, ErrNotFound
		}
		return VersionedValue{Version: ver, Value: val}, nil
	}
	return VersionedValue{}, fmt.Errorf("%w: unexpected get-safe response %q", ErrProtocol, line)
}

// parseKeysResponse parses NunDB's response to `keys [pattern]`.
// Expected forms: "keys k1,k2,k3" or "keys " or "empty".
func parseKeysResponse(line string) ([]string, error) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" || strings.EqualFold(trimmed, "empty") || trimmed == "keys" {
		return nil, nil
	}
	if strings.HasPrefix(trimmed, "error") {
		return nil, parseServerError(trimmed)
	}
	body := strings.TrimSpace(strings.TrimPrefix(trimmed, "keys"))
	if body == "" {
		return nil, nil
	}
	raw := strings.Split(body, ",")
	out := make([]string, 0, len(raw))
	for _, k := range raw {
		k = strings.TrimSpace(k)
		if k != "" {
			out = append(out, k)
		}
	}
	return out, nil
}

func parseServerError(line string) error {
	lower := strings.ToLower(line)
	switch {
	case strings.Contains(lower, "invalid auth") || strings.Contains(lower, "unauthorized"):
		return fmt.Errorf("%w: %s", ErrAuthFailed, line)
	case strings.Contains(lower, "invalid version"):
		return fmt.Errorf("%w: %s", ErrInvalidVersion, line)
	case strings.Contains(lower, "no db") || strings.Contains(lower, "no database"):
		return fmt.Errorf("%w: %s", ErrNoDatabase, line)
	default:
		return fmt.Errorf("%w: %s", ErrProtocol, line)
	}
}
