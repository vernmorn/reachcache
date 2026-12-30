package reachcache

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PeerError describes a failed request forwarded to a remote owner node.
// Unwrap returns the mapped local sentinel error when one exists (for use with
// errors.Is), otherwise the underlying status error.
type PeerError struct {
	Op    string
	Addr  string
	Group string
	Key   string
	Code  codes.Code
	Msg   string
	Err   error
}

func (e *PeerError) Error() string {
	return fmt.Sprintf("reachcache: peer %s to %s for group %q key %q failed: %s (code=%s)",
		e.Op, e.Addr, e.Group, e.Key, e.Msg, e.Code)
}

func (e *PeerError) Unwrap() error { return e.Err }

const (
	reasonKeyRequired   = "KEY_REQUIRED"
	reasonInvalidTTL    = "INVALID_TTL"
	reasonInvalidConfig = "INVALID_CONFIG"
	reasonValueTooLarge = "VALUE_TOO_LARGE"
	reasonGroupNotFound = "GROUP_NOT_FOUND"
	reasonGroupClosed   = "GROUP_CLOSED"
	reasonKeyNotFound   = "KEY_NOT_FOUND"
	reasonSeparator     = ": "
)

// statusError builds a gRPC status error carrying a machine-readable reason
// prefix followed by message: "<REASON>: <message>".
func statusError(code codes.Code, reason, msg string) error {
	if reason == "" {
		return status.Error(code, msg)
	}
	return status.Error(code, reason+reasonSeparator+msg)
}

func knownReason(reason string) bool {
	switch reason {
	case reasonKeyRequired, reasonInvalidTTL, reasonInvalidConfig, reasonValueTooLarge,
		reasonGroupNotFound, reasonGroupClosed, reasonKeyNotFound:
		return true
	}
	return false
}

// extractReason parses a server status message produced by statusError.
func extractReason(msg string) (reason, text string) {
	if i := strings.Index(msg, reasonSeparator); i > 0 {
		r := msg[:i]
		if knownReason(r) {
			return r, msg[i+len(reasonSeparator):]
		}
	}
	return "", msg
}

// mapPeerError converts a client-side transport error into a PeerError with a
// mapped sentinel error. ctx is the caller context before any internal RPC
// timeout was derived.
func mapPeerError(op, addr, group, key string, ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	pe := &PeerError{Op: op, Addr: addr, Group: group, Key: key}

	st, ok := status.FromError(err)
	if !ok {
		pe.Code = codes.Unknown
		pe.Msg = err.Error()
		pe.Err = fmt.Errorf("%w: %v", ErrPeerUnavailable, err)
		return pe
	}
	pe.Code = st.Code()
	pe.Msg = st.Message()
	reason, _ := extractReason(st.Message())

	switch reason {
	case reasonKeyRequired:
		pe.Err = ErrKeyRequired
		return pe
	case reasonInvalidTTL:
		pe.Err = ErrInvalidTTL
		return pe
	case reasonInvalidConfig:
		pe.Err = ErrInvalidConfig
		return pe
	case reasonValueTooLarge:
		pe.Err = ErrValueTooLarge
		return pe
	case reasonGroupNotFound:
		pe.Err = ErrGroupNotFound
		return pe
	case reasonGroupClosed:
		pe.Err = ErrGroupClosed
		return pe
	case reasonKeyNotFound:
		pe.Err = ErrNotFound
		return pe
	}

	switch st.Code() {
	case codes.ResourceExhausted:
		pe.Err = fmt.Errorf("%w: %s", ErrValueTooLarge, st.Message())
	case codes.Unavailable:
		pe.Err = fmt.Errorf("%w: %v", ErrPeerUnavailable, err)
	case codes.DeadlineExceeded:
		if ctx != nil && ctx.Err() != nil {
			pe.Err = ctx.Err()
		} else {
			pe.Err = context.DeadlineExceeded
		}
	case codes.Canceled:
		if ctx != nil && ctx.Err() != nil {
			pe.Err = ctx.Err()
		} else {
			pe.Err = context.Canceled
		}
	default:
		pe.Err = err
	}
	return pe
}

// peerClientError wraps a local client construction failure (for example a
// closed pool or TLS configuration error) as an unavailable peer error.
func peerClientError(op, addr, group, key string, err error) error {
	return &PeerError{
		Op:    op,
		Addr:  addr,
		Group: group,
		Key:   key,
		Code:  codes.Unavailable,
		Msg:   err.Error(),
		Err:   fmt.Errorf("%w: %v", ErrPeerUnavailable, err),
	}
}
