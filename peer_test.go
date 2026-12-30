package reachcache

import (
	"context"
	"errors"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPeerErrorMapping(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	cases := []struct {
		name     string
		err      error
		ctx      context.Context
		wantIs   error
		wantCode codes.Code
	}{
		{
			name:     "key required",
			err:      statusError(codes.InvalidArgument, reasonKeyRequired, "key is required"),
			wantIs:   ErrKeyRequired,
			wantCode: codes.InvalidArgument,
		},
		{
			name:     "invalid ttl",
			err:      statusError(codes.InvalidArgument, reasonInvalidTTL, "ttl must not be negative"),
			wantIs:   ErrInvalidTTL,
			wantCode: codes.InvalidArgument,
		},
		{
			name:     "invalid config",
			err:      statusError(codes.InvalidArgument, reasonInvalidConfig, "invalid group name"),
			wantIs:   ErrInvalidConfig,
			wantCode: codes.InvalidArgument,
		},
		{
			name:     "value too large",
			err:      statusError(codes.InvalidArgument, reasonValueTooLarge, "value exceeds max bytes"),
			wantIs:   ErrValueTooLarge,
			wantCode: codes.InvalidArgument,
		},
		{
			name:     "group not found",
			err:      statusError(codes.NotFound, reasonGroupNotFound, "group not found"),
			wantIs:   ErrGroupNotFound,
			wantCode: codes.NotFound,
		},
		{
			name:     "group closed",
			err:      statusError(codes.FailedPrecondition, reasonGroupClosed, "group is closed"),
			wantIs:   ErrGroupClosed,
			wantCode: codes.FailedPrecondition,
		},
		{
			name:     "key not found",
			err:      statusError(codes.NotFound, reasonKeyNotFound, "key not found"),
			wantIs:   ErrNotFound,
			wantCode: codes.NotFound,
		},
		{
			name:     "resource exhausted",
			err:      status.Error(codes.ResourceExhausted, "received message larger than max"),
			wantIs:   ErrValueTooLarge,
			wantCode: codes.ResourceExhausted,
		},
		{
			name:     "unavailable",
			err:      status.Error(codes.Unavailable, "connection refused"),
			wantIs:   ErrPeerUnavailable,
			wantCode: codes.Unavailable,
		},
		{
			name:     "derived deadline",
			err:      status.Error(codes.DeadlineExceeded, "deadline exceeded"),
			ctx:      context.Background(),
			wantIs:   context.DeadlineExceeded,
			wantCode: codes.DeadlineExceeded,
		},
		{
			name:     "caller canceled",
			err:      status.Error(codes.Canceled, "canceled"),
			ctx:      ctx,
			wantIs:   context.Canceled,
			wantCode: codes.Canceled,
		},
		{
			name:     "unauthenticated",
			err:      status.Error(codes.Unauthenticated, "invalid token"),
			wantCode: codes.Unauthenticated,
		},
		{
			name:     "internal",
			err:      status.Error(codes.Internal, "internal error"),
			wantCode: codes.Internal,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := mapPeerError("get", "127.0.0.1:1", "grp", "key", tc.ctx, tc.err)
			var pe *PeerError
			if !errors.As(got, &pe) {
				t.Fatalf("error %v is not *PeerError", got)
			}
			if pe.Code != tc.wantCode {
				t.Fatalf("Code = %s, want %s", pe.Code, tc.wantCode)
			}
			if pe.Op != "get" || pe.Addr != "127.0.0.1:1" || pe.Group != "grp" || pe.Key != "key" {
				t.Fatalf("unexpected PeerError fields: %+v", pe)
			}
			if tc.wantIs != nil && !errors.Is(got, tc.wantIs) {
				t.Fatalf("errors.Is(%v, %v) = false", got, tc.wantIs)
			}
			if !strings.Contains(got.Error(), "127.0.0.1:1") {
				t.Fatalf("error string missing address: %q", got.Error())
			}
		})
	}
}

func TestStatusReasonHelpers(t *testing.T) {
	err := statusError(codes.InvalidArgument, reasonKeyRequired, "key is required")
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.InvalidArgument {
		t.Fatalf("status = %v, %v", st, ok)
	}
	reason, text := extractReason(st.Message())
	if reason != reasonKeyRequired || text != "key is required" {
		t.Fatalf("extractReason = (%q, %q)", reason, text)
	}
	reason, text = extractReason("plain message: with colon")
	if reason != "" || text != "plain message: with colon" {
		t.Fatalf("extractReason(unknown) = (%q, %q)", reason, text)
	}
	err = statusError(codes.Internal, "", "boom")
	st, _ = status.FromError(err)
	if st.Message() != "boom" {
		t.Fatalf("empty reason message = %q", st.Message())
	}

	clientErr := peerClientError("set", "127.0.0.1:2", "g", "k", errors.New("pool closed"))
	if !errors.Is(clientErr, ErrPeerUnavailable) {
		t.Fatalf("peerClientError does not wrap ErrPeerUnavailable: %v", clientErr)
	}
}
