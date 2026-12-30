package reachcache

// ByteView is an immutable view over a byte value stored in a cache group.
//
// A ByteView never exposes its internal slice: construction copies the input,
// ByteSlice returns a copy, and String returns an independent string. It is
// safe to share a ByteView value across goroutines.
type ByteView struct {
	b []byte
}

// NewByteView returns a ByteView that owns a copy of b.
func NewByteView(b []byte) ByteView {
	return ByteView{b: cloneBytes(b)}
}

// newByteViewOwned wraps a slice whose backing array is owned exclusively by
// the ByteView (for example a freshly unmarshaled RPC response).
func newByteViewOwned(b []byte) ByteView {
	return ByteView{b: b}
}

// Len returns the number of bytes in the view.
func (v ByteView) Len() int {
	return len(v.b)
}

// ByteSlice returns a copy of the underlying bytes.
func (v ByteView) ByteSlice() []byte {
	return cloneBytes(v.b)
}

// String returns the value as an independent string.
func (v ByteView) String() string {
	return string(v.b)
}

// internalBytes exposes the immutable backing slice to package internals
// (serialization, tests). Callers must not modify the returned slice.
func (v ByteView) internalBytes() []byte {
	return v.b
}

func cloneBytes(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	c := make([]byte, len(b))
	copy(c, b)
	return c
}
