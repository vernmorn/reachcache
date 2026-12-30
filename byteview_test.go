package reachcache

import (
	"reflect"
	"testing"

	"github.com/vernmorn/reachcache/store"
)

func TestByteViewImmutability(t *testing.T) {
	var _ store.Value = ByteView{}

	src := []byte("hello")
	v := NewByteView(src)
	src[0] = 'H'
	if v.String() != "hello" {
		t.Fatalf("NewByteView did not copy input: %q", v.String())
	}
	if v.Len() != 5 {
		t.Fatalf("Len = %d, want 5", v.Len())
	}

	got := v.ByteSlice()
	got[0] = 'X'
	if v.String() != "hello" {
		t.Fatalf("ByteSlice exposed internal storage: %q", v.String())
	}
	if string(got) != "Xello" {
		t.Fatalf("ByteSlice returned unexpected content: %q", got)
	}

	var zero ByteView
	if zero.Len() != 0 || zero.String() != "" || len(zero.ByteSlice()) != 0 {
		t.Fatalf("zero ByteView not empty: len=%d str=%q", zero.Len(), zero.String())
	}
	empty := NewByteView(nil)
	if empty.Len() != 0 || empty.String() != "" {
		t.Fatal("NewByteView(nil) should be empty")
	}

	if _, ok := reflect.TypeOf(ByteView{}).MethodByName("Bytes"); ok {
		t.Fatal("ByteView must not expose a Bytes method")
	}
}
