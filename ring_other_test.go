//go:build !linux

package gouring

import (
	"errors"
	"testing"
)

// TestNewOutsideLinux checks callers get a clear error to fall back on.
func TestNewOutsideLinux(t *testing.T) {
	if _, err := New(8); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("New = %v, want ErrUnsupported", err)
	}
}
