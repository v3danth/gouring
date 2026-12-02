//go:build !linux

package gouring

import "errors"

// ErrFull means the submission queue has no free entry: Submit first.
var ErrFull = errors.New("gouring: submission queue full")

// ErrOldKernel and ErrTimeout exist on Linux only in practice; they are
// declared here so callers compile everywhere.
var (
	ErrOldKernel = errors.New("gouring: kernel too old (needs Linux 5.11+)")
	ErrTimeout   = errors.New("gouring: sends did not finish in time")
)

// ErrUnsupported is New's answer outside Linux, where io_uring does not
// exist; callers fall back to plain writes.
var ErrUnsupported = errors.New("gouring: io_uring needs Linux")

// Ring is unusable outside Linux; New always fails.
type Ring struct{}

func New(uint32) (*Ring, error)                        { return nil, ErrUnsupported }
func (*Ring) Send(int, []byte, uint64) error           { return ErrUnsupported }
func (*Ring) Submit(uint32, func(uint64, int32)) error { return ErrUnsupported }
func (*Ring) Reap(func(tag uint64, res int32)) int     { return 0 }
func (*Ring) Close() error                             { return nil }
