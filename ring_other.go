//go:build !linux

package gouring

// Ring is unusable outside Linux; New always fails.
type Ring struct{}

func New(uint32) (*Ring, error)                        { return nil, ErrUnsupported }
func (*Ring) Send(int, []byte, uint64) error           { return ErrUnsupported }
func (*Ring) Submit(uint32, func(uint64, int32)) error { return ErrUnsupported }
func (*Ring) Reap(func(tag uint64, res int32)) int     { return 0 }
func (*Ring) Close() error                             { return nil }

func (*Ring) SendRegistered(uint32, []byte, uint64) error { return ErrUnsupported }
func (*Ring) RegisterSockets(uint32) error                { return ErrUnsupported }
func (*Ring) SetSocket(uint32, int) error                 { return ErrUnsupported }
