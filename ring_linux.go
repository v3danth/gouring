// Package gouring sends to many sockets with one system call, using Linux
// io_uring. Queue a send per socket with Send, hand them all to the kernel
// with Submit, and read back how each went with Reap. Fanning out to
// thousands of sockets otherwise costs one write system call per socket.
//
// It does one thing: non-blocking socket sends. A full socket answers at
// once with EAGAIN or a short count instead of holding the batch. It needs
// Linux 5.11 or newer; elsewhere New returns ErrUnsupported or ErrOldKernel
// so callers can fall back to plain writes.
//
// A Ring is not safe for concurrent use: one goroutine owns it.
package gouring

import (
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// From the kernel's include/uapi/linux/io_uring.h.
const (
	offSQRing = 0
	offCQRing = 0x8000000
	offSQEs   = 0x10000000

	featSingleMMap = 1 << 0
	featExtArg     = 1 << 8 // Linux 5.11: waits can time out
	enterGetEvents = 1 << 0
	enterExtArg    = 1 << 3
	opSend         = 26

	sqeSize = 64
	cqeSize = 16
)

type sqRingOffsets struct {
	head, tail, ringMask, ringEntries, flags, dropped, array, resv1 uint32
	userAddr                                                        uint64
}

type cqRingOffsets struct {
	head, tail, ringMask, ringEntries, overflow, cqes, flags, resv1 uint32
	userAddr                                                        uint64
}

type params struct {
	sqEntries, cqEntries, flags, sqThreadCPU, sqThreadIdle, features, wqFD uint32
	resv                                                                   [3]uint32
	sqOff                                                                  sqRingOffsets
	cqOff                                                                  cqRingOffsets
}

// sqe is one submission queue entry, laid out as struct io_uring_sqe.
type sqe struct {
	opcode      uint8
	flags       uint8
	ioprio      uint16
	fd          int32
	off         uint64
	addr        uint64
	len         uint32
	opFlags     uint32
	userData    uint64
	bufIndex    uint16
	personality uint16
	spliceFDIn  int32
	addr3       uint64
	pad         uint64
}

// getEventsArg is struct io_uring_getevents_arg: with enterExtArg, the
// wait in io_uring_enter ends at ts.
type getEventsArg struct {
	sigmask   uint64
	sigmaskSz uint32
	minWait   uint32
	ts        uint64 // *unix.Timespec
}

// cqe is one completion, laid out as struct io_uring_cqe.
type cqe struct {
	userData uint64
	res      int32
	flags    uint32
}

// The kernel reads these structs from shared memory, so a field in the
// wrong place corrupts sends silently. These fail the build instead.
var (
	_ [sqeSize]byte = [unsafe.Sizeof(sqe{})]byte{}
	_ [cqeSize]byte = [unsafe.Sizeof(cqe{})]byte{}
	_ [120]byte     = [unsafe.Sizeof(params{})]byte{}
	_ [24]byte      = [unsafe.Sizeof(getEventsArg{})]byte{}
)

// ErrOldKernel means the kernel lacks timed waits (Linux 5.11). Older
// kernels may also park a MSG_DONTWAIT send on a poll instead of failing it
// at once, and a Submit waiting for it could then hang, so New refuses them.
var ErrOldKernel = errors.New("gouring: kernel too old (needs Linux 5.11+)")

// ErrTimeout means sends were still unfinished when Submit gave up waiting.
// The ring may still hold work that refers to the caller's buffers, so the
// ring must be closed, not reused.
var ErrTimeout = errors.New("gouring: sends did not finish in time")

// waitLimit bounds one Submit. MSG_DONTWAIT sends finish inside the call,
// so reaching it means something is wrong, never a slow client.
const waitLimit = time.Second

// Ring is one io_uring instance with its shared queues mapped.
type Ring struct {
	fd int

	sqMem, cqMem, sqeMem []byte
	sqHead, sqTail       *uint32
	sqMask               uint32
	sqArray              unsafe.Pointer
	sqes                 unsafe.Pointer
	cqHead, cqTail       *uint32
	cqMask               uint32
	cqes                 unsafe.Pointer

	queued uint32 // entries written but not yet submitted
	// pinned keeps each queued buffer reachable until its completion is
	// read: the kernel reads it after Send returns.
	pinned map[uint64][]byte
}

// ErrFull means the submission queue has no free entry: Submit first.
var ErrFull = errors.New("gouring: submission queue full")

// New sets up a ring with room for entries sends at a time.
func New(entries uint32) (*Ring, error) {
	var p params
	fd, _, errno := unix.Syscall(unix.SYS_IO_URING_SETUP, uintptr(entries), uintptr(unsafe.Pointer(&p)), 0)
	if errno != 0 {
		return nil, fmt.Errorf("io_uring_setup: %w", errno)
	}
	r := &Ring{fd: int(fd), pinned: make(map[uint64][]byte, p.sqEntries)}
	if p.features&featExtArg == 0 {
		r.Close()
		return nil, ErrOldKernel
	}
	if err := r.mapQueues(&p); err != nil {
		r.Close()
		return nil, err
	}
	return r, nil
}

func (r *Ring) mapQueues(p *params) error {
	sqSize := int(p.sqOff.array + p.sqEntries*4)
	cqSize := int(p.cqOff.cqes + p.cqEntries*cqeSize)
	if p.features&featSingleMMap != 0 {
		sqSize = max(sqSize, cqSize)
		cqSize = sqSize
	}
	var err error
	if r.sqMem, err = mmap(r.fd, offSQRing, sqSize); err != nil {
		return err
	}
	r.cqMem = r.sqMem
	if p.features&featSingleMMap == 0 {
		if r.cqMem, err = mmap(r.fd, offCQRing, cqSize); err != nil {
			return err
		}
	}
	if r.sqeMem, err = mmap(r.fd, offSQEs, int(p.sqEntries)*sqeSize); err != nil {
		return err
	}
	sq, cq := unsafe.Pointer(&r.sqMem[0]), unsafe.Pointer(&r.cqMem[0])
	r.sqHead = (*uint32)(unsafe.Add(sq, p.sqOff.head))
	r.sqTail = (*uint32)(unsafe.Add(sq, p.sqOff.tail))
	r.sqMask = *(*uint32)(unsafe.Add(sq, p.sqOff.ringMask))
	r.sqArray = unsafe.Add(sq, p.sqOff.array)
	r.sqes = unsafe.Pointer(&r.sqeMem[0])
	r.cqHead = (*uint32)(unsafe.Add(cq, p.cqOff.head))
	r.cqTail = (*uint32)(unsafe.Add(cq, p.cqOff.tail))
	r.cqMask = *(*uint32)(unsafe.Add(cq, p.cqOff.ringMask))
	r.cqes = unsafe.Add(cq, p.cqOff.cqes)
	// Slot i always holds entry i, as liburing sets it up (setup.c), so
	// sends never touch the array.
	for i := range p.sqEntries {
		*(*uint32)(unsafe.Add(r.sqArray, uintptr(i)*4)) = i
	}
	return nil
}

func mmap(fd int, offset int64, size int) ([]byte, error) {
	mem, err := unix.Mmap(fd, offset, size, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED|unix.MAP_POPULATE)
	if err != nil {
		return nil, fmt.Errorf("mmap io_uring queue: %w", err)
	}
	return mem, nil
}

// Send queues a send of buf on socket fd, tagged so its result can be
// matched. It never blocks. MSG_DONTWAIT is load-bearing: io_uring then
// marks the request REQ_F_NOWAIT, so a full socket completes at once with
// -EAGAIN (or a short count). Without it the kernel parks the request on a
// poll and retries later, and Submit, which waits for every completion,
// would hang the whole pass on one slow reader.
func (r *Ring) Send(fd int, buf []byte, tag uint64) error {
	head := atomic.LoadUint32(r.sqHead)
	tail := *r.sqTail + r.queued
	if tail-head > r.sqMask {
		return ErrFull
	}
	i := tail & r.sqMask
	e := (*sqe)(unsafe.Add(r.sqes, uintptr(i)*sqeSize))
	*e = sqe{opcode: opSend, fd: int32(fd), len: uint32(len(buf)), opFlags: unix.MSG_DONTWAIT | unix.MSG_NOSIGNAL, userData: tag}
	if len(buf) > 0 {
		e.addr = uint64(uintptr(unsafe.Pointer(&buf[0])))
	}
	r.pinned[tag] = buf
	r.queued++
	return nil
}

// Submit hands every queued send to the kernel and waits until wait of
// them have finished, usually in one system call. As in liburing
// (__io_uring_flush_sq), each try offers tail - head: every entry the
// kernel has not consumed yet. The kernel may take fewer (EBUSY while
// completions back up, EAGAIN when short of memory, EINTR on a signal);
// the call repeats until none is left, so no entry stays behind to run
// later against reused memory. done gets completions reaped to make room.
//
// Any error is final: entries or sends may still be in the kernel and refer
// to the caller's buffers, so the caller must Close the ring and must not
// reuse those buffers for anything the ring could still send.
func (r *Ring) Submit(wait uint32, done func(tag uint64, res int32)) error {
	tail := *r.sqTail + r.queued
	atomic.StoreUint32(r.sqTail, tail) // store-release: entries before tail
	r.queued = 0
	deadline := time.Now().Add(waitLimit)
	reaped, busy := uint32(0), 0
	for {
		left := tail - atomic.LoadUint32(r.sqHead)
		// The kernel's min_complete counts every completion in the queue,
		// reaped or not, so it gets wait - reaped; the loop is done once
		// that many are there.
		need := uint32(0)
		if wait > reaped {
			need = wait - reaped
		}
		if left == 0 && need <= r.ready() {
			return nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return ErrTimeout
		}
		errno := r.enter(left, need, remaining)
		switch errno {
		case 0, syscall.EINTR, syscall.ETIME:
		case syscall.EBUSY, syscall.EAGAIN:
			n := uint32(r.Reap(done))
			reaped += n
			if n == 0 {
				if busy++; busy > 3 {
					time.Sleep(time.Millisecond) // the kernel is short of memory: back off
				}
			}
		default:
			return fmt.Errorf("io_uring_enter: %w", errno)
		}
	}
}

// ready is how many completions wait to be reaped.
func (r *Ring) ready() uint32 {
	return atomic.LoadUint32(r.cqTail) - *r.cqHead
}

// enter is one io_uring_enter: submit up to submit entries and wait for
// need completions, at most timeout.
func (r *Ring) enter(submit, need uint32, timeout time.Duration) syscall.Errno {
	ts := unix.NsecToTimespec(int64(timeout))
	arg := getEventsArg{ts: uint64(uintptr(unsafe.Pointer(&ts)))}
	_, _, errno := unix.Syscall6(unix.SYS_IO_URING_ENTER, uintptr(r.fd), uintptr(submit), uintptr(need),
		enterGetEvents|enterExtArg, uintptr(unsafe.Pointer(&arg)), unsafe.Sizeof(arg))
	runtime.KeepAlive(&ts)
	return errno
}

// Reap reports every finished send: res is bytes sent, or a negative errno.
func (r *Ring) Reap(done func(tag uint64, res int32)) int {
	head := *r.cqHead
	tail := atomic.LoadUint32(r.cqTail)
	n := 0
	for ; head != tail; head++ {
		c := (*cqe)(unsafe.Add(r.cqes, uintptr(head&r.cqMask)*cqeSize))
		delete(r.pinned, c.userData)
		done(c.userData, c.res)
		n++
	}
	atomic.StoreUint32(r.cqHead, head) // frees the slots for the kernel
	return n
}

// Close unmaps the queues and closes the ring.
func (r *Ring) Close() error {
	unmap := func(m []byte) {
		if m != nil {
			_ = unix.Munmap(m)
		}
	}
	unmap(r.sqeMem)
	if r.cqMem != nil && (r.sqMem == nil || &r.cqMem[0] != &r.sqMem[0]) {
		unmap(r.cqMem) // a separate mapping only on kernels without single mmap
	}
	unmap(r.sqMem)
	return unix.Close(r.fd)
}
