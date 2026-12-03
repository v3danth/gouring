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
	"fmt"
	"math"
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

	setupClamp     = 1 << 4  // Linux 5.6: too many entries is capped, not refused
	setupSubmitAll = 1 << 7  // Linux 5.18: one bad entry does not stop the rest
	setupNoSQArray = 1 << 16 // Linux 6.6: entries are taken in order, with no index array

	featSingleMMap = 1 << 0
	featExtArg     = 1 << 8 // Linux 5.11: waits can time out
	enterGetEvents = 1 << 0
	enterExtArg    = 1 << 3
	opSend         = 26
	sqeFixedFile   = 1 << 0 // the entry's fd is an index into registered files

	registerFiles       = 2
	registerFilesUpdate = 6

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

// rsrcUpdate is struct io_uring_rsrc_update, for IORING_REGISTER_FILES_UPDATE.
type rsrcUpdate struct {
	offset uint32
	resv   uint32
	data   uint64 // *int32: the descriptors to place from offset on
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
	_ [16]byte      = [unsafe.Sizeof(rsrcUpdate{})]byte{}
)

// waitLimit bounds one Submit. MSG_DONTWAIT sends finish inside the call,
// so reaching it means something is wrong, never a slow client.
const waitLimit = time.Second

// Ring is one io_uring instance with its shared queues mapped.
type Ring struct {
	fd int

	sqMem, cqMem, sqeMem []byte
	sqHead, sqTail       *uint32
	sqMask               uint32
	sqes                 unsafe.Pointer
	cqHead, cqTail       *uint32
	cqMask               uint32
	cqes                 unsafe.Pointer

	queued uint32 // entries written but not yet submitted

	// slots holds one entry per send the ring can have in flight, and the
	// kernel's user_data is a slot's index, not the caller's tag. The slot
	// keeps the tag, and keeps the buffer reachable until its completion
	// is read: the kernel reads it after Send returns. Indexing by slot
	// rather than by tag lets two sends share a tag without one completion
	// unpinning the other's buffer, and costs no map work per send.
	slots []slot
	free  []uint32 // indexes of unused slots, used as a stack

	// The wait timeout lives here rather than on the stack: the kernel
	// reads it through a pointer stored in arg, which the Go compiler does
	// not see as a pointer, and the Ring's heap memory never moves.
	ts  unix.Timespec
	arg getEventsArg
	// The same for SetSocket's arguments to the kernel.
	upFD int32
	up   rsrcUpdate
}

type slot struct {
	tag uint64
	buf []byte
}

// New sets up a ring with room for entries sends at a time.
// Asking for more than the kernel allows (32,768 on most kernels) gets
// the most it allows.
func New(entries uint32) (*Ring, error) {
	fd, p, err := setup(entries)
	if err != nil {
		return nil, err
	}
	r := &Ring{fd: fd}
	if p.features&featExtArg == 0 {
		_ = r.Close() // the old kernel is the error worth reporting
		return nil, ErrOldKernel
	}
	if err := r.mapQueues(&p); err != nil {
		_ = r.Close()
		return nil, err
	}
	// The completion queue is twice the submission queue, so a full set of
	// slots never overflows it.
	r.slots = make([]slot, p.cqEntries)
	r.free = make([]uint32, p.cqEntries)
	for i := range r.free {
		r.free[i] = uint32(len(r.free) - 1 - i) // hand out slot 0 first
	}
	r.arg.ts = uint64(uintptr(unsafe.Pointer(&r.ts)))
	return r, nil
}

// setupFlags are the flag sets setup tries, newest kernel first.
var setupFlags = []uint32{
	setupClamp | setupSubmitAll | setupNoSQArray, // 6.6
	setupClamp | setupSubmitAll,                  // 5.18
	setupClamp,
}

// setup creates the ring with the most helpful flags this kernel accepts,
// newest first, falling back on EINVAL, the answer to an unknown flag.
// liburing asks for NO_SQARRAY by default (io_uring_queue_init_try_nosqarr):
// the kernel then reads entries in queue order and skips one indirection
// per send.
//
// Flags that tie the ring to one thread (SINGLE_ISSUER, DEFER_TASKRUN, a
// registered ring descriptor) and COOP_TASKRUN, which can leave work for a
// thread that is asleep, are left out on purpose: the Go scheduler moves a
// goroutine between threads at will.
func setup(entries uint32) (int, params, error) {
	var errno syscall.Errno
	for _, flags := range setupFlags {
		p := params{flags: flags}
		var fd uintptr
		fd, _, errno = unix.Syscall(unix.SYS_IO_URING_SETUP, uintptr(entries), uintptr(unsafe.Pointer(&p)), 0)
		if errno == 0 {
			return int(fd), p, nil
		}
		if errno != syscall.EINVAL {
			break
		}
	}
	return -1, params{}, setupError(errno)
}

// setupError reports a failed io_uring_setup. The errnos that mean
// io_uring is blocked rather than misused wrap ErrUnsupported, so callers
// fall back the same way on any system: ENOSYS from a sandbox or a kernel
// built without io_uring, EPERM from seccomp (Docker's default profile)
// or from kernel.io_uring_disabled, EACCES from security modules.
func setupError(errno syscall.Errno) error {
	switch errno {
	case syscall.ENOSYS, syscall.EPERM, syscall.EACCES:
		return fmt.Errorf("%w: io_uring_setup: %w", ErrUnsupported, errno)
	}
	return fmt.Errorf("io_uring_setup: %w", errno)
}

func (r *Ring) mapQueues(p *params) error {
	sqSize := 0 // with NO_SQARRAY the rings are sized by the completion queue
	if p.flags&setupNoSQArray == 0 {
		sqSize = int(p.sqOff.array + p.sqEntries*4)
	}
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
	r.sqes = unsafe.Pointer(&r.sqeMem[0])
	r.cqHead = (*uint32)(unsafe.Add(cq, p.cqOff.head))
	r.cqTail = (*uint32)(unsafe.Add(cq, p.cqOff.tail))
	r.cqMask = *(*uint32)(unsafe.Add(cq, p.cqOff.ringMask))
	r.cqes = unsafe.Add(cq, p.cqOff.cqes)
	// Without NO_SQARRAY, slot i always holds entry i, as liburing sets
	// it up (setup.c), so sends never touch the array.
	if p.flags&setupNoSQArray == 0 {
		array := unsafe.Add(sq, p.sqOff.array)
		for i := range p.sqEntries {
			*(*uint32)(unsafe.Add(array, uintptr(i)*4)) = i
		}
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
//
// Tags need not be unique. Send returns ErrFull when the submission queue
// is full, or when as many sends as the completion queue holds are still
// unreaped: Submit, then Reap.
func (r *Ring) Send(fd int, buf []byte, tag uint64) error {
	return r.queue(int32(fd), 0, buf, tag)
}

// SendRegistered is Send to the socket placed at index by SetSocket. The
// kernel already holds that socket, so it skips looking the descriptor up
// and counting a reference to it on every send.
func (r *Ring) SendRegistered(index uint32, buf []byte, tag uint64) error {
	return r.queue(int32(index), sqeFixedFile, buf, tag)
}

func (r *Ring) queue(fd int32, flags uint8, buf []byte, tag uint64) error {
	head := atomic.LoadUint32(r.sqHead)
	tail := *r.sqTail + r.queued
	if tail-head > r.sqMask || len(r.free) == 0 {
		return ErrFull
	}
	s := r.free[len(r.free)-1]
	r.free = r.free[:len(r.free)-1]
	r.slots[s] = slot{tag: tag, buf: buf}
	e := (*sqe)(unsafe.Add(r.sqes, uintptr(tail&r.sqMask)*sqeSize))
	// The length field is 32 bits; a larger buffer goes out as a short
	// send, as the kernel would cap it anyway.
	n := min(len(buf), math.MaxInt32)
	*e = sqe{opcode: opSend, flags: flags, fd: fd, len: uint32(n), opFlags: unix.MSG_DONTWAIT | unix.MSG_NOSIGNAL, userData: uint64(s)}
	if n > 0 {
		e.addr = uint64(uintptr(unsafe.Pointer(&buf[0])))
	}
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
	var deadline time.Time
	reaped, busy, tried := uint32(0), 0, false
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
		var errno syscall.Errno
		if need == 0 && !tried {
			// Nothing to wait for: submit only, with no wait arguments
			// for the kernel to copy in, as liburing's io_uring_submit.
			errno = r.enter(left, 0, 0)
		} else {
			if deadline.IsZero() {
				deadline = time.Now().Add(waitLimit)
			}
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return ErrTimeout
			}
			errno = r.enter(left, need, remaining)
		}
		tried = true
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
// need completions, at most timeout. A zero timeout only submits.
func (r *Ring) enter(submit, need uint32, timeout time.Duration) syscall.Errno {
	if timeout == 0 {
		_, _, errno := unix.Syscall6(unix.SYS_IO_URING_ENTER, uintptr(r.fd), uintptr(submit), 0, 0, 0, 0)
		return errno
	}
	r.ts = unix.NsecToTimespec(int64(timeout))
	_, _, errno := unix.Syscall6(unix.SYS_IO_URING_ENTER, uintptr(r.fd), uintptr(submit), uintptr(need),
		enterGetEvents|enterExtArg, uintptr(unsafe.Pointer(&r.arg)), unsafe.Sizeof(r.arg))
	return errno
}

// RegisterSockets gives the ring n empty places to hold sockets for
// SendRegistered. It is done once per ring; n may not exceed the process's
// open-file limit.
func (r *Ring) RegisterSockets(n uint32) error {
	if n == 0 {
		return fmt.Errorf("gouring: RegisterSockets(0)")
	}
	fds := make([]int32, n)
	for i := range fds {
		fds[i] = -1 // empty, as liburing's io_uring_register_files_sparse
	}
	return r.register(registerFiles, unsafe.Pointer(&fds[0]), n)
}

// SetSocket places socket fd at index, or empties the place when fd is -1.
// The ring holds its own reference: closing fd does not close the socket
// until the place is emptied or the ring closed.
//
// It returns ErrQueued while sends are queued and not yet submitted: the
// kernel looks a place up when a send is submitted, not when it is queued,
// so changing the place then would redirect those sends. Submit first.
func (r *Ring) SetSocket(index uint32, fd int) error {
	if r.queued > 0 {
		return ErrQueued
	}
	r.upFD = int32(fd)
	r.up = rsrcUpdate{offset: index, data: uint64(uintptr(unsafe.Pointer(&r.upFD)))}
	return r.register(registerFilesUpdate, unsafe.Pointer(&r.up), 1)
}

// register is io_uring_register, retried when a signal interrupts it.
func (r *Ring) register(op uint32, arg unsafe.Pointer, n uint32) error {
	for {
		_, _, errno := unix.Syscall6(unix.SYS_IO_URING_REGISTER, uintptr(r.fd), uintptr(op), uintptr(arg), uintptr(n), 0, 0)
		switch errno {
		case 0:
			return nil
		case syscall.EINTR:
			continue
		default:
			return fmt.Errorf("io_uring_register: %w", errno)
		}
	}
}

// Reap reports every finished send: res is bytes sent, or a negative errno.
// Each completion is consumed before done sees it, so a done that panics
// leaves the ring consistent.
func (r *Ring) Reap(done func(tag uint64, res int32)) int {
	head := *r.cqHead
	tail := atomic.LoadUint32(r.cqTail)
	n := 0
	for ; head != tail; n++ {
		c := (*cqe)(unsafe.Add(r.cqes, uintptr(head&r.cqMask)*cqeSize))
		i, res := uint32(c.userData), c.res
		head++
		atomic.StoreUint32(r.cqHead, head) // frees the entry for the kernel
		tag := r.slots[i].tag
		r.slots[i] = slot{}
		r.free = append(r.free, i)
		done(tag, res)
	}
	return n
}

// Close unmaps the queues and closes the ring. Closing twice is harmless.
func (r *Ring) Close() error {
	if r.fd < 0 {
		return nil
	}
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
	r.sqMem, r.cqMem, r.sqeMem = nil, nil, nil
	fd := r.fd
	r.fd = -1
	return unix.Close(fd)
}
