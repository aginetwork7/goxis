package axvdo

import (
	"bytes"
	"errors"
	"testing"
	"unsafe"

	"golang.org/x/sys/unix"
)

// stubBufferCalls saves the libvdo seams used by BytesMappedCopy and
// getVideoFrameWithRetry and restores them when the test ends. Every seam
// defaults to failing the test, so a path the test did not expect to reach
// cannot silently fall through to a real libvdo call on a stand-in object.
func stubBufferCalls(t *testing.T) {
	t.Helper()
	getBuf, unref, frame, copyBytes, header, newFrame := streamGetBuffer, streamBufferUnref, bufferFrame, frameBytesCopy, frameHeaderSize, newVideoFrame
	size, memmap, unmap := frameSize, frameMemmap, frameUnmap
	fd, poll := streamFd, pollSyscall
	t.Cleanup(func() {
		streamFd, pollSyscall = fd, poll
		streamGetBuffer, streamBufferUnref, bufferFrame, frameBytesCopy, frameHeaderSize, newVideoFrame = getBuf, unref, frame, copyBytes, header, newFrame
		frameSize, frameMemmap, frameUnmap = size, memmap, unmap
	})
	newVideoFrame = func(*VdoFrame, []byte, int) *VideoFrame {
		t.Fatal("unexpected NewVideoFrame call")
		return nil
	}
	streamGetBuffer = func(*VdoStream) (*VdoBuffer, error) {
		t.Fatal("unexpected GetBuffer call")
		return nil, nil
	}
	streamBufferUnref = func(*VdoStream, *VdoBuffer) error {
		t.Fatal("unexpected BufferUnref call")
		return nil
	}
	bufferFrame = func(*VdoBuffer) (*VdoFrame, error) {
		t.Fatal("unexpected GetFrame call")
		return nil, nil
	}
	frameBytesCopy = func(*VdoFrame) ([]byte, error) {
		t.Fatal("unexpected BytesMappedCopy call")
		return nil, nil
	}
	frameSize = func(*VdoFrame) uint {
		t.Fatal("unexpected GetSize call")
		return 0
	}
	frameMemmap = func(*VdoFrame) unsafe.Pointer {
		t.Fatal("unexpected Memmap call")
		return nil
	}
	frameUnmap = func(*VdoFrame) { t.Fatal("unexpected Unmap call") }
	frameHeaderSize = func(*VdoFrame) int {
		t.Fatal("unexpected GetHeaderSize call")
		return 0
	}
	streamFd = func(*VdoStream) (int, error) {
		t.Fatal("unexpected GetFd call")
		return 0, nil
	}
	pollSyscall = func([]unix.PollFd, int) (int, error) {
		t.Fatal("unexpected poll call")
		return 0, nil
	}
}

// stubReadableFd makes the poll GetVideoFrame runs before each GetBuffer retry
// report the fd readable, and counts the polls.
func stubReadableFd(t *testing.T) *int {
	t.Helper()
	polls := 0
	streamFd = func(*VdoStream) (int, error) { return 7, nil }
	pollSyscall = func(fds []unix.PollFd, _ int) (int, error) {
		polls++
		fds[0].Revents = unix.POLLIN
		return 1, nil
	}
	return &polls
}

// standInFrame returns a VdoFrame whose Ptr is non-nil but points at Go
// memory, so BytesMappedCopy gets past its nil check. It must only be used with
// the frame seams stubbed: libvdo would dereference it.
func standInFrame() *VdoFrame {
	f := &VdoFrame{}
	backing := new(byte)
	*(*unsafe.Pointer)(unsafe.Pointer(&f.Ptr)) = unsafe.Pointer(backing)
	return f
}

func TestBytesMappedCopyRejectsANilFrame(t *testing.T) {
	stubBufferCalls(t)
	if _, err := (&VdoFrame{}).BytesMappedCopy(); err == nil {
		t.Fatal("BytesMappedCopy on a nil frame returned no error")
	}
}

func TestBytesMappedCopyReportsANullMapping(t *testing.T) {
	stubBufferCalls(t)
	frameSize = func(*VdoFrame) uint { return 16 }
	frameMemmap = func(*VdoFrame) unsafe.Pointer { return nil }
	// frameUnmap keeps its failing default: nothing was mapped, so nothing may
	// be unmapped.
	if _, err := standInFrame().BytesMappedCopy(); err == nil {
		t.Fatal("BytesMappedCopy returned no error for a null mapping")
	}
}

// TestBytesMappedCopyCopiesThePayloadAndUnmaps pins the two promises of the
// doc comment: the copy is GetSize() bytes, not the capacity behind it, and the
// frame is unmapped before the copy is handed out.
func TestBytesMappedCopyCopiesThePayloadAndUnmaps(t *testing.T) {
	stubBufferCalls(t)
	mapped := []byte("payload-and-trailing-capacity")
	const size = len("payload")
	unmaps := 0
	frameSize = func(*VdoFrame) uint { return uint(size) }
	frameMemmap = func(*VdoFrame) unsafe.Pointer { return unsafe.Pointer(&mapped[0]) }
	frameUnmap = func(*VdoFrame) { unmaps++ }

	got, err := standInFrame().BytesMappedCopy()
	if err != nil {
		t.Fatalf("BytesMappedCopy: %v", err)
	}
	if !bytes.Equal(got, mapped[:size]) {
		t.Fatalf("copy = %q, want %q", got, mapped[:size])
	}
	if unmaps != 1 {
		t.Fatalf("Unmap calls = %d, want 1", unmaps)
	}
	// A copy, not a view: changing the mapping afterwards must not show up.
	mapped[0] = 'X'
	if got[0] != 'p' {
		t.Fatal("the result aliases the mapped memory instead of copying it")
	}
}

// TestGetVideoFrameReleasesTheBufferOnEveryFailure pins the buffer-leak fix in
// getVideoFrameWithRetry: once GetBuffer has handed out a buffer, every return
// path gives it back. Before the fix the BufferUnref was registered after the
// error returns, so a failing GetFrame or memmap kept the buffer out of VDO's
// pool and the stream stalled once the pool was empty.
func TestGetVideoFrameReleasesTheBufferOnEveryFailure(t *testing.T) {
	cases := map[string]func(){
		"GetFrame fails": func() {
			bufferFrame = func(*VdoBuffer) (*VdoFrame, error) { return nil, errors.New("vdo_buffer_get_frame failed") }
		},
		"reading the payload fails": func() {
			bufferFrame = func(*VdoBuffer) (*VdoFrame, error) { return &VdoFrame{}, nil }
			frameBytesCopy = func(*VdoFrame) ([]byte, error) { return nil, errors.New("vdo_frame_memmap returned null pointer") }
		},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			stubBufferCalls(t)
			buf := &VdoBuffer{}
			streamGetBuffer = func(*VdoStream) (*VdoBuffer, error) { return buf, nil }
			var released []*VdoBuffer
			streamBufferUnref = func(_ *VdoStream, b *VdoBuffer) error {
				released = append(released, b)
				return nil
			}
			setup()

			frame := GetVideoFrame(&VdoStream{})
			if frame.Error == nil {
				t.Fatal("frame.Error = nil, want the failure")
			}
			if frame.ErrorExpected {
				t.Fatal("frame.ErrorExpected = true, want false")
			}
			if len(released) != 1 || released[0] != buf {
				t.Fatalf("released buffers = %v, want exactly the one GetBuffer returned", released)
			}
		})
	}
}

// TestGetVideoFrameDoesNotReleaseWithoutABuffer pins the other side: when
// GetBuffer fails there is nothing to give back, and an expected error is
// handed to the caller unchanged instead of being retried.
func TestGetVideoFrameDoesNotReleaseWithoutABuffer(t *testing.T) {
	stubBufferCalls(t)
	calls := 0
	streamGetBuffer = func(*VdoStream) (*VdoBuffer, error) {
		calls++
		return nil, &VdoError{Code: VdoErrorCodeInterfaceDown, Expected: true}
	}

	frame := GetVideoFrame(&VdoStream{})
	if !frame.ErrorExpected {
		t.Fatalf("frame = %+v, want an expected error", frame)
	}
	if calls != 1 {
		t.Fatalf("GetBuffer calls = %d, want 1 (an expected error is not retried)", calls)
	}
}

func TestGetVideoFrameRetriesAnUnexpectedGetBufferError(t *testing.T) {
	stubBufferCalls(t)
	polls := stubReadableFd(t)
	calls := 0
	streamGetBuffer = func(*VdoStream) (*VdoBuffer, error) {
		calls++
		return nil, &VdoError{Code: VdoErrorCodeIO}
	}

	frame := GetVideoFrame(&VdoStream{})
	if frame.Error == nil || frame.ErrorExpected {
		t.Fatalf("frame = %+v, want an unexpected error", frame)
	}
	if calls != maxGetFrameRetries+1 {
		t.Fatalf("GetBuffer calls = %d, want %d", calls, maxGetFrameRetries+1)
	}
	if *polls != maxGetFrameRetries {
		t.Fatalf("polls before a retry = %d, want %d (one per retry)", *polls, maxGetFrameRetries)
	}
}

// TestGetVideoFrameDoesNotRetryIntoAQuietStream pins the RBST-7 guard: after
// a failed GetBuffer the retry waits for the fd like pollLoop does. When no
// buffer becomes ready it must not call GetBuffer again - on the default
// blocking socket that call could hang in cgo for good - but hand the failure
// back so the caller's loop polls again with its watchdog, Restart() and Stop()
// still working. The failure keeps its class: NO_DATA stays the transient "no
// buffer right now", and any other error comes back as itself, unexpected, so
// the poll loop still counts it towards a rebuild instead of taking a broken
// stream for an idle one.
func TestGetVideoFrameDoesNotRetryIntoAQuietStream(t *testing.T) {
	for name, cause := range map[string]*VdoError{
		"unexpected error":  {Code: VdoErrorCodeIO, Message: "read failed"},
		"VDO_ERROR_NO_DATA": {Code: VdoErrorCodeNoData, Message: "no buffer"},
	} {
		t.Run(name, func(t *testing.T) {
			stubBufferCalls(t)
			calls := 0
			streamGetBuffer = func(*VdoStream) (*VdoBuffer, error) {
				calls++
				return nil, cause
			}
			streamFd = func(*VdoStream) (int, error) { return 7, nil }
			var timeouts []int
			pollSyscall = func(_ []unix.PollFd, timeoutMs int) (int, error) {
				timeouts = append(timeouts, timeoutMs)
				return 0, nil // timed out: nothing to read
			}

			frame := GetVideoFrame(&VdoStream{})
			if calls != 1 {
				t.Fatalf("GetBuffer calls = %d, want 1: no retry on a stream with nothing to read", calls)
			}
			if !errors.Is(frame.Error, cause) || frame.ErrorExpected {
				t.Fatalf("frame = %+v (error %v), want the GetBuffer error itself, not expected", frame, frame.Error)
			}
			if got, want := isNoDataError(frame.Error), cause.Code == VdoErrorCodeNoData; got != want {
				t.Fatalf("isNoDataError(frame.Error) = %t, want %t: the failure must keep its class", got, want)
			}
			if len(timeouts) != 1 || timeouts[0] != framePollTimeoutMs {
				t.Fatalf("poll timeouts = %v, want one poll of %dms", timeouts, framePollTimeoutMs)
			}
		})
	}
}

// TestGetVideoFrameReportsAnUnpollableFdOnRetry pins the other way out of the
// guard: when the fd cannot be polled, the GetBuffer failure is returned with
// that reason, unexpected, and GetBuffer is not called again.
func TestGetVideoFrameReportsAnUnpollableFdOnRetry(t *testing.T) {
	stubBufferCalls(t)
	cause := &VdoError{Code: VdoErrorCodeIO}
	calls := 0
	streamGetBuffer = func(*VdoStream) (*VdoBuffer, error) {
		calls++
		return nil, cause
	}
	streamFd = func(*VdoStream) (int, error) { return 7, nil }
	pollSyscall = func([]unix.PollFd, int) (int, error) { return 0, unix.EBADF }

	frame := GetVideoFrame(&VdoStream{})
	if calls != 1 {
		t.Fatalf("GetBuffer calls = %d, want 1", calls)
	}
	if !errors.Is(frame.Error, cause) || !errors.Is(frame.Error, unix.EBADF) || frame.ErrorExpected {
		t.Fatalf("frame = %+v, want the GetBuffer error and EBADF, not expected", frame)
	}
}

// TestGetVideoFrameReportsAnUnreadableFdOnRetry covers the first way out of
// the retry guard: when the stream fd cannot even be read, there is nothing to
// poll, so the GetBuffer failure is returned with that reason, unexpected, and
// GetBuffer is not called again.
func TestGetVideoFrameReportsAnUnreadableFdOnRetry(t *testing.T) {
	stubBufferCalls(t)
	cause := &VdoError{Code: VdoErrorCodeIO}
	fdErr := &VdoError{Code: VdoErrorCodeFailed, Message: "no fd"}
	calls := 0
	streamGetBuffer = func(*VdoStream) (*VdoBuffer, error) {
		calls++
		return nil, cause
	}
	streamFd = func(*VdoStream) (int, error) { return 0, fdErr }
	// pollSyscall keeps its failing default: without an fd there is nothing
	// to poll.

	frame := GetVideoFrame(&VdoStream{})
	if calls != 1 {
		t.Fatalf("GetBuffer calls = %d, want 1", calls)
	}
	if !errors.Is(frame.Error, cause) || !errors.Is(frame.Error, fdErr) || frame.ErrorExpected {
		t.Fatalf("frame = %+v (error %v), want the GetBuffer error and the fd error, not expected", frame, frame.Error)
	}
}

// TestBytesMappedCopyReportsAnEmptyFrame pins that an empty frame is reported
// as ErrEmptyFrame - something a caller can tell apart from a failure - and is
// never mapped.
func TestBytesMappedCopyReportsAnEmptyFrame(t *testing.T) {
	stubBufferCalls(t)
	frameSize = func(*VdoFrame) uint { return 0 }
	// frameMemmap and frameUnmap keep their failing defaults.
	if _, err := standInFrame().BytesMappedCopy(); !errors.Is(err, ErrEmptyFrame) {
		t.Fatalf("BytesMappedCopy on an empty frame = %v, want ErrEmptyFrame", err)
	}
}

// stubEmptyFrame makes GetVideoFrame find an empty frame in the buffer and
// returns how often NewVideoFrame was asked to build the result from it.
func stubEmptyFrame(t *testing.T) *int {
	t.Helper()
	bufferFrame = func(*VdoBuffer) (*VdoFrame, error) { return &VdoFrame{}, nil }
	frameBytesCopy = func(*VdoFrame) ([]byte, error) { return nil, ErrEmptyFrame }
	built := 0
	newVideoFrame = func(_ *VdoFrame, data []byte, headerSize int) *VideoFrame {
		built++
		if len(data) != 0 || headerSize != 0 {
			t.Fatalf("NewVideoFrame(data len %d, header %d), want an empty frame without header", len(data), headerSize)
		}
		// NewVideoFrame takes Size from the frame, and an empty frame reports 0.
		return &VideoFrame{Data: data, HeaderSize: headerSize}
	}
	return &built
}

// TestGetVideoFrameReturnsAnEmptyFrameAsAFrame pins the compatibility decision
// of 2026-12-28: an empty frame is a legitimate VDO output and GetVideoFrame
// hands it back as a normal frame - no Error, Size 0, no Data - as it did
// before the memmap change, instead of as an unexpected error that callers
// following the ErrorExpected convention would treat as a failure. The buffer
// is still released.
func TestGetVideoFrameReturnsAnEmptyFrameAsAFrame(t *testing.T) {
	stubBufferCalls(t)
	streamGetBuffer = func(*VdoStream) (*VdoBuffer, error) { return &VdoBuffer{}, nil }
	released := 0
	streamBufferUnref = func(*VdoStream, *VdoBuffer) error { released++; return nil }
	built := stubEmptyFrame(t)

	frame := GetVideoFrame(&VdoStream{})
	if frame.Error != nil || frame.ErrorExpected {
		t.Fatalf("frame.Error = %v (expected %t), want no error for an empty frame", frame.Error, frame.ErrorExpected)
	}
	if *built != 1 || frame.Size != 0 || len(frame.Data) != 0 {
		t.Fatalf("frame = %+v (built %d times), want one empty frame", frame, *built)
	}
	if released != 1 {
		t.Fatalf("BufferUnref calls = %d, want 1", released)
	}
}

// TestGetVideoFrameRetriesNoData pins the other half of that decision:
// VDO_ERROR_NO_DATA is retried inside GetVideoFrame, as before, so a caller
// only sees it once the retries are used up - and a buffer that arrives in the
// meantime is returned.
func TestGetVideoFrameRetriesNoData(t *testing.T) {
	t.Run("a buffer arrives", func(t *testing.T) {
		stubBufferCalls(t)
		stubReadableFd(t)
		calls := 0
		streamGetBuffer = func(*VdoStream) (*VdoBuffer, error) {
			calls++
			if calls == 1 {
				return nil, &VdoError{Code: VdoErrorCodeNoData}
			}
			return &VdoBuffer{}, nil
		}
		streamBufferUnref = func(*VdoStream, *VdoBuffer) error { return nil }
		stubEmptyFrame(t)

		if frame := GetVideoFrame(&VdoStream{}); frame.Error != nil {
			t.Fatalf("frame.Error = %v, want the frame from the retry", frame.Error)
		}
		if calls != 2 {
			t.Fatalf("GetBuffer calls = %d, want 2", calls)
		}
	})
	t.Run("NO_DATA persists", func(t *testing.T) {
		stubBufferCalls(t)
		stubReadableFd(t)
		calls := 0
		streamGetBuffer = func(*VdoStream) (*VdoBuffer, error) {
			calls++
			return nil, &VdoError{Code: VdoErrorCodeNoData}
		}

		frame := GetVideoFrame(&VdoStream{})
		if !isNoDataError(frame.Error) || frame.ErrorExpected {
			t.Fatalf("frame = %+v, want VDO_ERROR_NO_DATA, not expected", frame)
		}
		if calls != maxGetFrameRetries+1 {
			t.Fatalf("GetBuffer calls = %d, want %d", calls, maxGetFrameRetries+1)
		}
	})
}

// TestGetVideoFrameReportsAFailedRelease pins that the result of BufferUnref
// is no longer thrown away: a buffer VDO did not take back is what drains the
// pool, so it becomes the frame's error, keeps its "expected" flag, and is not
// mistaken for a skipped frame.
func TestGetVideoFrameReportsAFailedRelease(t *testing.T) {
	cases := map[string]struct {
		unrefErr     *VdoError
		wantExpected bool
	}{
		"unexpected failure": {&VdoError{Code: VdoErrorCodeIO}, false},
		"maintenance":        {&VdoError{Code: VdoErrorCodeInterfaceDown, Expected: true}, true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			stubBufferCalls(t)
			streamGetBuffer = func(*VdoStream) (*VdoBuffer, error) { return &VdoBuffer{}, nil }
			streamBufferUnref = func(*VdoStream, *VdoBuffer) error { return tc.unrefErr }
			// An empty frame, so the frame read itself succeeds without a cgo
			// call and the test can see that the release failure replaces it.
			stubEmptyFrame(t)

			frame := GetVideoFrame(&VdoStream{})
			var vdoErr *VdoError
			if !errors.As(frame.Error, &vdoErr) || vdoErr != tc.unrefErr {
				t.Fatalf("frame.Error = %v, want it to wrap the release failure", frame.Error)
			}
			if frame.ErrorExpected != tc.wantExpected {
				t.Fatalf("frame.ErrorExpected = %t, want %t", frame.ErrorExpected, tc.wantExpected)
			}
		})
	}
}

// TestGetBytesCopyAndItsOldName pins A11: GetBytesCopy reads the payload
// through the frame, and the deprecated GetBytesMapped still does exactly the
// same for the callers that use it.
func TestGetBytesCopyAndItsOldName(t *testing.T) {
	stubBufferCalls(t)
	want := []byte("jpeg")
	bufferFrame = func(*VdoBuffer) (*VdoFrame, error) { return &VdoFrame{}, nil }
	frameBytesCopy = func(*VdoFrame) ([]byte, error) { return want, nil }

	for name, get := range map[string]func(*VdoBuffer) ([]byte, error){
		"GetBytesCopy":   (*VdoBuffer).GetBytesCopy,
		"GetBytesMapped": (*VdoBuffer).GetBytesMapped,
	} {
		got, err := get(&VdoBuffer{})
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s = %q, %v; want %q", name, got, err, want)
		}
	}
}

func TestGetBytesCopyReportsAMissingFrame(t *testing.T) {
	stubBufferCalls(t)
	wantErr := errors.New("VdoFrame ptr is null")
	bufferFrame = func(*VdoBuffer) (*VdoFrame, error) { return nil, wantErr }
	if _, err := (&VdoBuffer{}).GetBytesCopy(); !errors.Is(err, wantErr) {
		t.Fatalf("GetBytesCopy error = %v, want %v", err, wantErr)
	}
}

// TestGetVideoFrameReturnsTheFrame covers the path production runs most: the
// frame comes back with the copied payload and the frame's header size, and
// the buffer goes back to VDO exactly once.
func TestGetVideoFrameReturnsTheFrame(t *testing.T) {
	stubBufferCalls(t)
	frame := standInFrame()
	payload := []byte{1, 2, 3}
	streamGetBuffer = func(*VdoStream) (*VdoBuffer, error) { return &VdoBuffer{}, nil }
	unrefs := 0
	streamBufferUnref = func(*VdoStream, *VdoBuffer) error { unrefs++; return nil }
	bufferFrame = func(*VdoBuffer) (*VdoFrame, error) { return frame, nil }
	frameBytesCopy = func(*VdoFrame) ([]byte, error) { return payload, nil }
	frameHeaderSize = func(*VdoFrame) int { return 7 }
	newVideoFrame = func(f *VdoFrame, data []byte, header int) *VideoFrame {
		if f != frame {
			t.Error("NewVideoFrame got another frame than the buffer's")
		}
		return &VideoFrame{Data: data, HeaderSize: header, Size: uint(len(data))}
	}

	got := getVideoFrameWithRetry(&VdoStream{}, 0)
	if got.Error != nil {
		t.Fatalf("Error = %v, want nil", got.Error)
	}
	if !bytes.Equal(got.Data, payload) || got.HeaderSize != 7 {
		t.Fatalf("frame = {Data: %v, HeaderSize: %d}, want {Data: %v, HeaderSize: 7}", got.Data, got.HeaderSize, payload)
	}
	if unrefs != 1 {
		t.Fatalf("BufferUnref calls = %d, want 1", unrefs)
	}
}

// stubSnapshotCalls replaces the snapshot seams for one test; both default to
// failing it.
func stubSnapshotCalls(t *testing.T) {
	t.Helper()
	stubBufferCalls(t)
	take, unref := takeSnapshot, snapshotUnref
	t.Cleanup(func() { takeSnapshot, snapshotUnref = take, unref })
	takeSnapshot = func(*VdoMap) (*VdoBuffer, error) {
		t.Fatal("unexpected Snapshot call")
		return nil, nil
	}
	snapshotUnref = func(*VdoBuffer) { t.Fatal("unexpected snapshot buffer Unref call") }
}

// TestGetSnapshot covers GetSnapshot without a camera: it asks for a JPEG of
// the given channel, returns the payload and releases the snapshot buffer on
// every path that got one.
func TestGetSnapshot(t *testing.T) {
	copyErr := errors.New("memmap failed")
	snapErr := errors.New("snapshot failed")
	cases := map[string]struct {
		snapErr    error
		copyErr    error
		wantErr    error
		wantUnrefs int
	}{
		"payload":                {wantUnrefs: 1},
		"snapshot fails":         {snapErr: snapErr, wantErr: snapErr},
		"payload cannot be read": {copyErr: copyErr, wantErr: copyErr, wantUnrefs: 1},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			stubSnapshotCalls(t)
			payload := []byte{0xff, 0xd8}
			buf := &VdoBuffer{}
			takeSnapshot = func(settings *VdoMap) (*VdoBuffer, error) {
				if got := settings.GetUint32("channel", 0); got != 3 {
					t.Errorf("settings channel = %d, want 3", got)
				}
				if got := settings.GetUint32("format", 0); got != uint32(VdoFormatJPEG) {
					t.Errorf("settings format = %d, want JPEG (%d)", got, VdoFormatJPEG)
				}
				if tc.snapErr != nil {
					return nil, tc.snapErr
				}
				return buf, nil
			}
			unrefs := 0
			snapshotUnref = func(b *VdoBuffer) {
				if b != buf {
					t.Error("released another buffer than the snapshot's")
				}
				unrefs++
			}
			bufferFrame = func(*VdoBuffer) (*VdoFrame, error) { return standInFrame(), nil }
			frameBytesCopy = func(*VdoFrame) ([]byte, error) {
				if tc.copyErr != nil {
					return nil, tc.copyErr
				}
				return payload, nil
			}

			got, err := GetSnapshot(3)
			if !errors.Is(err, tc.wantErr) || (tc.wantErr == nil && err != nil) {
				t.Fatalf("GetSnapshot() error = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr == nil && !bytes.Equal(got, payload) {
				t.Fatalf("GetSnapshot() = %v, want %v", got, payload)
			}
			if unrefs != tc.wantUnrefs {
				t.Fatalf("snapshot buffer Unref calls = %d, want %d", unrefs, tc.wantUnrefs)
			}
		})
	}
}
