package axvdo

import (
	"bytes"
	"errors"
	"testing"
	"unsafe"
)

// stubBufferCalls saves the libvdo seams used by BytesMappedCopy and
// getVideoFrameWithRetry and restores them when the test ends. Every seam
// defaults to failing the test, so a path the test did not expect to reach
// cannot silently fall through to a real libvdo call on a stand-in object.
func stubBufferCalls(t *testing.T) {
	t.Helper()
	getBuf, unref, frame, copyBytes, newFrame := streamGetBuffer, streamBufferUnref, bufferFrame, frameBytesCopy, newVideoFrame
	size, memmap, unmap := frameSize, frameMemmap, frameUnmap
	t.Cleanup(func() {
		streamGetBuffer, streamBufferUnref, bufferFrame, frameBytesCopy, newVideoFrame = getBuf, unref, frame, copyBytes, newFrame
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
