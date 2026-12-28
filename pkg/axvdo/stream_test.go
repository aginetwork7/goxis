package axvdo

import (
	"errors"
	"testing"
	"unsafe"
)

// TestStreamGetAllWithoutStreamsIsEmpty pins that a NULL list without an
// error - GLib's empty list, i.e. no stream exists - is an empty result, not a
// failure. It used to go through vdoFailure and come back as a made-up
// "failure without setting an error", unlike VdoChannelGetAll.
func TestStreamGetAllWithoutStreamsIsEmpty(t *testing.T) {
	orig := streamGetAllList
	t.Cleanup(func() { streamGetAllList = orig })
	streamGetAllList = func() (unsafe.Pointer, error) { return nil, nil }

	streams, err := StreamGetAll()
	if err != nil {
		t.Fatalf("StreamGetAll() error = %v, want nil when no stream exists", err)
	}
	if len(streams) != 0 {
		t.Fatalf("StreamGetAll() = %v, want no streams", streams)
	}
}

func TestStreamGetAllReportsTheVdoError(t *testing.T) {
	orig := streamGetAllList
	t.Cleanup(func() { streamGetAllList = orig })
	wantErr := &VdoError{Code: VdoErrorCodeInterfaceDown, Expected: true}
	streamGetAllList = func() (unsafe.Pointer, error) { return nil, wantErr }

	if _, err := StreamGetAll(); !errors.Is(err, wantErr) {
		t.Fatalf("StreamGetAll() error = %v, want %v", err, wantErr)
	}
}
