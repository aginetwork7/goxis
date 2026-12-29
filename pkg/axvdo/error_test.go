package axvdo

import (
	"errors"
	"testing"
)

// TestVdoFailureWithoutAGErrorIsAUsableError pins the typed-nil fix: a libvdo
// call that fails without setting its GError used to come back as a nil
// *VdoError inside a non-nil error, and the first Error() or field read on it -
// the poll loop's setLastError, getVideoFrameWithRetry's Expected check -
// panicked.
func TestVdoFailureWithoutAGErrorIsAUsableError(t *testing.T) {
	var err error = vdoFailure(nil)
	var vdoErr *VdoError
	if !errors.As(err, &vdoErr) || vdoErr == nil {
		t.Fatalf("vdoFailure(nil) = %#v, want a non-nil *VdoError", err)
	}
	if vdoErr.Code != VdoErrorCodeFailed || vdoErr.Expected {
		t.Fatalf("vdoFailure(nil) = %+v, want Code VdoErrorCodeFailed, not expected", vdoErr)
	}
	_ = err.Error() // must not panic
}

// TestSetLastErrorAcceptsAFailureWithoutAGError drives the path the reviewer
// named: GetFd fails without a GError and the poll loop records the error.
func TestSetLastErrorAcceptsAFailureWithoutAGError(t *testing.T) {
	fp := &FrameProvider{}
	fp.setLastError(vdoFailure(nil)) // panicked with the nil *VdoError
	if fp.LastError() == "" {
		t.Fatal("LastError() is empty after recording a failure")
	}
}
