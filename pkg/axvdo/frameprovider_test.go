package axvdo

import (
	"errors"
	"testing"
)

func TestChannelFunctionSignatures(t *testing.T) {
	var getAll func() ([]*VdoChannel, error) = VdoChannelGetAll
	var getFiltered func(*VdoMap) ([]*VdoChannel, error) = VdoChannelGetFiltered
	var getFilterdCompat func(*VdoMap) ([]*VdoChannel, error) = VdoChannelGetFilterd

	if getAll == nil || getFiltered == nil || getFilterdCompat == nil {
		t.Fatal("channel accessors must keep VdoChannel return types")
	}
}

func TestFrameProviderLastError(t *testing.T) {
	fp := &FrameProvider{}

	fp.setLastError(errors.New("boom"))
	if got := fp.LastError(); got != "boom" {
		t.Fatalf("LastError() = %q, want %q", got, "boom")
	}

	fp.setLastError(nil)
	if got := fp.LastError(); got != "" {
		t.Fatalf("LastError() after reset = %q, want empty string", got)
	}
}
