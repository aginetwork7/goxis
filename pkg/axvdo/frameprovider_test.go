package axvdo

import (
	"errors"
	"sync"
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

// TestFrameProviderStateConcurrentAccess pins the synchronisation of state,
// restartRetries and lastError: the poll goroutine writes them while callers
// read them through State()/Stats()/LastError(). Run with -race; without the
// mutex in FrameProvider the race detector reports a data race here.
func TestFrameProviderStateConcurrentAccess(t *testing.T) {
	fp := &FrameProvider{}

	const iterations = 200
	var wg sync.WaitGroup
	wg.Add(3)

	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			fp.setState(FrameProviderStateRestarting)
			fp.incRestartRetries()
			fp.setLastError(errors.New("boom"))
			fp.setState(FrameProviderStateStarted)
			fp.resetRestartRetries()
			fp.setLastError(nil)
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			_ = fp.State()
			_ = fp.restartRetryCount()
			_ = fp.LastError()
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			_ = fp.IsRunning()
			_ = fp.State()
		}
	}()

	wg.Wait()

	if got := fp.State(); got != FrameProviderStateStarted {
		t.Fatalf("State() = %v, want %v", got, FrameProviderStateStarted)
	}
	if got := fp.restartRetryCount(); got != 0 {
		t.Fatalf("restartRetryCount() = %d, want 0", got)
	}
	if got := fp.LastError(); got != "" {
		t.Fatalf("LastError() = %q, want empty string", got)
	}
}
