package axvdo

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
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

// TestIncRestartRetriesCountsEveryAttempt pins the counter against lost
// updates. It is the part of the state synchronisation that is checkable
// without the race detector: with an unguarded restartRetries++ the concurrent
// increments overwrite each other and the total comes out short.
func TestIncRestartRetriesCountsEveryAttempt(t *testing.T) {
	fp := &FrameProvider{}

	// Sizing: 8 x 500 increments never lost one in the qemu-aarch64 test
	// environment (GOMAXPROCS=2), so it could not tell a broken counter from a
	// working one; 16 x 20000 loses 35-50% of them without the mutex and still
	// runs in well under a second.
	const goroutines = 16
	const perGoroutine = 20000

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < perGoroutine; j++ {
				fp.incRestartRetries()
			}
		}()
	}
	wg.Wait()

	if got, want := fp.restartRetryCount(), goroutines*perGoroutine; got != want {
		t.Fatalf("restartRetryCount() = %d, want %d (increments were lost)", got, want)
	}
}

// TestRestartLeavesNoStreamWhenCreateFails pins that a failed restart never
// leaves a freed or nil stream for the other callers to dereference: before the
// fix Restart assigned the failed result straight into fp.Stream and the next
// Stats()/Stop() panicked on the nil receiver.
func TestRestartLeavesNoStreamWhenCreateFails(t *testing.T) {
	wantErr := errors.New("vdo_stream_new failed")
	fp := &FrameProvider{
		state:     FrameProviderStateStarted,
		stopCh:    make(chan struct{}),
		newStream: func() (*VdoStream, error) { return nil, wantErr },
	}

	if err := fp.Restart(); !errors.Is(err, wantErr) {
		t.Fatalf("Restart() error = %v, want %v", err, wantErr)
	}
	if got := fp.stream(); got != nil {
		t.Fatalf("Stream after a failed restart = %v, want nil", got)
	}
	if got := fp.State(); got != FrameProviderStateError {
		t.Fatalf("State() = %v, want %v", got, FrameProviderStateError)
	}

	// Both of these panicked before the fix.
	if _, err := fp.Stats(); err == nil {
		t.Fatal("Stats() = nil error, want an error reporting the missing stream")
	}
	fp.Stop()
}

// TestPollLoopGivesUpAfterMaxRestartRetries pins the retry budget: the poll loop
// retries a failing restart MaxRestartRetries times and then exits instead of
// spinning forever, leaving the provider in FrameProviderStateError with
// IsRunning() false. The reader goroutine makes this a -race check on the real
// call sites of state/restartRetries.
func TestPollLoopGivesUpAfterMaxRestartRetries(t *testing.T) {
	var attempts int32
	fp := &FrameProvider{
		state:  FrameProviderStateStarted,
		stopCh: make(chan struct{}),
		newStream: func() (*VdoStream, error) {
			atomic.AddInt32(&attempts, 1)
			return nil, errors.New("vdo_stream_new failed")
		},
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()

	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-done:
				return
			default:
			}
			_ = fp.State()
			_ = fp.LastError()
			_, _ = fp.Stats()
		}
	}()

	// Each attempt waits restartDelay, so the budget takes MaxRestartRetries *
	// restartDelay; allow two extra delays before calling it a hang.
	timeout := time.Duration(MaxRestartRetries+2) * restartDelay
	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatalf("pollLoop did not give up within %v", timeout)
	}
	<-readerDone

	if got := int(atomic.LoadInt32(&attempts)); got != MaxRestartRetries {
		t.Fatalf("createStream attempts = %d, want %d", got, MaxRestartRetries)
	}
	if got := fp.restartRetryCount(); got != MaxRestartRetries {
		t.Fatalf("restartRetryCount() = %d, want %d", got, MaxRestartRetries)
	}
	if got := fp.State(); got != FrameProviderStateError {
		t.Fatalf("State() = %v, want %v", got, FrameProviderStateError)
	}
	if fp.IsRunning() {
		t.Fatal("IsRunning() = true after the retry budget was used up, want false")
	}
}

// TestWaitForFrameRetriesOnEINTR pins that a signal-interrupted poll is retried
// and never surfaces as an error: before the fix the EINTR was written into
// LastError and an idle stream kept reporting "interrupted system call".
func TestWaitForFrameRetriesOnEINTR(t *testing.T) {
	orig := pollSyscall
	defer func() { pollSyscall = orig }()

	calls := 0
	pollSyscall = func(fds []unix.PollFd, timeoutMs int) (int, error) {
		calls++
		if calls == 1 {
			return 0, unix.EINTR
		}
		fds[0].Revents = unix.POLLIN
		return 1, nil
	}

	ready, err := waitForFrame(7, 100)
	if err != nil {
		t.Fatalf("waitForFrame() error = %v, want nil (EINTR must be retried)", err)
	}
	if !ready {
		t.Fatal("waitForFrame() ready = false, want true")
	}
	if calls != 2 {
		t.Fatalf("pollSyscall calls = %d, want 2 (one EINTR, one real answer)", calls)
	}
}

// TestWaitForFrameReportsOtherErrors keeps the retry from swallowing real poll
// failures.
func TestWaitForFrameReportsOtherErrors(t *testing.T) {
	orig := pollSyscall
	defer func() { pollSyscall = orig }()

	pollSyscall = func(fds []unix.PollFd, timeoutMs int) (int, error) {
		return -1, unix.EBADF
	}

	if _, err := waitForFrame(7, 100); !errors.Is(err, unix.EBADF) {
		t.Fatalf("waitForFrame() error = %v, want %v", err, unix.EBADF)
	}
}

// TestWaitForFrameTimeout pins that an expired poll is not an error.
func TestWaitForFrameTimeout(t *testing.T) {
	orig := pollSyscall
	defer func() { pollSyscall = orig }()

	pollSyscall = func(fds []unix.PollFd, timeoutMs int) (int, error) {
		return 0, nil
	}

	ready, err := waitForFrame(7, 100)
	if err != nil {
		t.Fatalf("waitForFrame() error = %v, want nil", err)
	}
	if ready {
		t.Fatal("waitForFrame() ready = true on timeout, want false")
	}
}
