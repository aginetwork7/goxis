package axvdo

import (
	"errors"
	"strings"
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
// restartFailures and lastError: the poll goroutine writes them while callers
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
			fp.incRestartFailures()
			fp.setLastError(errors.New("boom"))
			fp.setState(FrameProviderStateStarted)
			fp.resetRestartFailures()
			fp.setLastError(nil)
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			_ = fp.State()
			_ = fp.restartFailureCount()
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
	if got := fp.restartFailureCount(); got != 0 {
		t.Fatalf("restartFailureCount() = %d, want 0", got)
	}
	if got := fp.LastError(); got != "" {
		t.Fatalf("LastError() = %q, want empty string", got)
	}
}

// TestIncRestartFailuresCountsEveryAttempt pins the counter against lost
// updates. It is the part of the state synchronisation that is checkable
// without the race detector: with an unguarded restartFailures++ the concurrent
// increments overwrite each other and the total comes out short.
func TestIncRestartFailuresCountsEveryAttempt(t *testing.T) {
	fp := &FrameProvider{}

	// Sizing: 8 x 500 increments never lost one in the qemu-aarch64 test
	// environment (GOMAXPROCS=2), so it could not tell a broken counter from a
	// working one; 16 x 20000 loses 35-50% of them without the mutex and still
	// runs in well under a second.
	// NOTE: keep both numbers if this test is ever moved to another machine -
	// a smaller run stops discriminating.
	const goroutines = 16
	const perGoroutine = 20000

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < perGoroutine; j++ {
				fp.incRestartFailures()
			}
		}()
	}
	wg.Wait()

	if got, want := fp.restartFailureCount(), goroutines*perGoroutine; got != want {
		t.Fatalf("restartFailureCount() = %d, want %d (increments were lost)", got, want)
	}
}

// TestRestartLeavesNoStreamWhenCreateFails pins what a failed restart leaves
// behind: Stream is nil and every caller checks for it, so nobody dereferences
// a stream that was never built. Before the fix Restart assigned the failed
// result straight into fp.Stream and the next Stats()/Stop() panicked on it.
func TestRestartLeavesNoStreamWhenCreateFails(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)

	wantErr := errors.New("vdo_stream_new failed")
	fp := &FrameProvider{
		state:     FrameProviderStateStarted,
		stopCh:    make(chan struct{}),
		newStream: func() (*VdoStream, error) { return nil, wantErr },
	}

	if err := fp.restart(); !errors.Is(err, wantErr) {
		t.Fatalf("restart() error = %v, want %v", err, wantErr)
	}
	if got := fp.stream(); got != nil {
		t.Fatalf("Stream after a failed restart = %v, want nil", got)
	}
	if got := fp.State(); got != FrameProviderStateError {
		t.Fatalf("State() = %v, want %v", got, FrameProviderStateError)
	}
	// The recorded error names the step that failed as well as the cause.
	if got, want := fp.LastError(), "create vdo stream: "+wantErr.Error(); got != want {
		t.Fatalf("LastError() = %q, want %q", got, want)
	}

	// Both of these panicked before the fix.
	statsErr := errors.New("")
	if _, statsErr = fp.Stats(); statsErr == nil {
		t.Fatal("Stats() = nil error, want an error reporting the missing stream")
	}
	// The cause stays matchable through the wrapper.
	if !errors.Is(statsErr, wantErr) {
		t.Fatalf("Stats() error = %v, want it to wrap %v", statsErr, wantErr)
	}
	stopAndWait(t, fp, nil)
}

// setState writes the state unconditionally. Only the tests need that; the
// package itself always goes through setStateIfNotStopped or writes under mu.
func (fp *FrameProvider) setState(state FrameProviderState) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	fp.state = state
}

// shrinkBackoff makes the restart backoff test-sized. The production values
// (2s growing to 30s) would make the tests below take minutes.
func shrinkBackoff(t *testing.T, base, max time.Duration) {
	t.Helper()
	origBase, origMax := restartDelay, maxRestartDelay
	restartDelay, maxRestartDelay = base, max
	t.Cleanup(func() { restartDelay, maxRestartDelay = origBase, origMax })
}

// stubStreamCalls lets a test replace the cgo seams; a FrameProvider built in a
// test has no real VdoStream, so every call on one has to be faked.
func stubStreamCalls(t *testing.T) {
	t.Helper()
	start, fd, frame, poll, unref, now := streamStart, streamFd, streamFrame, pollSyscall, streamUnref, nowFunc
	t.Cleanup(func() {
		streamStart, streamFd, streamFrame, pollSyscall, streamUnref, nowFunc = start, fd, frame, poll, unref, now
	})
	// Releasing is a no-op by default: the stand-in streams have a NULL pointer,
	// and a test that cares about releases replaces this to record them.
	streamUnref = func(*VdoStream) {}
	streamStart = func(*VdoStream) error { return nil }
	streamFd = func(*VdoStream) (int, error) { return 7, nil }
	streamFrame = func(*VdoStream) *VideoFrame { return &VideoFrame{SequenceNbr: 1, Size: 1} }
	pollSyscall = func(fds []unix.PollFd, timeoutMs int) (int, error) {
		fds[0].Revents = unix.POLLIN
		return 1, nil
	}
}

// stopAndWait stops the provider and waits for everything it started: the poll
// goroutine (done, or fp.wg when Start launched it) and the background release
// Stop() spawns. Without this the test returns while those goroutines still
// read streamStart/streamFd/streamFrame/pollSyscall/streamUnref, and
// stubStreamCalls' t.Cleanup restores them underneath - a data race, and a real
// libvdo call on a NULL-pointer stand-in stream.
func stopAndWait(t *testing.T, fp *FrameProvider, done <-chan struct{}) {
	t.Helper()
	fp.Stop()
	if done != nil {
		<-done
	}
	fp.wg.Wait()
	deadline := time.Now().Add(10 * time.Second)
	for fp.stream() != nil && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if fp.stream() != nil {
		t.Fatal("the stream was still there 10s after Stop(); the cleanup goroutine did not finish")
	}
}

// TestPollLoopRecoversAfterRepeatedFailures pins the 2026-12-23 decision that
// the provider must come back on its own: it keeps restarting on a backoff for
// as long as the stream stays broken, and returns to Started and to delivering
// frames once it can be created again. The failure run is deliberately longer
// than RestartFailuresBeforeWarning, so the earlier give-up behaviour would
// leave the loop exited and no frame would ever arrive.
func TestPollLoopRecoversAfterRepeatedFailures(t *testing.T) {
	shrinkBackoff(t, 5*time.Millisecond, 20*time.Millisecond)
	stubStreamCalls(t)

	const failures = int32(RestartFailuresBeforeWarning) + 3
	var attempts int32
	fp := &FrameProvider{
		state:              FrameProviderStateStarted,
		stopCh:             make(chan struct{}),
		FrameStreamChannel: make(chan *VideoFrame, 1),
		newStream: func() (*VdoStream, error) {
			if atomic.AddInt32(&attempts, 1) <= failures {
				return nil, errors.New("vdo_stream_new failed")
			}
			return &VdoStream{}, nil // Ptr is nil: all calls on it are stubbed.
		},
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()

	// The reader keeps the state accessors busy while the poll goroutine writes
	// them, so this doubles as a -race check on their real call sites. Stats()
	// is left out on purpose: it reaches through to vdo_stream_get_info, which
	// segfaults on the NULL-pointer stand-in stream this test hands out.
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
			_ = fp.restartFailureCount()
			_ = fp.IsRunning()
		}
	}()
	defer func() {
		stopAndWait(t, fp, done)
		<-readerDone
	}()

	select {
	case frame := <-fp.FrameStreamChannel:
		if frame.Error != nil {
			t.Fatalf("frame.Error = %v, want nil", frame.Error)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("no frame after recovery; createStream attempts = %d", atomic.LoadInt32(&attempts))
	}

	if got := atomic.LoadInt32(&attempts); got <= int32(RestartFailuresBeforeWarning) {
		t.Fatalf("createStream attempts = %d, want more than %d (the provider must not give up)", got, RestartFailuresBeforeWarning)
	}
	if got := fp.State(); got != FrameProviderStateStarted {
		t.Fatalf("State() after recovery = %v, want %v", got, FrameProviderStateStarted)
	}
	if got := fp.restartFailureCount(); got != 0 {
		t.Fatalf("restartFailureCount() after recovery = %d, want 0", got)
	}
	if got := fp.LastError(); got != "" {
		t.Fatalf("LastError() after recovery = %q, want empty string", got)
	}
	if !fp.IsRunning() {
		t.Fatal("IsRunning() = false after recovery, want true")
	}
}

// TestRestartDropsAStreamThatCannotStart pins the other failing half of a
// restart: vdo_stream_new can succeed and vdo_stream_start still fail, and such
// a stream never delivers a frame. It has to be dropped, otherwise the poll
// loop polls its fd forever and the provider never retries.
func TestRestartDropsAStreamThatCannotStart(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)
	stubStreamCalls(t)

	wantErr := errors.New("vdo_stream_start failed")
	streamStart = func(*VdoStream) error { return wantErr }
	fp := &FrameProvider{
		state:     FrameProviderStateStarted,
		stopCh:    make(chan struct{}),
		newStream: func() (*VdoStream, error) { return &VdoStream{}, nil },
	}

	if err := fp.restart(); !errors.Is(err, wantErr) {
		t.Fatalf("restart() error = %v, want %v", err, wantErr)
	}
	if got := fp.stream(); got != nil {
		t.Fatalf("Stream after a stream that failed to start = %v, want nil", got)
	}
	if got := fp.State(); got != FrameProviderStateError {
		t.Fatalf("State() = %v, want %v", got, FrameProviderStateError)
	}
}

// TestOccasionalFrameErrorDoesNotRestart pins the cheap half of the frame-error
// policy: single bad frames are skipped and the run counter is cleared by every
// good frame, so a stream that mostly works is never torn down.
func TestOccasionalFrameErrorDoesNotRestart(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)
	stubStreamCalls(t)

	// One good frame after every maxConsecutiveFrameErrors-1 bad ones, so the
	// run never reaches the threshold.
	var calls int32
	streamFrame = func(*VdoStream) *VideoFrame {
		n := atomic.AddInt32(&calls, 1)
		if int(n)%maxConsecutiveFrameErrors == 0 {
			return &VideoFrame{SequenceNbr: uint(n), Size: 1}
		}
		return &VideoFrame{Error: errors.New("bad frame"), ErrorExpected: false}
	}

	var restarts int32
	fp := &FrameProvider{
		state:              FrameProviderStateStarted,
		Stream:             &VdoStream{},
		stopCh:             make(chan struct{}),
		FrameStreamChannel: make(chan *VideoFrame, 1),
		newStream: func() (*VdoStream, error) {
			atomic.AddInt32(&restarts, 1)
			return &VdoStream{}, nil
		},
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()
	defer stopAndWait(t, fp, done)

	for i := 0; i < 3; i++ {
		select {
		case frame := <-fp.FrameStreamChannel:
			if frame.Error != nil {
				t.Fatalf("delivered frame %d has Error = %v, want nil", i, frame.Error)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("only %d good frames arrived", i)
		}
	}

	if got := atomic.LoadInt32(&restarts); got != 0 {
		t.Fatalf("createStream calls = %d, want 0 (single bad frames must not rebuild the stream)", got)
	}
}

// TestConsecutiveFrameErrorsRestartTheStream pins the other half: a run of
// unexpected frame errors means the stream itself is gone, so it is rebuilt on
// the same backoff as an expected error and frames come back afterwards.
func TestConsecutiveFrameErrorsRestartTheStream(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)
	stubStreamCalls(t)

	var restarts, frameErrors int32
	streamFrame = func(*VdoStream) *VideoFrame {
		if atomic.LoadInt32(&restarts) > 0 {
			return &VideoFrame{SequenceNbr: 1, Size: 1}
		}
		atomic.AddInt32(&frameErrors, 1)
		return &VideoFrame{Error: errors.New("vdo buffer read failed"), ErrorExpected: false}
	}

	fp := &FrameProvider{
		state:              FrameProviderStateStarted,
		Stream:             &VdoStream{},
		stopCh:             make(chan struct{}),
		FrameStreamChannel: make(chan *VideoFrame, 1),
		newStream: func() (*VdoStream, error) {
			atomic.AddInt32(&restarts, 1)
			return &VdoStream{}, nil
		},
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()
	defer stopAndWait(t, fp, done)

	select {
	case frame := <-fp.FrameStreamChannel:
		if frame.Error != nil {
			t.Fatalf("frame.Error = %v, want nil", frame.Error)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("no frame after the stream was rebuilt; frame errors = %d, createStream calls = %d",
			atomic.LoadInt32(&frameErrors), atomic.LoadInt32(&restarts))
	}

	if got := atomic.LoadInt32(&frameErrors); got != int32(maxConsecutiveFrameErrors) {
		t.Fatalf("frame errors before the restart = %d, want %d", got, maxConsecutiveFrameErrors)
	}
	if got := atomic.LoadInt32(&restarts); got != 1 {
		t.Fatalf("createStream calls = %d, want 1", got)
	}
	if got := fp.State(); got != FrameProviderStateStarted {
		t.Fatalf("State() = %v, want %v", got, FrameProviderStateStarted)
	}
}

// TestStopInterruptsRestartBackoff pins that a shutdown does not have to sit
// through the backoff wait, and that Stop() wins the state: with a plain
// time.Sleep in Restart this blocks for the whole base delay.
func TestStopInterruptsRestartBackoff(t *testing.T) {
	shrinkBackoff(t, time.Minute, time.Minute)

	fp := &FrameProvider{
		state:     FrameProviderStateStarted,
		stopCh:    make(chan struct{}),
		newStream: func() (*VdoStream, error) { return nil, errors.New("the backoff wait should have been cut short") },
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan error, 1)
	go func() { done <- fp.restart() }()

	// Long enough for Restart to get past its two flag reads into the wait.
	time.Sleep(200 * time.Millisecond)
	fp.Stop()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("restart() after Stop() = %v, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("restart() did not return after Stop(): the backoff wait is not interruptible")
	}
	if got := fp.State(); got != FrameProviderStateStopped {
		t.Fatalf("State() after Stop() = %v, want %v", got, FrameProviderStateStopped)
	}
}

// TestStopKeepsItsStateAgainstALateRestartFailure pins the other half of the
// shutdown: the poll goroutine can still be inside a restart when Stop()
// returns, and its state write must not resurrect the provider as Error.
func TestStopKeepsItsStateAgainstALateRestartFailure(t *testing.T) {
	fp := &FrameProvider{state: FrameProviderStateStarted, stopCh: make(chan struct{})}
	atomic.StoreInt32(&fp.running, 1)

	fp.Stop()
	fp.restartFailed(errors.New("vdo_stream_new failed"), 1)

	if got := fp.State(); got != FrameProviderStateStopped {
		t.Fatalf("State() = %v, want %v (a late restart failure must not overwrite Stopped)", got, FrameProviderStateStopped)
	}
	if got := fp.LastError(); got == "" {
		t.Fatal("LastError() = empty, want the reason the restart failed")
	}
}

// TestBackoffDelayGrowsToCap pins the shape of the backoff - doubling, never
// below the base, never above the cap - without hard-coding the two tentative
// values it is built from.
func TestBackoffDelayGrowsToCap(t *testing.T) {
	var prev time.Duration
	reachedCap := false
	for failures := 0; failures < 20; failures++ {
		got := backoffDelay(failures)
		switch {
		case got < restartDelay:
			t.Fatalf("backoffDelay(%d) = %v, want at least the base delay %v", failures, got, restartDelay)
		case got > maxRestartDelay:
			t.Fatalf("backoffDelay(%d) = %v, want at most the cap %v", failures, got, maxRestartDelay)
		case got < prev:
			t.Fatalf("backoffDelay(%d) = %v, shorter than the previous wait %v", failures, got, prev)
		case failures > 0 && !reachedCap && got != prev*2 && got != maxRestartDelay:
			t.Fatalf("backoffDelay(%d) = %v, want %v (double the previous wait) or the cap %v", failures, got, prev*2, maxRestartDelay)
		}
		if got == maxRestartDelay {
			reachedCap = true
		}
		prev = got
	}
	if !reachedCap {
		t.Fatalf("backoffDelay never reached the cap %v within 20 failures", maxRestartDelay)
	}
}

// TestRestartAttemptsFollowTheBackoff pins that the growing wait is really
// applied between attempts and really stops growing at the cap.
func TestRestartAttemptsFollowTheBackoff(t *testing.T) {
	const base = 100 * time.Millisecond
	const maxWait = 200 * time.Millisecond
	shrinkBackoff(t, base, maxWait)
	stubStreamCalls(t)

	const wanted = 5
	attempts := make(chan time.Time, wanted)
	fp := &FrameProvider{
		state:  FrameProviderStateStarted,
		stopCh: make(chan struct{}),
		newStream: func() (*VdoStream, error) {
			select {
			case attempts <- time.Now():
			default:
			}
			return nil, errors.New("vdo_stream_new failed")
		},
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()

	start := time.Now()
	times := make([]time.Time, 0, wanted)
	for len(times) < wanted {
		select {
		case ts := <-attempts:
			times = append(times, ts)
		case <-time.After(10 * time.Second):
			t.Fatalf("only %d restart attempts within 10s, want %d", len(times), wanted)
		}
	}
	stopAndWait(t, fp, done)

	// Expected waits: base, 2*base (= cap here), then the cap for good.
	// Without the cap the fourth and fifth wait would be 400ms and 800ms.
	want := []time.Duration{base, 2 * base, maxWait, maxWait, maxWait}
	prev := start
	for i, ts := range times {
		gap := ts.Sub(prev)
		prev = ts
		if gap < want[i]*9/10 {
			t.Fatalf("wait before attempt %d = %v, want at least %v", i+1, gap, want[i])
		}
		// The upper bound only has to separate "capped" from "still doubling":
		// an uncapped backoff would be at 400ms by the third wait, so a whole
		// cap of slack still catches it while leaving room for a loaded or
		// emulated machine to oversleep.
		if gap > want[i]+maxWait {
			t.Fatalf("wait before attempt %d = %v, want about %v (the backoff must stop growing at the cap)", i+1, gap, want[i])
		}
	}
}

// TestWaitForFrameReportsABrokenFd pins that a hung up or invalid fd is
// reported as an error instead of "no frame yet": poll returns it in revents
// rather than as a syscall error and comes back immediately every time, so
// treating it as a timeout spins a core and never rebuilds the stream.
func TestWaitForFrameReportsABrokenFd(t *testing.T) {
	stubStreamCalls(t)

	for _, revent := range []int16{unix.POLLERR, unix.POLLHUP, unix.POLLNVAL} {
		pollSyscall = func(fds []unix.PollFd, timeoutMs int) (int, error) {
			fds[0].Revents = revent
			return 1, nil
		}
		ready, err := waitForFrame(7, 100)
		if err == nil {
			t.Fatalf("waitForFrame() with revents 0x%x: error = nil, want an error", revent)
		}
		if ready {
			t.Fatalf("waitForFrame() with revents 0x%x: ready = true, want false", revent)
		}
	}

	// POLLIN alongside an error flag still means there is a frame to read.
	pollSyscall = func(fds []unix.PollFd, timeoutMs int) (int, error) {
		fds[0].Revents = unix.POLLIN | unix.POLLHUP
		return 1, nil
	}
	ready, err := waitForFrame(7, 100)
	if err != nil || !ready {
		t.Fatalf("waitForFrame() with POLLIN|POLLHUP = (%v, %v), want (true, nil)", ready, err)
	}
}

// TestBrokenFdRebuildsTheStream pins the fd and poll error branches of the poll
// loop: both mean the current stream is unusable, so both have to rebuild it
// and the provider has to come back to delivering frames.
func TestBrokenFdRebuildsTheStream(t *testing.T) {
	for _, tc := range []struct {
		name   string
		break_ func(broken *int32)
	}{
		{"fd cannot be read", func(broken *int32) {
			streamFd = func(*VdoStream) (int, error) {
				if atomic.LoadInt32(broken) == 1 {
					return 0, errors.New("vdo_stream_get_fd failed")
				}
				return 7, nil
			}
		}},
		{"the stream asks for a restart", func(broken *int32) {
			streamFrame = func(*VdoStream) *VideoFrame {
				if atomic.LoadInt32(broken) == 1 {
					return &VideoFrame{Error: errors.New("vdo maintenance"), ErrorExpected: true}
				}
				return &VideoFrame{SequenceNbr: 1, Size: 1}
			}
		}},
		{"poll reports POLLNVAL", func(broken *int32) {
			pollSyscall = func(fds []unix.PollFd, timeoutMs int) (int, error) {
				if atomic.LoadInt32(broken) == 1 {
					fds[0].Revents = unix.POLLNVAL
					return 1, nil
				}
				fds[0].Revents = unix.POLLIN
				return 1, nil
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shrinkBackoff(t, time.Millisecond, time.Millisecond)
			stubStreamCalls(t)

			broken := int32(1)
			tc.break_(&broken)

			var restarts int32
			fp := &FrameProvider{
				state:              FrameProviderStateStarted,
				Stream:             &VdoStream{},
				stopCh:             make(chan struct{}),
				FrameStreamChannel: make(chan *VideoFrame, 1),
				newStream: func() (*VdoStream, error) {
					// The rebuilt stream works again.
					atomic.AddInt32(&restarts, 1)
					atomic.StoreInt32(&broken, 0)
					return &VdoStream{}, nil
				},
			}
			atomic.StoreInt32(&fp.running, 1)

			done := make(chan struct{})
			go func() {
				fp.pollLoop()
				close(done)
			}()
			defer stopAndWait(t, fp, done)

			select {
			case frame := <-fp.FrameStreamChannel:
				if frame.Error != nil {
					t.Fatalf("frame.Error = %v, want nil", frame.Error)
				}
			case <-time.After(30 * time.Second):
				t.Fatalf("no frame after the stream was rebuilt; createStream calls = %d", atomic.LoadInt32(&restarts))
			}
			if got := atomic.LoadInt32(&restarts); got != 1 {
				t.Fatalf("createStream calls = %d, want 1", got)
			}
			if got := fp.LastError(); got != "" {
				t.Fatalf("LastError() after recovery = %q, want empty string", got)
			}
		})
	}
}

// TestFrameErrorsResetOnAnyRestart pins that the bad-frame run belongs to the
// stream that produced it: after any rebuild - here one triggered by a broken
// fd - the new stream starts counting from zero instead of inheriting the old
// stream's tally and being torn down early.
func TestFrameErrorsResetOnAnyRestart(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)
	stubStreamCalls(t)

	const run = maxConsecutiveFrameErrors - 1 // never enough to rebuild on its own
	var frames, fdBroken, restarts int32

	streamFd = func(*VdoStream) (int, error) {
		if atomic.CompareAndSwapInt32(&fdBroken, 1, 2) {
			return 0, errors.New("vdo_stream_get_fd failed")
		}
		return 7, nil
	}
	streamFrame = func(*VdoStream) *VideoFrame {
		n := atomic.AddInt32(&frames, 1)
		if n == run {
			// Break the fd right after the first run of bad frames.
			atomic.StoreInt32(&fdBroken, 1)
		}
		if n <= 2*run {
			return &VideoFrame{Error: errors.New("bad frame"), ErrorExpected: false}
		}
		return &VideoFrame{SequenceNbr: uint(n), Size: 1}
	}

	fp := &FrameProvider{
		state:              FrameProviderStateStarted,
		Stream:             &VdoStream{},
		stopCh:             make(chan struct{}),
		FrameStreamChannel: make(chan *VideoFrame, 1),
		newStream: func() (*VdoStream, error) {
			atomic.AddInt32(&restarts, 1)
			return &VdoStream{}, nil
		},
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()
	defer stopAndWait(t, fp, done)

	select {
	case <-fp.FrameStreamChannel:
	case <-time.After(30 * time.Second):
		t.Fatalf("no frame; createStream calls = %d", atomic.LoadInt32(&restarts))
	}

	if got := atomic.LoadInt32(&restarts); got != 1 {
		t.Fatalf("createStream calls = %d, want 1 (only the broken fd may rebuild the stream; %d bad frames in a row are not enough)", got, run)
	}
}

// TestStopReleasesAndClearsTheStream pins that Stop does not leave the freed
// stream in fp.Stream: a late Stats() or Start() has to see "no stream" instead
// of calling into released memory.
func TestStopReleasesAndClearsTheStream(t *testing.T) {
	stubStreamCalls(t)

	var released []*VdoStream
	var mu sync.Mutex
	streamUnref = func(s *VdoStream) {
		mu.Lock()
		defer mu.Unlock()
		released = append(released, s)
	}
	fp := &FrameProvider{
		state:  FrameProviderStateStarted,
		Stream: &VdoStream{},
		stopCh: make(chan struct{}),
		// Start would build one if it ignored the stopped flag; it must not get
		// that far.
		newStream: func() (*VdoStream, error) { return &VdoStream{}, nil },
	}
	atomic.StoreInt32(&fp.running, 1)

	fp.Stop()

	deadline := time.Now().Add(10 * time.Second)
	for fp.stream() != nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := fp.stream(); got != nil {
		t.Fatalf("Stream after Stop() = %v, want nil (the stream has been released)", got)
	}
	if _, err := fp.Stats(); err == nil {
		t.Fatal("Stats() after Stop() = nil error, want an error reporting the missing stream")
	}
	if err := fp.Start(); err == nil {
		t.Fatal("Start() after Stop() = nil error, want an error: a stopped provider is finished")
	}
	if fp.IsRunning() {
		t.Fatal("IsRunning() = true after Start() on a stopped provider, want false")
	}

	// A restart that was still in flight cannot publish into a stopped
	// provider either: the stream it built has to go back to VDO.
	late := &VdoStream{}
	fp.setStream(late)
	if got := fp.stream(); got != nil {
		t.Fatalf("Stream after a late setStream = %v, want nil", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(released) == 0 || released[len(released)-1] != late {
		t.Fatalf("released = %v, want the late stream to have been released", released)
	}
}

// TestRestartReleasesOnlyTheOldStream pins which streams a restart releases:
// the old one goes, the new one is published and kept, and Stop() later
// releases exactly the stream the restart installed.
func TestRestartReleasesOnlyTheOldStream(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)
	stubStreamCalls(t)

	var mu sync.Mutex
	var released []*VdoStream
	streamUnref = func(s *VdoStream) {
		mu.Lock()
		defer mu.Unlock()
		released = append(released, s)
	}
	releasedStreams := func() []*VdoStream {
		mu.Lock()
		defer mu.Unlock()
		return append([]*VdoStream(nil), released...)
	}

	oldStream, newStream := &VdoStream{}, &VdoStream{}
	fp := &FrameProvider{
		state:     FrameProviderStateStarted,
		Stream:    oldStream,
		stopCh:    make(chan struct{}),
		newStream: func() (*VdoStream, error) { return newStream, nil },
	}

	if err := fp.restart(); err != nil {
		t.Fatalf("restart() = %v, want nil", err)
	}
	if got := releasedStreams(); len(got) != 1 || got[0] != oldStream {
		t.Fatalf("released after the restart = %v, want exactly the old stream", got)
	}
	if got := fp.stream(); got != newStream {
		t.Fatalf("Stream after the restart = %v, want the new one", got)
	}

	fp.Stop()
	deadline := time.Now().Add(10 * time.Second)
	for len(releasedStreams()) < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	got := releasedStreams()
	if len(got) != 2 || got[1] != newStream {
		t.Fatalf("released after Stop() = %v, want the old stream then the one the restart installed", got)
	}
}

// TestRestartReleasesAStreamThatFailedToStart pins that the stream nobody ever
// saw is still released: it is created, refused to start, and has to go back to
// VDO instead of leaking.
func TestRestartReleasesAStreamThatFailedToStart(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)
	stubStreamCalls(t)

	var mu sync.Mutex
	var released []*VdoStream
	streamUnref = func(s *VdoStream) {
		mu.Lock()
		defer mu.Unlock()
		released = append(released, s)
	}
	streamStart = func(*VdoStream) error { return errors.New("vdo_stream_start failed") }

	oldStream, deadStream := &VdoStream{}, &VdoStream{}
	fp := &FrameProvider{
		state:     FrameProviderStateStarted,
		Stream:    oldStream,
		stopCh:    make(chan struct{}),
		newStream: func() (*VdoStream, error) { return deadStream, nil },
	}

	if err := fp.restart(); err == nil {
		t.Fatal("restart() = nil, want the start error")
	}
	mu.Lock()
	got := append([]*VdoStream(nil), released...)
	mu.Unlock()
	if len(got) != 2 || got[0] != oldStream || got[1] != deadStream {
		t.Fatalf("released = %v, want the old stream and the one that failed to start", got)
	}
	if s := fp.stream(); s != nil {
		t.Fatalf("Stream after a failed start = %v, want nil", s)
	}
}

// TestStartWithoutAStreamReportsIt pins the other error path of Start: with no
// stream it builds one, and when that fails too the provider has to say so
// instead of quietly reporting itself started.
func TestStartWithoutAStreamReportsIt(t *testing.T) {
	stubStreamCalls(t)

	createFails := int32(1)
	fp := &FrameProvider{
		state:  FrameProviderStateInit,
		stopCh: make(chan struct{}),
		newStream: func() (*VdoStream, error) {
			if atomic.LoadInt32(&createFails) == 1 {
				return nil, errors.New("vdo_stream_new failed")
			}
			return &VdoStream{}, nil
		},
	}
	err := fp.Start()
	if err == nil {
		t.Fatal("Start() without a stream = nil error, want an error")
	}
	if fp.IsRunning() {
		t.Fatal("IsRunning() = true after a failed Start(), want false")
	}
	if got := fp.State(); got != FrameProviderStateError {
		t.Fatalf("State() = %v, want %v", got, FrameProviderStateError)
	}
	if got := fp.LastError(); got != err.Error() {
		t.Fatalf("LastError() = %q, want %q", got, err.Error())
	}

	// A successful Start clears the error left by the failed one.
	atomic.StoreInt32(&createFails, 0)
	if err := fp.Start(); err != nil {
		t.Fatalf("Start() with a working stream = %v, want nil", err)
	}
	defer stopAndWait(t, fp, nil)
	if got := fp.LastError(); got != "" {
		t.Fatalf("LastError() after a successful Start() = %q, want empty string", got)
	}
	if got := fp.State(); got != FrameProviderStateStarted {
		t.Fatalf("State() = %v, want %v", got, FrameProviderStateStarted)
	}
}

// TestExternalRestartIsRunByThePollLoop pins the contract of the exported
// Restart(): it only queues a request, so the stream the poll goroutine is
// reading is never released under it, and the rebuild happens on that
// goroutine. Two requests while the loop is busy collapse into one rebuild.
func TestExternalRestartIsRunByThePollLoop(t *testing.T) {
	shrinkBackoff(t, 5*time.Millisecond, 10*time.Millisecond)
	stubStreamCalls(t)

	var mu sync.Mutex
	var released []*VdoStream
	streamUnref = func(s *VdoStream) {
		mu.Lock()
		defer mu.Unlock()
		released = append(released, s)
	}
	releasedStreams := func() []*VdoStream {
		mu.Lock()
		defer mu.Unlock()
		return append([]*VdoStream(nil), released...)
	}

	// The first frame read blocks, so the poll goroutine is provably inside a
	// call on the current stream while the test calls Restart().
	inFrame := make(chan struct{})
	holdFrame := make(chan struct{})
	var frames int32
	streamFrame = func(*VdoStream) *VideoFrame {
		if atomic.AddInt32(&frames, 1) == 1 {
			inFrame <- struct{}{}
			<-holdFrame
		}
		return &VideoFrame{SequenceNbr: 1, Size: 1}
	}

	var created int32
	oldStream := &VdoStream{}
	fp := &FrameProvider{
		state:              FrameProviderStateStarted,
		Stream:             oldStream,
		stopCh:             make(chan struct{}),
		restartReq:         make(chan struct{}, 1),
		FrameStreamChannel: make(chan *VideoFrame, 1),
	}
	var seen sync.Mutex
	var reasonAtRestart string
	recorded := false
	fp.newStream = func() (*VdoStream, error) {
		// Written under the lock and before the counter the test waits on.
		seen.Lock()
		if !recorded {
			recorded = true
			reasonAtRestart = fp.LastError()
		}
		seen.Unlock()
		atomic.AddInt32(&created, 1)
		return &VdoStream{}, nil
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()
	defer stopAndWait(t, fp, done)
	// Registered after stopAndWait, so it runs first: a failed assertion below
	// must not leave the poll goroutine parked in streamFrame, or the deferred
	// stopAndWait would wait for a loop that can never exit.
	var releaseOnce sync.Once
	releaseFrame := func() { releaseOnce.Do(func() { close(holdFrame) }) }
	defer releaseFrame()

	<-inFrame

	if err := fp.Restart(); err != nil {
		t.Fatalf("Restart() = %v, want nil", err)
	}
	if err := fp.Restart(); err != nil {
		t.Fatalf("second Restart() = %v, want nil (it is coalesced, not an error)", err)
	}

	// Long enough that a Restart that did the work in this goroutine would be
	// finished: the backoff above is 5ms.
	time.Sleep(50 * time.Millisecond)
	if got := releasedStreams(); len(got) != 0 {
		t.Fatalf("released %v while the poll goroutine was still reading the stream, want nothing", got)
	}
	if got := fp.stream(); got != oldStream {
		t.Fatalf("Stream = %v, want it unchanged while the poll goroutine is using it", got)
	}

	releaseFrame()

	deadline := time.Now().Add(10 * time.Second)
	for atomic.LoadInt32(&created) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := atomic.LoadInt32(&created); got != 1 {
		t.Fatalf("createStream calls = %d, want 1 (the request must be served exactly once)", got)
	}
	// A requested rebuild records a reason like every other trigger: the
	// provider stays in the error state until a frame arrives, and State()
	// without a reason would say nothing. Read where it is still true - frames
	// resume right after this rebuild and clear it again.
	seen.Lock()
	gotReason := reasonAtRestart
	seen.Unlock()
	if gotReason == "" {
		t.Fatal("LastError() while serving the request = empty, want the reason the provider is not delivering yet")
	}
	if got := releasedStreams(); len(got) != 1 || got[0] != oldStream {
		t.Fatalf("released = %v, want exactly the old stream", got)
	}
	// createStream runs inside restart(), between releasing the old stream and
	// publishing the new one, so the counter above can be seen before the new
	// stream is in place.
	for s := fp.stream(); (s == nil || s == oldStream) && time.Now().Before(deadline); s = fp.stream() {
		time.Sleep(time.Millisecond)
	}
	if got := fp.stream(); got == nil || got == oldStream {
		t.Fatalf("Stream after the rebuild = %v, want a new one", got)
	}
}

// fakeClock is the time source the watchdog tests drive: every poll timeout
// moves it on, so a quiet stream reaches the watchdog deadline without the test
// waiting for real time.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// TestFrameWatchdogTimeout pins how the deadline is derived: frame times when
// the framerate is configured, the floor when it is not or when the framerate
// is so high that the frame times come out shorter than the floor.
func TestFrameWatchdogTimeout(t *testing.T) {
	fp := &FrameProvider{}
	if got := fp.frameWatchdogTimeout(); got != frameWatchdogFloor {
		t.Fatalf("frameWatchdogTimeout() without a framerate = %v, want the floor %v", got, frameWatchdogFloor)
	}

	fast := 30
	fp.Config.Framerate = &fast
	if got := fp.frameWatchdogTimeout(); got != frameWatchdogFloor {
		t.Fatalf("frameWatchdogTimeout() at %d fps = %v, want the floor %v", fast, got, frameWatchdogFloor)
	}

	slow := 1
	fp.Config.Framerate = &slow
	if want := frameWatchdogIntervals * time.Second; fp.frameWatchdogTimeout() != want {
		t.Fatalf("frameWatchdogTimeout() at %d fps = %v, want %v", slow, fp.frameWatchdogTimeout(), want)
	}

	zero := 0
	fp.Config.Framerate = &zero
	if got := fp.frameWatchdogTimeout(); got != frameWatchdogFloor {
		t.Fatalf("frameWatchdogTimeout() at 0 fps = %v, want the floor %v", got, frameWatchdogFloor)
	}
}

// TestARebuildAloneDoesNotReportHealthy pins the rule for every rebuild, not
// just the watchdog's: creating and starting a stream says nothing about
// whether frames will come, so the provider keeps reporting the outage until
// one does.
func TestARebuildAloneDoesNotReportHealthy(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)
	stubStreamCalls(t)

	wantErr := errors.New("vdo stream fd is broken")
	fp := &FrameProvider{
		state:              FrameProviderStateStarted,
		Stream:             &VdoStream{},
		stopCh:             make(chan struct{}),
		restartReq:         make(chan struct{}, 1),
		FrameStreamChannel: make(chan *VideoFrame, 1),
		newStream:          func() (*VdoStream, error) { return &VdoStream{}, nil },
	}
	atomic.StoreInt32(&fp.running, 1)
	defer stopAndWait(t, fp, nil)

	// What the poll loop does before it rebuilds: record why.
	fp.setLastError(wantErr)
	if err := fp.restart(); err != nil {
		t.Fatalf("restart() = %v, want nil", err)
	}

	if got := fp.State(); got != FrameProviderStateError {
		t.Fatalf("State() after a successful rebuild with no frame yet = %v, want %v", got, FrameProviderStateError)
	}
	if got := fp.LastError(); got != wantErr.Error() {
		t.Fatalf("LastError() after a successful rebuild = %q, want the reason that led to it, %q", got, wantErr.Error())
	}

	// A delivered frame is what clears it; the poll loop does that.
	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()
	select {
	case <-fp.FrameStreamChannel:
	case <-time.After(10 * time.Second):
		t.Fatal("no frame from the rebuilt stream")
	}
	deadline := time.Now().Add(10 * time.Second)
	for fp.State() != FrameProviderStateStarted && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := fp.State(); got != FrameProviderStateStarted {
		t.Fatalf("State() once a frame arrived = %v, want %v", got, FrameProviderStateStarted)
	}
	if got := fp.LastError(); got != "" {
		t.Fatalf("LastError() once a frame arrived = %q, want empty", got)
	}
	stopAndWait(t, fp, done)
}

// TestWatchdogRebuildsASilentStream pins the recovery a reported error cannot
// start: the stream is up, poll only ever times out, and nothing is wrong as
// far as the stream is concerned. The provider has to notice the silence,
// rebuild on the same backoff, and say why while it does.
func TestWatchdogRebuildsASilentStream(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)
	stubStreamCalls(t)

	clock := &fakeClock{now: time.Now()}
	nowFunc = clock.Now
	// Every poll timeout is a tenth of a second of silence, like the real
	// framePollTimeoutMs, until the test lets frames flow again.
	var framesFlow int32
	pollSyscall = func(fds []unix.PollFd, timeoutMs int) (int, error) {
		clock.advance(100 * time.Millisecond)
		if atomic.LoadInt32(&framesFlow) == 1 {
			fds[0].Revents = unix.POLLIN
			return 1, nil
		}
		return 0, nil
	}

	var created int32
	// Guarded: the poll goroutine writes them, this goroutine reads them.
	var seen sync.Mutex
	var errorAtRestart string
	var stateAtRestart FrameProviderState
	fp := &FrameProvider{
		state:              FrameProviderStateStarted,
		Stream:             &VdoStream{},
		stopCh:             make(chan struct{}),
		restartReq:         make(chan struct{}, 1),
		FrameStreamChannel: make(chan *VideoFrame, 1),
	}
	recorded := false
	fp.newStream = func() (*VdoStream, error) {
		// Written before the counter the test waits on, so seeing created != 0
		// means these are already there - the lock alone would let the reader
		// in between the increment and the writes.
		seen.Lock()
		if !recorded {
			recorded = true
			errorAtRestart = fp.LastError()
			stateAtRestart = fp.State()
		}
		seen.Unlock()
		atomic.AddInt32(&created, 1)
		return &VdoStream{}, nil
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()
	defer stopAndWait(t, fp, done)

	simulatedStart := clock.Now()
	deadline := time.Now().Add(20 * time.Second)
	for atomic.LoadInt32(&created) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if atomic.LoadInt32(&created) == 0 {
		t.Fatalf("the stream was never rebuilt after %v of simulated silence, watchdog timeout is %v",
			clock.Now().Sub(simulatedStart), fp.frameWatchdogTimeout())
	}
	seen.Lock()
	gotErr, gotState := errorAtRestart, stateAtRestart
	seen.Unlock()
	if !strings.Contains(gotErr, "no frame for") {
		t.Fatalf("LastError() while rebuilding = %q, want it to name the silence", gotErr)
	}
	if gotState != FrameProviderStateRestarting {
		t.Fatalf("State() while rebuilding = %v, want %v", gotState, FrameProviderStateRestarting)
	}

	// The rebuilt stream is still producing nothing, so the provider must not
	// claim to be healthy: only a delivered frame may clear the outage.
	deadline = time.Now().Add(10 * time.Second)
	for fp.State() != FrameProviderStateError && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := fp.State(); got != FrameProviderStateError {
		t.Fatalf("State() after a rebuild that still delivers nothing = %v, want %v", got, FrameProviderStateError)
	}
	if got := fp.LastError(); !strings.Contains(got, "no frame for") {
		t.Fatalf("LastError() after the rebuild = %q, want it to still name the silence", got)
	}

	// Once frames flow again the provider reports itself healthy. The stub
	// switches on a flag instead of being replaced: the poll goroutine is
	// reading pollSyscall the whole time.
	atomic.StoreInt32(&framesFlow, 1)
	deadline = time.Now().Add(10 * time.Second)
	for fp.State() != FrameProviderStateStarted && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := fp.State(); got != FrameProviderStateStarted {
		t.Fatalf("State() once frames arrive again = %v, want %v", got, FrameProviderStateStarted)
	}
	if got := fp.LastError(); got != "" {
		t.Fatalf("LastError() once frames arrive again = %q, want empty", got)
	}
}

// TestWatchdogLeavesALegitimateGapAlone pins the other half: a gap that stays
// inside the deadline is not a reason to tear a working stream down.
func TestWatchdogLeavesALegitimateGapAlone(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)
	stubStreamCalls(t)

	clock := &fakeClock{now: time.Now()}
	nowFunc = clock.Now

	// One frame, then silence that stops just short of the deadline, then a
	// frame again - repeatedly, so a watchdog that counted the total silence
	// instead of the gap since the last frame would fire too.
	var polls int32
	fp := &FrameProvider{
		state:              FrameProviderStateStarted,
		Stream:             &VdoStream{},
		stopCh:             make(chan struct{}),
		restartReq:         make(chan struct{}, 1),
		FrameStreamChannel: make(chan *VideoFrame, 1),
	}
	gap := fp.frameWatchdogTimeout() - time.Second
	pollSyscall = func(fds []unix.PollFd, timeoutMs int) (int, error) {
		if atomic.AddInt32(&polls, 1)%2 == 1 {
			clock.advance(gap)
			return 0, nil // a long but legitimate quiet stretch
		}
		fds[0].Revents = unix.POLLIN
		return 1, nil
	}

	var created int32
	fp.newStream = func() (*VdoStream, error) {
		atomic.AddInt32(&created, 1)
		return &VdoStream{}, nil
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()

	// Enough turns to cross the deadline several times over if the gap were
	// measured from anything but the last frame.
	deadline := time.Now().Add(10 * time.Second)
	for atomic.LoadInt32(&polls) < 20 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	stopAndWait(t, fp, done)

	if got := atomic.LoadInt32(&created); got != 0 {
		t.Fatalf("the stream was rebuilt %d time(s) while frames kept arriving within the deadline, want 0", got)
	}
}

// TestRestartCallbackIsSkippedWhenStopWins pins the contract of
// RestartCallback: it only runs when the new stream was really published. A
// Stop() that lands while the stream is being built makes setStream release it
// instead, and a callback then would see a nil Stream on a stopped provider.
func TestRestartCallbackIsSkippedWhenStopWins(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)
	stubStreamCalls(t)

	var released int32
	streamUnref = func(*VdoStream) { atomic.AddInt32(&released, 1) }

	var callbacks int32
	fp := &FrameProvider{
		state:      FrameProviderStateStarted,
		Stream:     &VdoStream{},
		stopCh:     make(chan struct{}),
		restartReq: make(chan struct{}, 1),
	}
	fp.RestartCallback = func() { atomic.AddInt32(&callbacks, 1) }
	fp.newStream = func() (*VdoStream, error) {
		// Stop() lands while the new stream is being built.
		fp.Stop()
		return &VdoStream{}, nil
	}
	atomic.StoreInt32(&fp.running, 1)

	if err := fp.restart(); err != nil {
		t.Fatalf("restart() = %v, want nil", err)
	}
	fp.wg.Wait()

	if got := atomic.LoadInt32(&callbacks); got != 0 {
		t.Fatalf("RestartCallback ran %d time(s) on a stopped provider with no published stream, want 0", got)
	}
	if got := fp.stream(); got != nil {
		t.Fatalf("Stream = %v, want nil after Stop()", got)
	}
	// The old stream and the one that could not be published are both released.
	if got := atomic.LoadInt32(&released); got != 2 {
		t.Fatalf("released %d stream(s), want 2 (the old one and the unpublished new one)", got)
	}
}

// TestRestartIsRefusedWithoutAPollLoop pins the corner cases of the exported
// Restart(): with no poll loop to serve the request - before Start and after
// Stop - it says so instead of rebuilding the stream in the caller's goroutine.
func TestRestartIsRefusedWithoutAPollLoop(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)
	stubStreamCalls(t)

	// Only createStream is counted: Stop() releases the stream itself, so a
	// release says nothing about what the refused calls did.
	var created int32
	original := &VdoStream{}
	fp := &FrameProvider{
		state:      FrameProviderStateInit,
		Stream:     original,
		stopCh:     make(chan struct{}),
		restartReq: make(chan struct{}, 1),
		newStream: func() (*VdoStream, error) {
			atomic.AddInt32(&created, 1)
			return &VdoStream{}, nil
		},
	}

	if err := fp.Restart(); err == nil {
		t.Fatal("Restart() before Start() = nil error, want an error: nothing would serve the request")
	}
	if got := atomic.LoadInt32(&created); got != 0 {
		t.Fatalf("Restart() before Start() built %d stream(s), want 0", got)
	}
	if got := fp.stream(); got != original {
		t.Fatalf("Stream = %v, want the refused Restart() to have left it alone", got)
	}

	atomic.StoreInt32(&fp.running, 1)
	// stopAndWait, not a bare Stop(): the release Stop() starts in the
	// background reads streamUnref, and stubStreamCalls restores it when the
	// test ends.
	stopAndWait(t, fp, nil)
	if err := fp.Restart(); err == nil {
		t.Fatal("Restart() after Stop() = nil error, want an error: a stopped provider is finished")
	}
	if got := atomic.LoadInt32(&created); got != 0 {
		t.Fatalf("the refused calls built %d stream(s), want 0", got)
	}
}

// TestStopDuringStartWins pins that Start() and Stop() cannot interleave: the
// provider ends up stopped, with its stream released exactly once and nothing
// reporting it as running. Stop() is triggered from inside createStream, which
// runs in the middle of Start.
func TestStopDuringStartWins(t *testing.T) {
	stubStreamCalls(t)

	var mu sync.Mutex
	var released []*VdoStream
	streamUnref = func(s *VdoStream) {
		mu.Lock()
		defer mu.Unlock()
		released = append(released, s)
	}

	built := &VdoStream{}
	fp := &FrameProvider{
		state:              FrameProviderStateInit,
		stopCh:             make(chan struct{}),
		FrameStreamChannel: make(chan *VideoFrame, 1),
	}
	fp.newStream = func() (*VdoStream, error) {
		// Stop() runs while Start is still working. It cannot finish until
		// Start gives up the lock, but its stopped flag is already set.
		go fp.Stop()
		for atomic.LoadInt32(&fp.stopped) == 0 {
			time.Sleep(time.Millisecond)
		}
		return built, nil
	}

	_ = fp.Start() // either outcome is fine; the state afterwards is not
	fp.wg.Wait()

	deadline := time.Now().Add(10 * time.Second)
	for fp.stream() != nil && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	if got := fp.State(); got != FrameProviderStateStopped {
		t.Fatalf("State() = %v, want %v (Stop must not be overwritten by the Start it raced)", got, FrameProviderStateStopped)
	}
	if fp.IsRunning() {
		t.Fatal("IsRunning() = true after Stop(), want false")
	}
	if got := fp.stream(); got != nil {
		t.Fatalf("Stream = %v, want nil", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(released) != 1 || released[0] != built {
		t.Fatalf("released = %v, want the one stream Start built, released exactly once", released)
	}
}

// TestStartRejectsASecondCall pins that a second Start cannot run a second poll
// goroutine over the same stream, and that a failed Start leaves the provider
// startable again instead of latching the running flag.
func TestStartRejectsASecondCall(t *testing.T) {
	stubStreamCalls(t)

	fp := &FrameProvider{
		state:              FrameProviderStateInit,
		Stream:             &VdoStream{},
		stopCh:             make(chan struct{}),
		FrameStreamChannel: make(chan *VideoFrame, 1),
	}
	if err := fp.Start(); err != nil {
		t.Fatalf("Start() = %v, want nil", err)
	}
	defer stopAndWait(t, fp, nil)

	if err := fp.Start(); err == nil {
		t.Fatal("second Start() = nil error, want an error instead of a second poll loop")
	}
	if got := fp.State(); got != FrameProviderStateStarted {
		t.Fatalf("State() after the rejected Start() = %v, want %v", got, FrameProviderStateStarted)
	}
}

// TestStartFailureLeavesTheProviderStartable pins the error path of Start: the
// provider reports the failure, does not pretend to be running, and a later
// Start can still succeed once the cause is gone.
func TestStartFailureLeavesTheProviderStartable(t *testing.T) {
	stubStreamCalls(t)

	wantErr := errors.New("vdo_stream_start failed")
	streamStart = func(*VdoStream) error { return wantErr }

	fp := &FrameProvider{
		state:              FrameProviderStateInit,
		Stream:             &VdoStream{},
		stopCh:             make(chan struct{}),
		FrameStreamChannel: make(chan *VideoFrame, 1),
		// Start drops the stream that refused to start, so the retry below
		// needs a fresh one.
		newStream: func() (*VdoStream, error) { return &VdoStream{}, nil },
	}
	if err := fp.Start(); !errors.Is(err, wantErr) {
		t.Fatalf("Start() = %v, want %v", err, wantErr)
	}
	if fp.IsRunning() {
		t.Fatal("IsRunning() = true after a failed Start(), want false")
	}
	if got := fp.State(); got != FrameProviderStateError {
		t.Fatalf("State() = %v, want %v", got, FrameProviderStateError)
	}
	if got, want := fp.LastError(), "start vdo stream: "+wantErr.Error(); got != want {
		t.Fatalf("LastError() = %q, want %q", got, want)
	}
	// The stream that refused to start was dropped, the same as in Restart.
	if got := fp.stream(); got != nil {
		t.Fatalf("Stream after a failed Start() = %v, want nil", got)
	}

	streamStart = func(*VdoStream) error { return nil }
	if err := fp.Start(); err != nil {
		t.Fatalf("Start() after the cause was fixed = %v, want nil", err)
	}
	stopAndWait(t, fp, nil)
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

// TestSkippedFramesDoNotRebuildAHealthyStream pins the fix for a regression the
// memmap change brought in: an empty frame (what ZipSkipModeEmpty sends for
// every skipped frame) and VDO_ERROR_NO_DATA (transient, per libvdo) were
// counted as unexpected frame errors, so maxConsecutiveFrameErrors of them in a
// row tore down a stream that was working. Neither may count. Empty frames
// also show the stream is alive, so they keep the watchdog quiet even when no
// real frame arrives for longer than it allows.
func TestSkippedFramesDoNotRebuildAHealthyStream(t *testing.T) {
	cases := map[string]*VideoFrame{
		"empty frame":       {}, // what GetVideoFrame returns: no error, Size 0
		"VDO_ERROR_NO_DATA": {Error: &VdoError{Code: VdoErrorCodeNoData}},
	}
	for name, skipped := range cases {
		t.Run(name, func(t *testing.T) {
			shrinkBackoff(t, time.Millisecond, time.Millisecond)
			stubStreamCalls(t)

			// One real frame, then nothing but skipped ones; the number is far
			// beyond maxConsecutiveFrameErrors.
			const skippedFrames = 10 * maxConsecutiveFrameErrors
			var calls int32
			streamFrame = func(*VdoStream) *VideoFrame {
				if atomic.AddInt32(&calls, 1) == 1 {
					return &VideoFrame{SequenceNbr: 1, Size: 1}
				}
				return skipped
			}

			var created int32
			fp := &FrameProvider{
				state:              FrameProviderStateStarted,
				Stream:             &VdoStream{},
				stopCh:             make(chan struct{}),
				restartReq:         make(chan struct{}, 1),
				FrameStreamChannel: make(chan *VideoFrame, 1),
				newStream: func() (*VdoStream, error) {
					atomic.AddInt32(&created, 1)
					return &VdoStream{}, nil
				},
			}
			atomic.StoreInt32(&fp.running, 1)

			done := make(chan struct{})
			go func() {
				fp.pollLoop()
				close(done)
			}()

			deadline := time.Now().Add(10 * time.Second)
			for atomic.LoadInt32(&calls) < skippedFrames && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			stopAndWait(t, fp, done)

			if got := atomic.LoadInt32(&calls); got < skippedFrames {
				t.Fatalf("only %d frames were read, want at least %d", got, skippedFrames)
			}
			if got := atomic.LoadInt32(&created); got != 0 {
				t.Fatalf("the stream was rebuilt %d time(s) for skipped frames, want 0", got)
			}
			if got := fp.LastError(); got != "" {
				t.Fatalf("LastError() = %q, want empty: a skipped frame is not an error", got)
			}
		})
	}
}

// TestEmptyFramesKeepTheWatchdogQuiet pins the watchdog half: a run of empty
// frames longer than the watchdog timeout is a working stream, not a silent
// one, so it is not rebuilt.
func TestEmptyFramesKeepTheWatchdogQuiet(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)
	stubStreamCalls(t)
	clock := &fakeClock{now: time.Now()}
	nowFunc = clock.Now

	fp := &FrameProvider{
		state:              FrameProviderStateStarted,
		Stream:             &VdoStream{},
		stopCh:             make(chan struct{}),
		restartReq:         make(chan struct{}, 1),
		FrameStreamChannel: make(chan *VideoFrame, 1),
	}
	// Every other poll is quiet and costs most of the watchdog timeout; the
	// others bring an empty frame. Only the empty frames keep the gap since
	// the last frame under the deadline.
	step := fp.frameWatchdogTimeout() - time.Second
	var polls int32
	pollSyscall = func(fds []unix.PollFd, timeoutMs int) (int, error) {
		if atomic.AddInt32(&polls, 1)%2 == 1 {
			clock.advance(step)
			return 0, nil
		}
		fds[0].Revents = unix.POLLIN
		return 1, nil
	}
	streamFrame = func(*VdoStream) *VideoFrame { return &VideoFrame{} } // empty: no error, Size 0
	var created int32
	fp.newStream = func() (*VdoStream, error) {
		atomic.AddInt32(&created, 1)
		return &VdoStream{}, nil
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()
	deadline := time.Now().Add(10 * time.Second)
	for atomic.LoadInt32(&polls) < 20 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	stopAndWait(t, fp, done)

	if got := atomic.LoadInt32(&created); got != 0 {
		t.Fatalf("the stream was rebuilt %d time(s) while empty frames kept arriving, want 0", got)
	}
	// They show the stream is alive, but there is nothing in them for the
	// consumer.
	if got := len(fp.FrameStreamChannel); got != 0 {
		t.Fatalf("%d empty frame(s) were handed to the consumer, want 0", got)
	}
}

// stubStatsCalls replaces the libvdo calls Stats makes; the defaults fail the
// test so an unexpected call cannot reach libvdo with a stand-in stream.
func stubStatsCalls(t *testing.T) {
	t.Helper()
	info, unref, read := streamInfo, mapUnref, readStreamStats
	t.Cleanup(func() { streamInfo, mapUnref, readStreamStats = info, unref, read })
	streamInfo = func(*VdoStream) (*VdoMap, error) {
		t.Fatal("unexpected GetInfo call")
		return nil, nil
	}
	mapUnref = func(*VdoMap) { t.Fatal("unexpected VdoMap.Unref call") }
	readStreamStats = func(*VdoMap) StreamStats {
		t.Fatal("unexpected read of the info map")
		return StreamStats{}
	}
}

// TestStatsReleasesTheInfoMap pins the leak fix: vdo_stream_get_info returns a
// map the caller owns, and Stats() never released it, so a health check that
// polls Stats() leaked one GObject per call.
func TestStatsReleasesTheInfoMap(t *testing.T) {
	stubStatsCalls(t)
	infoMap := &VdoMap{}
	streamInfo = func(*VdoStream) (*VdoMap, error) { return infoMap, nil }
	var released []*VdoMap
	mapUnref = func(m *VdoMap) { released = append(released, m) }
	readStreamStats = func(m *VdoMap) StreamStats {
		if len(released) != 0 {
			t.Fatal("the info map was released before it was read")
		}
		return StreamStats{Width: 640}
	}

	fp := &FrameProvider{Stream: &VdoStream{}, FrameStreamChannel: make(chan *VideoFrame, 1)}
	stats, err := fp.Stats()
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.StreamStats.Width != 640 {
		t.Fatalf("StreamStats.Width = %d, want 640 (read from the info map)", stats.StreamStats.Width)
	}
	if len(released) != 1 || released[0] != infoMap {
		t.Fatalf("released maps = %v, want exactly the one GetInfo returned", released)
	}
}

func TestStatsReleasesNothingWhenGetInfoFails(t *testing.T) {
	stubStatsCalls(t)
	wantErr := &VdoError{Code: VdoErrorCodeClosed}
	streamInfo = func(*VdoStream) (*VdoMap, error) { return nil, wantErr }
	// mapUnref and readStreamStats keep their failing defaults.

	fp := &FrameProvider{Stream: &VdoStream{}, FrameStreamChannel: make(chan *VideoFrame, 1)}
	if _, err := fp.Stats(); !errors.Is(err, wantErr) {
		t.Fatalf("Stats() error = %v, want %v", err, wantErr)
	}
}

// TestRestartRetriesAnswersWithoutAStream pins A5: during an outage Stats()
// has no stream to read and fails, which is exactly when the restart count is
// worth reading, so RestartRetries() must answer on its own.
func TestRestartRetriesAnswersWithoutAStream(t *testing.T) {
	fp := &FrameProvider{}
	fp.setLastError(errors.New("create vdo stream: interface down"))
	for i := 0; i < 3; i++ {
		fp.incRestartFailures()
	}
	if _, err := fp.Stats(); err == nil {
		t.Fatal("Stats() without a stream returned no error; the test no longer covers the outage case")
	}
	if got := fp.RestartRetries(); got != 3 {
		t.Fatalf("RestartRetries() = %d, want 3", got)
	}
	fp.resetRestartFailures()
	if got := fp.RestartRetries(); got != 0 {
		t.Fatalf("RestartRetries() after a frame = %d, want 0", got)
	}
}

// TestCurrentStreamFollowsThePollGoroutine pins A6: CurrentStream reads the
// field under the provider's lock, so it can run while the poll goroutine
// replaces and releases the stream (go test -race checks the locking), and it
// reports nil once the stream is gone.
func TestCurrentStreamFollowsThePollGoroutine(t *testing.T) {
	stubStreamCalls(t)
	first := &VdoStream{}
	fp := &FrameProvider{Stream: first}
	if got := fp.CurrentStream(); got != first {
		t.Fatalf("CurrentStream() = %p, want the stream the provider holds (%p)", got, first)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 1000; i++ {
			fp.closeStream()
			fp.setStream(&VdoStream{})
		}
		fp.closeStream()
	}()
	for {
		select {
		case <-done:
			if got := fp.CurrentStream(); got != nil {
				t.Fatalf("CurrentStream() after the stream was released = %p, want nil", got)
			}
			return
		default:
			_ = fp.CurrentStream()
		}
	}
}

// TestNoDataDoesNotKeepTheWatchdogQuiet is the mirror of
// TestEmptyFramesKeepTheWatchdogQuiet: VDO_ERROR_NO_DATA says nothing about
// whether the stream works, so a stream that answers nothing else must still be
// rebuilt by the watchdog. If NO_DATA counted as a frame, such a stream would
// keep reporting Started forever.
func TestNoDataDoesNotKeepTheWatchdogQuiet(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)
	stubStreamCalls(t)
	clock := &fakeClock{now: time.Now()}
	nowFunc = clock.Now

	fp := &FrameProvider{
		state:              FrameProviderStateStarted,
		Stream:             &VdoStream{},
		stopCh:             make(chan struct{}),
		restartReq:         make(chan struct{}, 1),
		FrameStreamChannel: make(chan *VideoFrame, 1),
	}
	// Same rhythm as the empty-frame test: a quiet poll that costs most of the
	// watchdog timeout, then a ready one - which only ever reads NO_DATA.
	step := fp.frameWatchdogTimeout() - time.Second
	var polls int32
	pollSyscall = func(fds []unix.PollFd, timeoutMs int) (int, error) {
		if atomic.AddInt32(&polls, 1)%2 == 1 {
			clock.advance(step)
			return 0, nil
		}
		fds[0].Revents = unix.POLLIN
		return 1, nil
	}
	streamFrame = func(*VdoStream) *VideoFrame {
		return &VideoFrame{Error: &VdoError{Code: VdoErrorCodeNoData}}
	}
	var created int32
	var seen sync.Mutex
	var errorAtRebuild string
	fp.newStream = func() (*VdoStream, error) {
		seen.Lock()
		if errorAtRebuild == "" {
			errorAtRebuild = fp.LastError()
		}
		seen.Unlock()
		atomic.AddInt32(&created, 1)
		return &VdoStream{}, nil
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()
	deadline := time.Now().Add(10 * time.Second)
	for atomic.LoadInt32(&created) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	stopAndWait(t, fp, done)

	if atomic.LoadInt32(&created) == 0 {
		t.Fatal("a stream that only answers NO_DATA was never rebuilt; the watchdog did not fire")
	}
	seen.Lock()
	defer seen.Unlock()
	if !strings.Contains(errorAtRebuild, "no frame for") {
		t.Fatalf("LastError() at the rebuild = %q, want the watchdog's reason", errorAtRebuild)
	}
}

// TestNoDataOnAReadableFdStillFiresTheWatchdog covers the path the alternating
// test above does not: poll keeps reporting the fd readable and every read says
// NO_DATA, so the loop never reaches the quiet-poll branch. The watchdog must
// still rebuild the stream.
func TestNoDataOnAReadableFdStillFiresTheWatchdog(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)
	stubStreamCalls(t) // poll always reports the fd readable
	shrinkNoDataPause(t, time.Microsecond)
	clock := &fakeClock{now: time.Now()}
	nowFunc = clock.Now

	fp := &FrameProvider{
		state:              FrameProviderStateStarted,
		Stream:             &VdoStream{},
		stopCh:             make(chan struct{}),
		restartReq:         make(chan struct{}, 1),
		FrameStreamChannel: make(chan *VideoFrame, 1),
	}
	step := fp.frameWatchdogTimeout() / 4
	streamFrame = func(*VdoStream) *VideoFrame {
		clock.advance(step)
		return &VideoFrame{Error: &VdoError{Code: VdoErrorCodeNoData}}
	}
	var created int32
	var seen sync.Mutex
	var errorAtRebuild string
	fp.newStream = func() (*VdoStream, error) {
		seen.Lock()
		if errorAtRebuild == "" {
			errorAtRebuild = fp.LastError()
		}
		seen.Unlock()
		atomic.AddInt32(&created, 1)
		return &VdoStream{}, nil
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for atomic.LoadInt32(&created) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	stopAndWait(t, fp, done)

	if atomic.LoadInt32(&created) == 0 {
		t.Fatal("a readable fd that only answers NO_DATA was never rebuilt; the watchdog did not fire")
	}
	seen.Lock()
	defer seen.Unlock()
	if !strings.Contains(errorAtRebuild, "no frame for") {
		t.Fatalf("LastError() at the rebuild = %q, want the watchdog's reason", errorAtRebuild)
	}
}

// TestNoDataOnAReadableFdDoesNotSpin pins the pause after NO_DATA: if poll
// keeps reporting the fd readable, the loop must not call libvdo at full speed.
func TestNoDataOnAReadableFdDoesNotSpin(t *testing.T) {
	stubStreamCalls(t)
	shrinkNoDataPause(t, 50*time.Millisecond)
	var reads int32
	streamFrame = func(*VdoStream) *VideoFrame {
		atomic.AddInt32(&reads, 1)
		return &VideoFrame{Error: &VdoError{Code: VdoErrorCodeNoData}}
	}
	fp := &FrameProvider{
		state:              FrameProviderStateStarted,
		Stream:             &VdoStream{},
		stopCh:             make(chan struct{}),
		restartReq:         make(chan struct{}, 1),
		FrameStreamChannel: make(chan *VideoFrame, 1),
		newStream:          func() (*VdoStream, error) { return &VdoStream{}, nil },
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()
	time.Sleep(200 * time.Millisecond)
	stopAndWait(t, fp, done)

	// About 4 reads at one per 50ms; without the pause it is many thousands.
	if got := atomic.LoadInt32(&reads); got < 1 || got > 20 {
		t.Fatalf("NO_DATA reads in 200ms = %d, want 1..20 (one per %s pause)", got, 50*time.Millisecond)
	}
}

func shrinkNoDataPause(t *testing.T, d time.Duration) {
	t.Helper()
	old := noDataPause
	t.Cleanup(func() { noDataPause = old })
	noDataPause = d
}

// TestRestartRequestBeforeARebuildIsCoveredByIt pins that a Restart() request
// queued before a rebuild creates its new stream is served by that rebuild. If
// it stayed queued, the loop would release the fresh stream before reading a
// single frame from it and wait out another, longer backoff.
func TestRestartRequestBeforeARebuildIsCoveredByIt(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)
	stubStreamCalls(t)

	fp := &FrameProvider{
		state:              FrameProviderStateStarted,
		Stream:             &VdoStream{},
		stopCh:             make(chan struct{}),
		restartReq:         make(chan struct{}, 1),
		FrameStreamChannel: make(chan *VideoFrame, 100),
	}
	// The first fd query fails, which starts a rebuild; a caller asks for a
	// restart at the same moment, so the request is queued before it.
	var fdCalls int32
	streamFd = func(*VdoStream) (int, error) {
		if atomic.AddInt32(&fdCalls, 1) == 1 {
			if err := fp.Restart(); err != nil {
				t.Errorf("Restart() = %v, want nil", err)
			}
			return 0, errors.New("fd gone")
		}
		return 7, nil
	}
	var reads int32
	streamFrame = func(*VdoStream) *VideoFrame {
		atomic.AddInt32(&reads, 1)
		return &VideoFrame{SequenceNbr: 1, Size: 1}
	}
	var created int32
	fp.newStream = func() (*VdoStream, error) {
		atomic.AddInt32(&created, 1)
		return &VdoStream{}, nil
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for atomic.LoadInt32(&reads) < 10 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	stopAndWait(t, fp, done)

	if got := atomic.LoadInt32(&reads); got < 10 {
		t.Fatalf("only %d frames were read from the rebuilt stream, want at least 10", got)
	}
	if got := atomic.LoadInt32(&created); got != 1 {
		t.Fatalf("streams created = %d, want 1: the queued request should have been covered by the rebuild", got)
	}
}

// TestEmptyFramesBetweenErrorsDoNotResetTheErrorCount pins that an empty frame
// does not undo the count of unexpected errors. The error path has no pause of
// its own; its CPU bound is that maxConsecutiveFrameErrors errors lead to a
// rebuild on the backoff. If every empty frame cleared the count, a readable fd
// that alternates errors with empty frames would spin the loop flat out, never
// rebuild the stream, and keep reporting Started.
func TestEmptyFramesBetweenErrorsDoNotResetTheErrorCount(t *testing.T) {
	shrinkBackoff(t, 50*time.Millisecond, 50*time.Millisecond)
	stubStreamCalls(t) // poll always reports the fd readable

	// One real frame so the provider starts out healthy, then three unexpected
	// errors and one empty frame, over and over.
	var reads int32
	streamFrame = func(*VdoStream) *VideoFrame {
		n := atomic.AddInt32(&reads, 1)
		switch {
		case n == 1:
			return &VideoFrame{SequenceNbr: 1, Size: 1}
		case n%4 == 1:
			return &VideoFrame{} // empty frame
		default:
			return &VideoFrame{Error: &VdoError{Code: VdoErrorCodeFailed}}
		}
	}
	var created int32
	fp := &FrameProvider{
		state:              FrameProviderStateStarted,
		Stream:             &VdoStream{},
		stopCh:             make(chan struct{}),
		restartReq:         make(chan struct{}, 1),
		FrameStreamChannel: make(chan *VideoFrame, 1),
		newStream: func() (*VdoStream, error) {
			atomic.AddInt32(&created, 1)
			return &VdoStream{}, nil
		},
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()
	time.Sleep(300 * time.Millisecond)
	stopAndWait(t, fp, done)

	if got := atomic.LoadInt32(&created); got == 0 {
		t.Errorf("the stream was never rebuilt; reads in 300ms = %d", atomic.LoadInt32(&reads))
	}
	// With a 50ms backoff after every 4 errors that is a few dozen reads;
	// spinning is hundreds of thousands.
	if got := atomic.LoadInt32(&reads); got > 1000 {
		t.Errorf("reads in 300ms = %d, want at most 1000: the loop is spinning", got)
	}
}

// TestRestartRequestDuringARebuildIsCoveredByIt closes the rest of the window
// TestRestartRequestBeforeARebuildIsCoveredByIt pins: a Restart() request that
// arrives while the new stream is being created - after the first drain, but
// before the stream is published, so the caller cannot have seen it - is also
// served by this rebuild instead of tearing the new stream down unread.
func TestRestartRequestDuringARebuildIsCoveredByIt(t *testing.T) {
	shrinkBackoff(t, time.Millisecond, time.Millisecond)
	stubStreamCalls(t)

	fp := &FrameProvider{
		state:              FrameProviderStateStarted,
		Stream:             &VdoStream{},
		stopCh:             make(chan struct{}),
		restartReq:         make(chan struct{}, 1),
		FrameStreamChannel: make(chan *VideoFrame, 100),
	}
	var fdCalls int32
	streamFd = func(*VdoStream) (int, error) {
		if atomic.AddInt32(&fdCalls, 1) == 1 {
			return 0, errors.New("fd gone")
		}
		return 7, nil
	}
	var reads int32
	streamFrame = func(*VdoStream) *VideoFrame {
		atomic.AddInt32(&reads, 1)
		return &VideoFrame{SequenceNbr: 1, Size: 1}
	}
	var created int32
	fp.newStream = func() (*VdoStream, error) {
		if atomic.AddInt32(&created, 1) == 1 {
			// The caller asks while the rebuild is creating the stream.
			if err := fp.Restart(); err != nil {
				t.Errorf("Restart() = %v, want nil", err)
			}
		}
		return &VdoStream{}, nil
	}
	atomic.StoreInt32(&fp.running, 1)

	done := make(chan struct{})
	go func() {
		fp.pollLoop()
		close(done)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for atomic.LoadInt32(&reads) < 10 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	stopAndWait(t, fp, done)

	if got := atomic.LoadInt32(&reads); got < 10 {
		t.Fatalf("only %d frames were read from the rebuilt stream, want at least 10", got)
	}
	if got := atomic.LoadInt32(&created); got != 1 {
		t.Fatalf("streams created = %d, want 1: the request made during the rebuild should have been covered by it", got)
	}
}

// TestStreamStatsFromMapReadsTheDocumentedKeys pins streamStatsFromMap against
// the stream info keys and types vdo-stream.h documents (ACAP SDK 12.4,
// /opt/axis/acapsdk/sysroots/aarch64/usr/include/vdo-stream.h), on a real
// VdoMap: libvdo does not convert between types, so a wrong key name or a
// getter of the wrong type reads the default and nothing else notices. Keys
// the header does not list, or lists with another name or type, are left out
// here; see the PR description.
func TestStreamStatsFromMapReadsTheDocumentedKeys(t *testing.T) {
	m := NewVdoMap()
	defer m.Unref()
	m.SetUint32("bitrate", 1)
	m.SetUint32("channel", 2)
	m.SetUint32("gop_length", 3)
	m.SetUint32("height", 4)
	m.SetBoolean("horizontal_flip", true)
	m.SetString("overlays", "text")
	m.SetUint32("qp.i", 5)
	m.SetUint32("qp.p", 6)
	m.SetUint32("rotation", 7)
	m.SetUint32("width", 8)
	m.SetInt64("statistics.duration", 9)
	m.SetUint32("statistics.framerate", 10)
	m.SetUint32("statistics.bitrate", 11)
	m.SetUint32("statistics.frame_count", 12)
	m.SetUint32("statistics.idrframe_count", 13)
	m.SetUint32("statistics.bit_count", 14)
	m.SetUint32("statistics.failed_frames", 15)
	m.SetUint64("statistics.accumulated_bytes", 16)
	m.SetUint64("statistics.accumulated_idrbytes", 17)

	got := streamStatsFromMap(m)
	want := map[string][2]any{
		"bitrate":                         {got.Bitrate, uint32(1)},
		"channel":                         {got.Channel, uint32(2)},
		"gop_length":                      {got.GOPLength, uint32(3)},
		"height":                          {got.Height, uint32(4)},
		"horizontal_flip":                 {got.HorizontalFlip, true},
		"overlays":                        {got.Overlays, "text"},
		"qp.i":                            {got.QPi, uint32(5)},
		"qp.p":                            {got.QPp, uint32(6)},
		"rotation":                        {got.Rotation, uint32(7)},
		"width":                           {got.Width, uint32(8)},
		"statistics.duration":             {got.StatisticsDuration, int64(9)},
		"statistics.framerate":            {got.StatisticsFramerate, uint32(10)},
		"statistics.bitrate":              {got.StatisticsBitrate, uint32(11)},
		"statistics.frame_count":          {got.StatisticsFrameCount, uint32(12)},
		"statistics.idrframe_count":       {got.StatisticsIDRFrameCount, uint32(13)},
		"statistics.bit_count":            {got.StatisticsBitCount, uint32(14)},
		"statistics.failed_frames":        {got.StatisticsFailedFrames, uint32(15)},
		"statistics.accumulated_bytes":    {got.StatisticsAccumulatedBytes, uint64(16)},
		"statistics.accumulated_idrbytes": {got.StatisticsAccumulatedIDRBytes, uint64(17)},
	}
	for key, pair := range want {
		if pair[0] != pair[1] {
			t.Errorf("%q read as %v (%T), want %v (%T)", key, pair[0], pair[0], pair[1], pair[1])
		}
	}
}

// TestEmptyFramesReportStartedOnlyWithoutPendingErrors pins when an empty frame
// may report Started. It proves the stream is running, but while unexpected
// errors are still counted it does not prove the stream is healthy, and a
// caller that only watches State() must not see Started then. With no error
// pending - a freshly rebuilt stream on a static scene - empty frames alone
// report Started.
func TestEmptyFramesReportStartedOnlyWithoutPendingErrors(t *testing.T) {
	cases := map[string]struct {
		frame       func(n int32) *VideoFrame
		wantStarted bool
	}{
		// Every stream, the rebuilt ones too, alternates an error with an
		// empty frame, so an error is always pending when an empty frame
		// comes; the rebuild after maxConsecutiveFrameErrors keeps happening.
		"errors between empty frames": {
			frame: func(n int32) *VideoFrame {
				if n%2 == 1 {
					return &VideoFrame{Error: &VdoError{Code: VdoErrorCodeFailed}}
				}
				return &VideoFrame{} // empty frame
			},
			wantStarted: false,
		},
		"only empty frames": {
			frame:       func(int32) *VideoFrame { return &VideoFrame{} },
			wantStarted: true,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			shrinkBackoff(t, time.Millisecond, time.Millisecond)
			stubStreamCalls(t)

			// The provider starts out the way a rebuild leaves it: Error.
			fp := &FrameProvider{
				state:              FrameProviderStateError,
				Stream:             &VdoStream{},
				stopCh:             make(chan struct{}),
				restartReq:         make(chan struct{}, 1),
				FrameStreamChannel: make(chan *VideoFrame, 1),
			}
			var reads, sawStarted, perStream int32
			fp.newStream = func() (*VdoStream, error) {
				atomic.StoreInt32(&perStream, 0) // each new stream starts over
				return &VdoStream{}, nil
			}
			streamFrame = func(*VdoStream) *VideoFrame {
				// Only the poll goroutine changes the state here, so this
				// sees what the previous read left behind.
				if fp.State() == FrameProviderStateStarted {
					atomic.StoreInt32(&sawStarted, 1)
				}
				atomic.AddInt32(&reads, 1)
				return tc.frame(atomic.AddInt32(&perStream, 1))
			}
			atomic.StoreInt32(&fp.running, 1)

			done := make(chan struct{})
			go func() {
				fp.pollLoop()
				close(done)
			}()
			deadline := time.Now().Add(5 * time.Second)
			for atomic.LoadInt32(&reads) < 50 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			stopAndWait(t, fp, done)

			if got := atomic.LoadInt32(&reads); got < 50 {
				t.Fatalf("only %d frames were read, want at least 50", got)
			}
			if got := atomic.LoadInt32(&sawStarted) == 1; got != tc.wantStarted {
				t.Fatalf("State() was Started at some read = %t, want %t", got, tc.wantStarted)
			}
		})
	}
}
