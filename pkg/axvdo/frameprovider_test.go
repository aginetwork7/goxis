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
				fp.incRestartRetries()
			}
		}()
	}
	wg.Wait()

	if got, want := fp.restartRetryCount(), goroutines*perGoroutine; got != want {
		t.Fatalf("restartRetryCount() = %d, want %d (increments were lost)", got, want)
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

	if err := fp.Restart(); !errors.Is(err, wantErr) {
		t.Fatalf("Restart() error = %v, want %v", err, wantErr)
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
	if _, err := fp.Stats(); err == nil {
		t.Fatal("Stats() = nil error, want an error reporting the missing stream")
	}
	fp.Stop()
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
	start, fd, frame, poll := streamStart, streamFd, streamFrame, pollSyscall
	t.Cleanup(func() { streamStart, streamFd, streamFrame, pollSyscall = start, fd, frame, poll })
	streamStart = func(*VdoStream) error { return nil }
	streamFd = func(*VdoStream) (int, error) { return 7, nil }
	streamFrame = func(*VdoStream) *VideoFrame { return &VideoFrame{SequenceNbr: 1} }
	pollSyscall = func(fds []unix.PollFd, timeoutMs int) (int, error) {
		fds[0].Revents = unix.POLLIN
		return 1, nil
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
			_ = fp.restartRetryCount()
			_ = fp.IsRunning()
		}
	}()
	defer func() {
		fp.Stop()
		<-done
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
	if got := fp.restartRetryCount(); got != 0 {
		t.Fatalf("restartRetryCount() after recovery = %d, want 0", got)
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

	if err := fp.Restart(); !errors.Is(err, wantErr) {
		t.Fatalf("Restart() error = %v, want %v", err, wantErr)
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
			return &VideoFrame{SequenceNbr: uint(n)}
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
	defer func() {
		fp.Stop()
		<-done
	}()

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
			return &VideoFrame{SequenceNbr: 1}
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
	defer func() {
		fp.Stop()
		<-done
	}()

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
	go func() { done <- fp.Restart() }()

	// Long enough for Restart to get past its two flag reads into the wait.
	time.Sleep(200 * time.Millisecond)
	fp.Stop()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Restart() after Stop() = %v, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Restart() did not return after Stop(): the backoff wait is not interruptible")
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
	fp.Stop()
	<-done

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
		// the next uncapped wait would be 2x this one, so half the expected
		// wait of slack is as much as can be allowed, and a loaded machine that
		// oversleeps that much fails here rather than silently passing.
		if gap > want[i]+want[i]/2 {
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
			defer func() {
				fp.Stop()
				<-done
			}()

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
		return &VideoFrame{SequenceNbr: uint(n)}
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
	defer func() {
		fp.Stop()
		<-done
	}()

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

	fp := &FrameProvider{
		state:  FrameProviderStateStarted,
		Stream: &VdoStream{},
		stopCh: make(chan struct{}),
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
		t.Fatal("Start() after Stop() = nil error, want an error reporting the missing stream")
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
	defer fp.Stop()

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
	if got := fp.LastError(); got != wantErr.Error() {
		t.Fatalf("LastError() = %q, want %q", got, wantErr.Error())
	}

	streamStart = func(*VdoStream) error { return nil }
	if err := fp.Start(); err != nil {
		t.Fatalf("Start() after the cause was fixed = %v, want nil", err)
	}
	fp.Stop()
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
