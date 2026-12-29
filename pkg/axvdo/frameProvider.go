package axvdo

import (
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cacsjep/goxis/pkg/axsyslog"
	"golang.org/x/sys/unix"
)

// FrameProviderState defines the possible states of a FrameProvider.
type FrameProviderState int

const (
	// FrameProviderStateError indicates the frame provider is currently not
	// delivering frames, and LastError says why. After a successful Start() the
	// poll loop is rebuilding the stream on the restart backoff and the provider
	// recovers on its own - nobody has to intervene. A rebuild that works is not
	// the end of it: the provider stays here until a frame actually arrives,
	// because a stream that was created and started can still produce nothing.
	// If Start() itself failed there is no poll loop running and nothing
	// retries: the caller has to call Start() again.
	FrameProviderStateError FrameProviderState = iota
	// FrameProviderStateStopped indicates the frame provider is stopped and not currently providing frames.
	FrameProviderStateStopped
	// FrameProviderStateStarted indicates the frame provider is actively
	// providing frames. After that, every failure moves the provider to
	// FrameProviderStateError and only a delivered frame brings it back -
	// rebuilding the stream alone does not, because a rebuilt stream can still
	// be silent.
	// The one exception is the first Start(): it enters this state as soon as
	// vdo_stream_start succeeds, before any frame has arrived, so that a caller
	// checking State() right after a successful Start() sees it started. If
	// that first stream never delivers a frame, the frame watchdog rebuilds it
	// after frameWatchdogTimeout (30s at least) and the provider then stays in
	// FrameProviderStateError until a frame arrives.
	FrameProviderStateStarted
	// FrameProviderStateRestarting indicates the frame provider is in the process of restarting.
	FrameProviderStateRestarting
	// FrameProviderStateInit indicates the frame provider is initialized but not yet started.
	FrameProviderStateInit
	// RestartFailuresBeforeWarning is the consecutive-failure count at which the
	// restart log escalates: every failed restart is logged, and from this many
	// in a row (the fourth failure and every one after it) the line changes from
	// a single-attempt note to a "still failing" warning. It is not a cap: the
	// provider never stops retrying by itself (see restartWithBackoff), because
	// an unattended camera has nobody to restart the application for it. The
	// state is already FrameProviderStateError from the first failure, so callers
	// see the problem before the log escalates.
	//
	// Tentative value, carried over from upstream Cacsjep/goxis, where the
	// constant was declared but never referenced; we found no measurement or spec
	// behind the 4, so it is not a tuned number.
	// Risk: too small and every short VDO maintenance blip is called a lasting
	// outage, too large and a real outage is only visible as a run of ordinary
	// failure lines that is easy to miss. Revisit once VDO recovery times have
	// been measured on a real camera. Confirmed by the owner on
	// 2026-12-23: keep this value for now, raise it for discussion if it bites.
	RestartFailuresBeforeWarning int = 4
)

// MaxRestartRetries is the old name of RestartFailuresBeforeWarning.
//
// Deprecated: it no longer bounds anything. Upstream Cacsjep/goxis declared it
// and never read it; we briefly used it as a give-up limit, and since the
// 2026-12-23 decision that the provider must recover on its own it only decides
// when the log escalates. Kept exported at the same value so code written
// against the old name still compiles - but code that read it as "attempts
// before the provider gives up" is now wrong, because it never gives up.
// Use RestartFailuresBeforeWarning.
const MaxRestartRetries = RestartFailuresBeforeWarning

// restartDelay and maxRestartDelay bound the restart backoff: the first attempt
// waits restartDelay, every further consecutive failure doubles the wait, and
// once it reaches maxRestartDelay the provider keeps retrying at that interval
// until Stop() runs or a frame arrives.
//
// Both are tentative values, not measured. restartDelay is upstream
// Cacsjep/goxis' inline 2s, with no measurement behind it; maxRestartDelay is
// our own pick for the 2026-12-23 requirement that the provider must recover
// without a human, and 30s is a guess at "slow enough not to hammer a camera
// that is busy, fast enough that nobody notices the outage is over late".
// Risk: a cap that is too large leaves the stream dark for up to that long after
// the camera is back; one that is too small keeps tearing down and rebuilding
// VDO streams against a camera that has not finished its maintenance restart.
// Revisit both once a real camera has been measured: how long a VDO maintenance
// restart actually takes, and how it reacts to vdo_stream_new during one.
// Confirmed by the owner on 2026-12-23: keep both values for now, raise them for
// discussion if they bite.
//
// They are vars rather than consts only so the tests can shrink them; nothing
// outside this package writes them.
var (
	restartDelay    = 2 * time.Second
	maxRestartDelay = 30 * time.Second
)

// maxConsecutiveFrameErrors is how many unexpected frame errors without a frame
// in between the poll loop takes before it rebuilds the stream. A single bad
// frame is skipped: an unexpected GetBuffer failure has already been retried
// maxGetFrameRetries times inside GetVideoFrame (a frame or memmap failure is
// reported straight away), and tearing the stream down costs about
// restartDelay worth of video.
// An empty frame and VDO_ERROR_NO_DATA are not errors and never count here;
// they do not reset the count either, only a frame with a payload does (see
// pollLoop).
//
// Tentative value, set by the owner on 2026-12-23 together with the "it must
// recover on its own" decision; there is no measurement behind the 4.
// Risk: too small and one unlucky burst of bad frames rebuilds the stream and
// drops roughly 2s of video; too large and a permanently broken stream keeps
// churning through failing reads for longer before it is replaced. Revisit once
// the real distribution of bad frames on a camera is known.
const maxConsecutiveFrameErrors = 4

// noDataPause is how long the poll loop waits after a read that still says
// VDO_ERROR_NO_DATA before it polls again. poll normally blocks until the next
// buffer, but if it kept reporting the fd readable while every read says
// NO_DATA, the loop would otherwise call libvdo at full speed until the
// watchdog rebuilds the stream. 10ms is a tenth of a frame time at 10fps and
// costs nothing when NO_DATA is the rare transient libvdo documents; there is
// no measurement behind it. A variable so tests can shorten it.
var noDataPause = 10 * time.Millisecond

// frameWatchdogIntervals and frameWatchdogFloor bound the frame watchdog: if no
// frame arrives for frameWatchdogIntervals frame times - at least
// frameWatchdogFloor - the poll loop rebuilds the stream, the same way it does
// for an error. Without it a stream that starts and then goes quiet without
// reporting anything is never rebuilt and the provider keeps reporting
// FrameProviderStateStarted.
//
// Tentative values under the owner's 2026-12-23 rule that the provider must
// recover on its own; there is no measurement behind either of them. 150 frame
// times is 5s at 30 fps and 150s at 1 fps; the floor also covers the case where
// Config.Framerate is not set, because the camera's own default is unknown here.
// Risk: too small and a legitimate gap rebuilds the stream for nothing and
// costs about restartDelay worth of video - dynamic framerate (Zipstream) can
// push the real interval well below the configured rate, which is why the
// multiplier is this generous; too large and a stream that died quietly stays
// dark for that long. Revisit once a camera has been measured: the longest
// legitimate gap between frames at the configured framerate, with dynamic
// framerate on and with it off.
const (
	frameWatchdogIntervals = 150
	frameWatchdogFloor     = 30 * time.Second
)

// nowFunc is time.Now; tests replace it to drive the frame watchdog without
// waiting for real time.
var nowFunc = time.Now

// frameWatchdogTimeout is how long this provider may go without a frame before
// the poll loop rebuilds the stream.
func (fp *FrameProvider) frameWatchdogTimeout() time.Duration {
	if framerate := fp.Config.Framerate; framerate != nil && *framerate > 0 {
		perFrame := time.Second / time.Duration(*framerate)
		if d := frameWatchdogIntervals * perFrame; d > frameWatchdogFloor {
			return d
		}
	}
	return frameWatchdogFloor
}

// backoffDelay returns how long to wait before the next restart attempt, given
// the number of consecutive restart failures so far. That count is
// restartFailures, the same number FrameProviderStats reports as RestartRetries
// and RestartFailuresBeforeWarning is compared against.
func backoffDelay(restartFailures int) time.Duration {
	d := restartDelay
	for i := 0; i < restartFailures && d < maxRestartDelay; i++ {
		d *= 2
	}
	if d > maxRestartDelay {
		return maxRestartDelay
	}
	return d
}

// FrameProvider encapsulates the management of video frame streaming, including starting, stopping, and restarting the stream.
type FrameProvider struct {
	Config VideoSteamConfiguration // Configuration for the video stream.
	// Stream is the current VDO stream. The poll goroutine replaces and releases
	// it, so it is nil while a restart has not managed to build a new one and
	// after Stop(); read it through State()/Stats() instead of dereferencing it,
	// and never hold on to the pointer - mu only guards the field, not the
	// lifetime of what it points at.
	//
	// Deprecated: reading the field directly races with the poll goroutine,
	// which writes it under a lock callers cannot take. Use CurrentStream. The
	// field stays exported so existing code still compiles.
	Stream  *VdoStream
	state   FrameProviderState // Current state of the frame provider.
	running int32              // Flag indicating whether the frame provider is actively running (atomic).
	stopped int32              // Flag to ensure Stop() only runs once (atomic).
	wg      sync.WaitGroup     // WaitGroup to track the frame fetching goroutine.
	// FrameStreamChannel delivers the video frames to the consumer. It is never
	// closed, not even by Stop(): the poll goroutine is its only sender, and a
	// consumer that still receives after Stop() would otherwise get nil frames.
	// So a consumer has to stop on a signal of its own (a context or done
	// channel), not by ranging over this channel - "for f := range
	// FrameStreamChannel" blocks forever once the provider has stopped.
	FrameStreamChannel chan *VideoFrame
	stopCh             chan struct{} // Channel to signal goroutine to stop.
	restartFailures    int           // Restart attempts since the last delivered frame; see RestartRetries.
	outReso            *VdoResolution
	frameProccessor    func([]byte) []byte
	// RestartCallback runs on the poll goroutine after a restart succeeded and
	// the new stream is published, so Stream is valid inside it. It does not run
	// for a failed restart. Keep it short: the poll loop is blocked meanwhile.
	RestartCallback func()
	// mu guards the fields that the poll goroutine writes while callers read them
	// from State()/Stats()/Stop(): Stream, state, restartFailures and lastError.
	// Releasing a stream also happens under the write lock (closeStream), so a
	// reader inside Stats() can never be in a cgo call on a freed stream.
	mu sync.RWMutex
	// lastErr is the error behind lastError. It is kept so that callers can
	// still match it with errors.Is/errors.As through Stats; LastError() stays
	// a string because it is what gets reported to a human.
	lastErr error
	// restartReq carries a rebuild request from the exported Restart() to the
	// poll goroutine, which is the only one allowed to release the stream it
	// reads. Room for one: a request that is already queued stands for every
	// later one too, so the sender never blocks and the loop never works
	// through a queue of identical rebuilds.
	restartReq chan struct{}
	lastError  string
	// newStream overrides how createStream builds a stream. Only tests set it;
	// nil means the real VDO stream is used.
	newStream func() (*VdoStream, error)
	// logger receives the restart diagnostics, injected through
	// NewFrameProvider the way axstorage.NewStorageProvider takes its logger.
	// On a camera stderr does not reach the system log, so without it these
	// lines are not visible there. nil falls back to the standard library log.
	logger *axsyslog.Syslog
}

// FrameProviderStats provides statistical information about the operation of a FrameProvider.
type FrameProviderStats struct {
	InternalChannelBufferLen int // The current length of the frame stream channel buffer.
	// RestartRetries is the number of restart attempts since the last frame was
	// delivered; a delivered frame resets it. It is the field the package calls
	// restartFailures internally; the exported name is kept as it was.
	RestartRetries int
	StreamStats    StreamStats // Statistics gathered from the video stream.
	// LastError is the text of the last error the poll goroutine hit, or "" when
	// the last frame was read successfully. See FrameProvider.LastError.
	LastError string
}

// NewFrameProvider initializes a new FrameProvider with the given configuration and application context.
// It prepares the frame provider for operation but does not start streaming frames until Start is called.
// l receives the provider's restart diagnostics (see restartFailed and
// restartWithBackoff); pass nil to have them written with the standard library
// log instead, as before l existed.
func NewFrameProvider(config VideoSteamConfiguration, l *axsyslog.Syslog) (*FrameProvider, error) {
	fp := &FrameProvider{
		logger:             l,
		Config:             config,
		state:              FrameProviderStateInit,
		FrameStreamChannel: make(chan *VideoFrame, 1),
		stopCh:             make(chan struct{}),
		restartReq:         make(chan struct{}, 1),
	}
	stream, err := fp.createStream()
	if err != nil {
		return nil, err
	}
	fp.setStream(stream)
	return fp, nil
}

// createStream initializes the video stream based on the FrameProvider's configuration.
// This is a helper method used internally by the FrameProvider.
func (fp *FrameProvider) createStream() (*VdoStream, error) {
	if fp.newStream != nil {
		return fp.newStream()
	}
	return NewVideoStreamFromConfig(fp.Config)
}

// CurrentStream returns the stream the provider is reading now, or nil while a
// restart has not managed to build one and after Stop(). It is the race-free
// way to read the deprecated Stream field. The lock only covers reading the
// field: the poll goroutine may release the stream at any moment after this
// returns (a restart, or Stop), so do not keep the pointer and do not call into
// it unless the provider is known not to be restarting - use State(), Stats(),
// LastError() and RestartRetries() for monitoring.
func (fp *FrameProvider) CurrentStream() *VdoStream {
	return fp.stream()
}

// stream returns the current stream, which is nil while a restart has not
// managed to create a new one.
func (fp *FrameProvider) stream() *VdoStream {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	return fp.Stream
}

// setStream publishes a stream and takes ownership of it: once Stop() has run
// nothing would ever release it, so it is released here instead of published.
// Only Restart calls it; Start publishes under its own lock.
func (fp *FrameProvider) setStream(stream *VdoStream) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	if atomic.LoadInt32(&fp.stopped) == 1 {
		// Stop() has already released whatever was there and its cleanup will
		// not run again, so publishing this one would leak it and leave a live
		// stream behind a provider the caller has stopped.
		streamUnref(stream)
		return
	}
	fp.Stream = stream
}

// closeStream releases the current stream and clears the field in one critical
// section. The Unref has to happen under the write lock: Stats() reads the
// pointer and makes its cgo call under the read lock, so releasing outside the
// lock would let it call into a stream that is already gone.
func (fp *FrameProvider) closeStream() {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	if fp.Stream != nil {
		streamUnref(fp.Stream)
		fp.Stream = nil
	}
}

// Start begins the frame streaming process, marking the FrameProvider as running and initiating the frame fetching loop.
// Once it has returned nil the poll loop keeps the stream alive on its own: an
// expected VDO error, a broken fd, a failing poll and a run of unexpected frame
// errors all rebuild the stream on the restart backoff (see restartWithBackoff).
// If Start itself fails, the provider moves to FrameProviderStateError and the
// error is returned; no poll loop is running then, so recovering is up to the
// caller - fix the cause and call Start again.
// Calling Start on a provider that is already running returns an error instead
// of starting a second poll loop, and so does calling it after Stop(): a
// stopped provider is finished, build a new one.
// Uses poll-based approach like Axis C examples for clean shutdown.
func (fp *FrameProvider) Start() error {
	// The whole startup runs under the write lock, and Stop() takes the same
	// lock to publish its flags. Without that, a Stop() landing between the
	// stopped check and wg.Add(1) would find an empty WaitGroup, release the
	// stream its cleanup goroutine is responsible for, and leave this call
	// starting a freed stream and overwriting the Stopped state.
	fp.mu.Lock()
	if atomic.LoadInt32(&fp.stopped) == 1 {
		fp.mu.Unlock()
		return errors.New("frame provider has been stopped, build a new one")
	}
	if !atomic.CompareAndSwapInt32(&fp.running, 0, 1) {
		fp.mu.Unlock()
		return errors.New("frame provider is already running")
	}

	// failLocked reports a startup failure and gives up the lock.
	failLocked := func(err error) error {
		atomic.StoreInt32(&fp.running, 0)
		fp.state = FrameProviderStateError
		fp.lastErr = err
		fp.lastError = err.Error()
		fp.mu.Unlock()
		return err
	}

	stream := fp.Stream
	if stream == nil {
		// A previous Start dropped the stream it could not start, or a restart
		// never managed to build one. Build a fresh one here, otherwise "fix
		// the cause and call Start again" could never recover.
		newStream, err := fp.createStream()
		if err != nil {
			return failLocked(fmt.Errorf("create vdo stream: %w", err))
		}
		fp.Stream = newStream
		stream = newStream
	}
	if err := streamStart(stream); err != nil {
		// A stream that refused to start never delivers frames, the same as in
		// Restart: drop it so the next Start builds a new one instead of
		// retrying this one forever.
		streamUnref(stream)
		fp.Stream = nil
		return failLocked(fmt.Errorf("start vdo stream: %w", err))
	}

	fp.state = FrameProviderStateStarted
	fp.lastErr = nil
	fp.lastError = ""
	// Registered before the lock goes: Stop() cannot reach its cleanup
	// goroutine until it has the lock, so that goroutine's wg.Wait() always
	// sees this poll loop.
	fp.wg.Add(1)
	fp.mu.Unlock()

	go func() {
		defer fp.wg.Done()
		fp.pollLoop()
	}()
	return nil
}

// pollLoop uses poll-based buffer retrieval like Axis C examples.
// Simple loop: poll with timeout, get buffer when data ready.
// Recovery is driven by errors: a missing stream, an unreadable fd, a poll
// error or error revent, an expected VDO error and a run of unexpected frame
// errors all rebuild the stream on the backoff. A stream that stops delivering
// frames without reporting anything is caught by the frame watchdog
// (frameWatchdogTimeout), because poll just keeps timing out there.
func (fp *FrameProvider) pollLoop() {

	// Unexpected frame errors since the last frame with a payload; only this
	// goroutine touches it.
	// This is not restartFailures: that one counts restart attempts.
	frameErrors := 0
	// When the last frame arrived, for the watchdog below. A stream that has
	// just been built gets the full timeout before it is called quiet.
	lastFrame := nowFunc()
	// restart rebuilds the stream and reports whether the loop should keep
	// going. The new stream starts with a clean slate, so neither the bad
	// frames nor the silence of the old one count against it.
	restart := func(reason string) bool {
		frameErrors = 0
		keepGoing := fp.restartWithBackoff(reason)
		lastFrame = nowFunc()
		return keepGoing
	}
	// frameArrived records that the stream delivered a frame with a payload.
	// That is the only thing that proves the stream works: clear the failure
	// counts, which is also what the backoff grows from, give the watchdog a
	// fresh deadline, and report Started - a rebuilt stream that produces
	// nothing stays in the error state. An empty frame only gives the watchdog
	// its fresh deadline, and reports Started while no error is pending (see
	// below).
	frameArrived := func() {
		lastFrame = nowFunc()
		frameErrors = 0
		fp.resetRestartFailures()
		fp.setLastError(nil)
		fp.setStateIfNotStopped(FrameProviderStateStarted)
	}
	// checkWatchdog rebuilds the stream once no frame has arrived for longer
	// than the watchdog allows, and reports whether the loop should keep going.
	// Both paths that bring no frame call it: a quiet poll, and a readable fd
	// whose read still says NO_DATA - if poll kept reporting the fd readable,
	// the quiet-poll branch alone would never be reached.
	checkWatchdog := func() bool {
		silence := nowFunc().Sub(lastFrame)
		if silence <= fp.frameWatchdogTimeout() {
			return true
		}
		err := fmt.Errorf("no frame for %s, more than the %s the watchdog allows at this framerate", silence.Round(time.Second), fp.frameWatchdogTimeout())
		fp.setLastError(err)
		return restart(err.Error())
	}

	for atomic.LoadInt32(&fp.running) == 1 {
		select {
		case <-fp.restartReq:
			// Somebody outside asked for a rebuild. It runs here because only
			// this goroutine may release the stream it is reading.
			// The reason is recorded like every other trigger's: the rebuild
			// leaves the provider in FrameProviderStateError until a frame
			// arrives, and State() without a reason would say nothing.
			fp.setLastError(errors.New("rebuilding the stream on request, no frame since"))
			if !restart("a Restart() request from the caller") {
				return
			}
			continue
		default:
		}

		stream := fp.stream()
		if stream == nil {
			// A previous restart failed to create a stream. Retry on the
			// backoff instead of dereferencing a nil stream.
			if !restart("no stream after a failed restart") {
				return
			}
			continue
		}

		fd, err := streamFd(stream)
		if err != nil {
			// A stream whose fd cannot be queried never delivers frames, so
			// rebuild it on the backoff rather than ask the same dead stream
			// again every 100ms.
			fp.setLastError(err)
			if !restart("the stream fd could not be read") {
				return
			}
			continue
		}

		ready, err := waitForFrame(fd, framePollTimeoutMs)
		if err != nil {
			// EINTR is retried inside waitForFrame, so what is left (EBADF,
			// EINVAL, ...) means the fd is unusable: only a new stream fixes
			// that, and continuing without one would spin at full speed.
			fp.setLastError(err)
			if !restart("polling the stream fd failed") {
				return
			}
			continue
		}
		if !ready {
			// The stream reports nothing at all: no frame, no error. Only the
			// time since the last frame can tell a quiet moment from a stream
			// that has silently died.
			if !checkWatchdog() {
				return
			}
			continue
		}

		video_frame := streamFrame(stream)
		if video_frame.Error == nil && video_frame.Size == 0 {
			// The encoder skipped this frame and sent it empty (ZipSkipModeEmpty);
			// GetVideoFrame returns that as a frame with Size 0, not an error.
			// The stream is working, so this counts as a frame for the health
			// state and the watchdog - with dynamic GOP the real frames can be
			// further apart than the watchdog allows - but there is nothing to
			// hand to the consumer. Counting it as an error would rebuild a
			// healthy stream after maxConsecutiveFrameErrors skipped frames.
			// It is not a full frameArrived(), though: it leaves frameErrors,
			// the restart failures and LastError alone. The error path below
			// has no pause and relies on frameErrors reaching the rebuild, so
			// an empty frame that cleared it would let a readable fd that
			// alternates errors with empty frames spin the loop flat out
			// while State() says Started.
			// For the same reason it reports Started only while no error is
			// pending: with errors still being counted, the stream runs but is
			// not known to be healthy, and State() must not say otherwise.
			// The state then stays what it was (Error after a rebuild) until a
			// frame with a payload or a rebuild clears frameErrors. Limit: a
			// rebuilt stream that has one stray error and then only empty
			// frames reports Error until its next frame with a payload.
			// Known limit: a stream that only ever sends empty frames is never
			// rebuilt; that was also true before the memmap change, when
			// GetBytes() did not fail on them.
			lastFrame = nowFunc()
			if frameErrors == 0 {
				fp.setStateIfNotStopped(FrameProviderStateStarted)
			}
			continue
		}
		if isNoDataError(video_frame.Error) {
			// Transient, per libvdo, and still there after GetVideoFrame's
			// retries: skip it and poll for the next buffer. It
			// neither counts towards a rebuild nor proves the stream works, so
			// a stream that answers nothing but NO_DATA is still caught by the
			// watchdog, checked here as well. The short pause keeps a fd that
			// stays readable without data from spinning the loop until then.
			if !checkWatchdog() || !fp.waitBeforeRestart(noDataPause) {
				return
			}
			continue
		}
		if video_frame.Error != nil {
			fp.setLastError(video_frame.Error)
			if video_frame.ErrorExpected {
				if !restart("the vdo stream asked for a restart") {
					return
				}
				continue
			}
			// An unexpected error is usually one bad frame, so skip it. Only a
			// run of them says the stream itself is gone, and then it gets the
			// same backoff restart as an expected error - otherwise the loop
			// would read the same broken stream forever without recovering.
			// The restart is also what bounds the CPU here, as this path does
			// not pause: errors that come back instantly get
			// maxConsecutiveFrameErrors quick turns of the loop, then a backoff
			// wait. That holds only because nothing but a frame with a payload
			// resets frameErrors - not an empty frame, not NO_DATA.
			frameErrors++
			if frameErrors < maxConsecutiveFrameErrors {
				continue
			}
			if !restart(fmt.Sprintf("%d unexpected frame errors without a frame in between", frameErrors)) {
				return
			}
			continue
		}

		frameArrived()
		select {
		case fp.FrameStreamChannel <- video_frame:
		case <-fp.stopCh:
			return
		default:
			// Channel full, drop frame
		}
	}
}

// pollSyscall is unix.Poll; tests replace it to exercise the EINTR path.
var pollSyscall = unix.Poll

// framePollTimeoutMs is how long one poll on the stream fd waits for a buffer,
// both in pollLoop and before GetVideoFrame retries GetBuffer. It bounds how
// long the loop can be away from its watchdog, restart requests and Stop().
// 100ms is the value pollLoop has always used; there is no measurement behind
// it. Risk: below one frame time (under 10fps) a retry poll can time out
// before the next buffer, and the frame then comes on the next turn of the
// loop instead.
const framePollTimeoutMs = 100

// Seams for the three VDO calls the restart/poll path makes on a stream.
// Production always runs the real ones; the tests in this package replace them
// so the restart state machine can be exercised without a camera - every one of
// these is a cgo call that would dereference a NULL VdoStream on a fake.
var (
	streamStart = (*VdoStream).Start
	streamFd    = (*VdoStream).GetFd
	streamFrame = GetVideoFrame
	streamUnref = (*VdoStream).Unref
)

// waitForFrame blocks until fd is readable or the poll timeout expires.
//
// poll(2) is not restarted after a signal even with SA_RESTART, so any signal
// delivered to this thread - the Go runtime's own preemption signal included -
// surfaces as EINTR. That is not a stream error, so it is retried here instead
// of being reported: otherwise an idle stream keeps showing "interrupted system
// call" in LastError/Stats.
func waitForFrame(fd int, timeoutMs int) (bool, error) {
	for {
		pollFds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
		n, err := pollSyscall(pollFds, timeoutMs)
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			return false, err
		}
		if n <= 0 {
			return false, nil
		}
		revents := pollFds[0].Revents
		if revents&unix.POLLIN != 0 {
			return true, nil
		}
		// A hung up or invalid fd is reported in revents, not as a syscall
		// error, and poll returns immediately every time: reporting it as an
		// error is what gets the stream rebuilt instead of spinning here.
		if revents&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
			return false, fmt.Errorf("vdo stream fd is broken, poll reported revents 0x%x", revents)
		}
		return false, nil
	}
}

// Stop halts the frame streaming process and releases resources.
// Cleanup happens in a background goroutine to avoid blocking.
// FrameStreamChannel is not closed; see the field for how a consumer stops.
// Like Axis C examples, we don't call vdo_stream_stop() - just unref.
// The poll-based loop will exit on next timeout (100ms max).
func (fp *FrameProvider) Stop() {
	if !atomic.CompareAndSwapInt32(&fp.stopped, 0, 1) {
		return
	}

	// Under the same lock Start() holds, so a startup in flight finishes - and
	// has registered its poll goroutine with fp.wg - before the cleanup below
	// can release the stream.
	fp.mu.Lock()
	atomic.StoreInt32(&fp.running, 0)
	fp.state = FrameProviderStateStopped
	fp.mu.Unlock()
	close(fp.stopCh)
	// NOTE: We don't call fp.Stream.Stop() - Axis C examples don't either.
	// The poll loop will exit on next timeout since running=0.

	// Cleanup in background - wait for goroutine then release the stream.
	// closeStream runs after wg.Wait(): a restart that was still in flight when
	// Stop() ran may have replaced the stream, and that newer one is the one to
	// free. It also clears Stream, so a late Stats()/Start() reports "no stream"
	// instead of calling into the released one.
	go func() {
		fp.wg.Wait()
		fp.closeStream()
	}()
}

// Restart asks the poll loop to rebuild the video stream and returns without
// waiting for the rebuild.
//
// Deprecated: the provider rebuilds the stream on its own whenever it has to
// (see Start), so there is normally nothing left to ask for. The method is kept
// because it used to be the way to force a rebuild, but it no longer does the
// work itself: a stream may only be released by the goroutine that reads it,
// otherwise the poll loop ends up in a cgo call on freed memory. The request is
// therefore handed to the poll loop and carried out there, on the usual
// backoff. The returned error only says whether the request was accepted, never
// whether the rebuild worked - State() and LastError() answer that.
//
// Behaviour in the corner cases:
//   - after Stop(): returns an error and queues nothing, a stopped provider is
//     finished and a new one has to be built;
//   - before a successful Start(), or after Start() failed: returns an error,
//     because no poll loop is running that could serve the request;
//   - while a request is already queued: returns nil without queueing a second
//     rebuild, the queued one stands for both;
//   - while a rebuild is under way, until its new stream is published: the
//     request is served by that rebuild, not by another one after it.
func (fp *FrameProvider) Restart() error {
	if atomic.LoadInt32(&fp.stopped) == 1 {
		return errors.New("frame provider has been stopped, build a new one")
	}
	if atomic.LoadInt32(&fp.running) != 1 {
		return errors.New("frame provider is not running, call Start first")
	}
	if fp.restartReq == nil {
		return errors.New("frame provider was not built by NewFrameProvider, it cannot take restart requests")
	}
	select {
	case fp.restartReq <- struct{}{}:
	default:
		// A rebuild is already queued and covers this request too.
	}
	return nil
}

// restart rebuilds the video stream after waiting out the backoff for the
// failures seen so far (see backoffDelay). The wait ends early when Stop()
// runs, and restart then does nothing.
// A rebuild that works leaves the provider in FrameProviderStateError with the
// error that led here: only a delivered frame proves the new stream is any
// better than the old one, and the poll loop reports Started there.
// It must only be called from the poll goroutine: it releases the stream that
// goroutine reads, and being single-threaded is what keeps two rebuilds from
// releasing the same stream twice. Callers outside go through Restart().
// Note: This is called from within the goroutine, so we don't use Stop() which would deadlock.
// Like Axis C examples, we don't call vdo_stream_stop() - just unref.
// If the stream cannot be recreated or started the provider is left in
// FrameProviderStateError with Stream == nil, and the poll loop keeps retrying
// on a longer backoff (see restartWithBackoff).
func (fp *FrameProvider) restart() error {
	if fp.State() == FrameProviderStateStopped {
		return nil
	}
	if atomic.LoadInt32(&fp.stopped) == 1 {
		return nil
	}
	if !fp.waitBeforeRestart(backoffDelay(fp.restartFailureCount())) {
		return nil
	}
	fp.setStateIfNotStopped(FrameProviderStateRestarting)
	restartFailures := fp.incRestartFailures()

	// A Restart() request queued by now is served by this rebuild. Left in the
	// channel, it would make the poll loop release the new stream before
	// reading a single frame from it. Should this rebuild fail, the loop
	// rebuilds again anyway, so the request is not lost.
	fp.dropRestartRequest()

	// The old stream is released before a new one is created, like the Axis C
	// examples. Clearing the field and releasing it happen in one critical
	// section, so Stats() either sees the old stream and finishes its call under
	// the read lock, or sees nil and reports that there is no stream.
	// NOTE: We don't call Stop() on the old stream - Axis C examples don't either.
	fp.closeStream()

	stream, err := fp.createStream()
	if err != nil {
		err = fmt.Errorf("create vdo stream: %w", err)
		fp.restartFailed(err, restartFailures)
		return err
	}

	// The new stream is published only once it has started. A stream that
	// refused to start never delivers frames, and until it is published no other
	// goroutine can hold the pointer, so releasing it here is safe.
	if err := streamStart(stream); err != nil {
		streamUnref(stream)
		err = fmt.Errorf("start vdo stream: %w", err)
		fp.restartFailed(err, restartFailures)
		return err
	}
	// Requests that came in while the stream was being created are served by
	// it too: until setStream publishes it, no caller can have seen this
	// stream, so none of them can be asking to replace it. Drained only now,
	// they would tear it down unread.
	fp.dropRestartRequest()
	fp.setStream(stream)
	if fp.stream() != stream {
		// Stop() ran while the new stream was being built, so setStream
		// released it instead of publishing it. There is no restart to
		// announce: RestartCallback is documented to see a valid Stream.
		return nil
	}
	// The state deliberately stays FrameProviderStateError with the reason that
	// led here: creating and starting a stream says nothing about whether it
	// will deliver frames, and the whole point of the watchdog is that a stream
	// can be up and silent. The poll loop reports Started again when a frame
	// arrives - that is the only evidence that the rebuild worked.
	fp.setStateIfNotStopped(FrameProviderStateError)

	if fp.RestartCallback != nil {
		fp.RestartCallback()
	}
	return nil
}

// dropRestartRequest discards a queued Restart() request, if there is one.
func (fp *FrameProvider) dropRestartRequest() {
	select {
	case <-fp.restartReq:
	default:
	}
}

// restartFailed records a failed restart attempt. The state goes to
// FrameProviderStateError on the first failure already, so a caller polling
// State()/LastError() sees the outage immediately. Every failure is logged at
// the same level; once they keep piling up the message changes from a
// single-attempt note to a "still failing" line, so a lasting outage can be
// told apart from one VDO maintenance blip by reading the log.
func (fp *FrameProvider) restartFailed(err error, restartFailures int) {
	fp.setLastError(err)
	fp.setStateIfNotStopped(FrameProviderStateError)
	next := backoffDelay(restartFailures)
	if restartFailures >= RestartFailuresBeforeWarning {
		fp.logf(axsyslog.LOG_ERR, "axvdo: frame provider restart failed %d times in a row, last error: %v; still retrying every %s", restartFailures, err, next)
		return
	}
	fp.logf(axsyslog.LOG_WARN, "axvdo: frame provider restart %d failed: %v; retrying in %s", restartFailures, err, next)
}

// logf writes a diagnostic line to the injected syslog, or with the standard
// library log when NewFrameProvider was given none.
func (fp *FrameProvider) logf(priority int, format string, a ...any) {
	if fp.logger == nil {
		log.Printf(format, a...)
		return
	}
	fp.logger.Log(priority, fmt.Sprintf(format, a...))
}

// waitBeforeRestart waits out the backoff, but returns false as soon as Stop()
// closes stopCh so a shutdown does not have to sit through a 30s sleep. The
// poll loop also uses it for the noDataPause.
func (fp *FrameProvider) waitBeforeRestart(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-fp.stopCh:
		return false
	}
}

// restartWithBackoff rebuilds the stream after a poll or frame error. reason
// says what made the loop give up on the current stream; it is logged here
// because LastError is cleared again as soon as the rebuilt stream delivers a
// frame, and without it the logs only show that a restart happened, not why.
// It never gives up on its own: every consecutive failure waits longer
// (backoffDelay) up to maxRestartDelay, and the provider keeps rebuilding the
// stream until Stop() runs or one of them works - a camera in the field has
// nobody to restart the application for it.
// The returned bool is "the poll loop may carry on"; it is false only once
// Stop() has run.
func (fp *FrameProvider) restartWithBackoff(reason string) bool {
	if atomic.LoadInt32(&fp.stopped) == 1 {
		return false
	}
	fp.logf(axsyslog.LOG_WARN, "axvdo: rebuilding the vdo stream: %s (last error: %s)", reason, fp.LastError())
	// restart records its own error, state and log line. A failure leaves
	// Stream nil and is retried on the next iteration.
	_ = fp.restart()
	return atomic.LoadInt32(&fp.stopped) == 0
}

// State returns the current state of the FrameProvider.
func (fp *FrameProvider) State() FrameProviderState {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	return fp.state
}

// setStateIfNotStopped is how the poll goroutine writes the state: Stop() sets
// the stopped flag before it writes FrameProviderStateStopped, so re-reading
// the flag under mu closes the window in which a restart finishing at the same
// moment would leave FrameProviderStateError on a provider the caller has
// already stopped.
func (fp *FrameProvider) setStateIfNotStopped(state FrameProviderState) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	if atomic.LoadInt32(&fp.stopped) == 1 {
		return
	}
	fp.state = state
}

// incRestartFailures counts one restart attempt and returns the new counter
// value. It runs before the attempt, so a restart that succeeds is counted too:
// only a delivered frame clears it, so a stream that was rebuilt but has not
// produced anything yet still backs off further if it fails again. (Nothing
// re-triggers a rebuild on its own while such a stream stays quiet - see the
// note on pollLoop.)
func (fp *FrameProvider) incRestartFailures() int {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	fp.restartFailures++
	return fp.restartFailures
}

func (fp *FrameProvider) resetRestartFailures() {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	fp.restartFailures = 0
}

// RestartRetries returns the number of restart attempts since the last frame
// was delivered, the same number FrameProviderStats.RestartRetries carries.
// Unlike Stats(), which needs a stream, it also answers during an outage -
// while restarts keep failing there is no stream, and that is when the count
// is non-zero and growing.
func (fp *FrameProvider) RestartRetries() int {
	return fp.restartFailureCount()
}

func (fp *FrameProvider) restartFailureCount() int {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	return fp.restartFailures
}

// IsRunning checks if the FrameProvider is currently active and streaming frames.
func (fp *FrameProvider) IsRunning() bool {
	return atomic.LoadInt32(&fp.running) == 1
}

func (fp *FrameProvider) setLastError(err error) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	fp.lastErr = err
	if err == nil {
		fp.lastError = ""
		return
	}
	fp.lastError = err.Error()
}

// LastError returns the text of the last error the poll goroutine ran into, or
// "" when no error has come since the last frame with a payload. It is set for every failure the
// loop survives (a failed poll, a bad frame, a failed restart) and cleared
// again when a frame with a payload arrives - not by an empty frame, which
// leaves the error counts alone too (see pollLoop), and not by a rebuild alone,
// which keeps the reason it was started for - so it answers "what is wrong
// right now", not "what went wrong since Start". VDO_ERROR_NO_DATA is
// transient and does not set it.
// It is a string rather than an error because it is read concurrently and only
// ever reported to a human or into FrameProviderStats.
func (fp *FrameProvider) LastError() string {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	return fp.lastError
}

// Stats gathers and returns statistical information about the frame provider's operation.
// While the provider has no stream - a restart that has not succeeded yet, or
// after Stop() - it returns nil and an error naming the last failure instead of
// statistics; State(), LastError() and RestartRetries() still work in that
// window.
func (fp *FrameProvider) Stats() (*FrameProviderStats, error) {
	// The read lock is held across GetInfo: closeStream releases the stream
	// under the write lock, so without this the pointer could be freed between
	// the nil check and the cgo call.
	fp.mu.RLock()
	stream := fp.Stream
	if stream == nil {
		lastErr := fp.lastErr
		fp.mu.RUnlock()
		if lastErr != nil {
			// Wrapped, so a caller can still match the VDO error or the errno
			// behind the outage with errors.Is/errors.As.
			return nil, fmt.Errorf("frame provider has no stream: %w", lastErr)
		}
		return nil, errors.New("frame provider has no stream")
	}
	m, err := streamInfo(stream)
	restartFailures := fp.restartFailures
	lastError := fp.lastError
	fp.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	// GetInfo hands over a new map ("VdoMap must unref by user"); without this
	// every Stats() call leaked one.
	defer mapUnref(m)

	return &FrameProviderStats{
		StreamStats:              readStreamStats(m),
		RestartRetries:           restartFailures,
		InternalChannelBufferLen: len(fp.FrameStreamChannel),
		LastError:                lastError,
	}, nil
}

// Seams for the libvdo calls Stats makes. Production always runs the real
// ones; the tests replace them to check the map is released.
var (
	streamInfo      = (*VdoStream).GetInfo
	mapUnref        = (*VdoMap).Unref
	readStreamStats = streamStatsFromMap
)

// streamStatsFromMap reads the stream statistics out of a vdo_stream_get_info
// map.
func streamStatsFromMap(m *VdoMap) StreamStats {
	return StreamStats{
		Bitrate:                       m.GetUint32("bitrate", 0),
		BufferType:                    m.GetString("buffer.type", ""),
		Channel:                       m.GetUint32("channel", 0),
		Format:                        m.GetUint32("format", 0),
		Framerate:                     m.GetUint32("framerate", 0),
		GOPLength:                     m.GetUint32("gop_length", 0),
		H26xIntraRefresh:              m.GetUint32("h26x.intra_refresh", 0),
		Height:                        m.GetUint32("height", 0),
		HorizontalFlip:                m.GetBoolean("horizontal_flip", false),
		ID:                            m.GetUint32("id", 0),
		InitialBitrate:                m.GetUint32("initial.bitrate", 0),
		InitialQPb:                    m.GetUint32("initial.qp.b", 0),
		InitialQPi:                    m.GetUint32("initial.qp.i", 0),
		InitialQPp:                    m.GetUint32("initial.qp.p", 0),
		Overlays:                      m.GetString("overlays", ""),
		Peers:                         m.GetUint32("peers", 0),
		QPb:                           m.GetUint32("qp.b", 0),
		QPi:                           m.GetUint32("qp.i", 0),
		QPp:                           m.GetUint32("qp.p", 0),
		Rotation:                      m.GetUint32("rotation", 0),
		Running:                       m.GetBoolean("running", false),
		SquarePixel:                   m.GetUint32("squarepixel", 0),
		StatisticsAccumulatedBytes:    m.GetUint64("statistics.accumulated_bytes", 0),
		StatisticsAccumulatedIDRBytes: m.GetUint64("statistics.accumulated_idrbytes", 0),
		StatisticsBitCount:            m.GetUint32("statistics.bit_count", 0),
		StatisticsBitrate:             m.GetUint32("statistics.bitrate", 0),
		StatisticsDuration:            m.GetInt64("statistics.duration", 0),
		StatisticsDynamicFramerate:    m.GetUint32("statistics.dynamic_framerate", 0),
		StatisticsFailedFrames:        m.GetUint32("statistics.failed_frames", 0),
		StatisticsFrameCount:          m.GetUint32("statistics.frame_count", 0),
		StatisticsFramerate:           m.GetUint32("statistics.framerate", 0),
		StatisticsIDRFrameCount:       m.GetUint32("statistics.idrframe_count", 0),
		StatisticsLastFrameTS:         m.GetUint64("statistics.last_frame_ts", 0),
		StatisticsReclaimCount:        m.GetUint32("statistics.reclaim_count", 0),
		Width:                         m.GetUint32("width", 0),
		ZipProfile:                    m.GetInt16("zip.profile", 0),
	}
}
