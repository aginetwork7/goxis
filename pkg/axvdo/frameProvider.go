package axvdo

import (
	"errors"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

// FrameProviderState defines the possible states of a FrameProvider.
type FrameProviderState int

const (
	// FrameProviderStateError indicates the frame provider is currently not
	// delivering frames: the stream failed and the poll loop is rebuilding it on
	// the restart backoff. The provider leaves this state on its own as soon as
	// a frame arrives again; it never needs an operator to restart it.
	FrameProviderStateError FrameProviderState = iota
	// FrameProviderStateStopped indicates the frame provider is stopped and not currently providing frames.
	FrameProviderStateStopped
	// FrameProviderStateStarted indicates the frame provider is actively providing frames.
	FrameProviderStateStarted
	// FrameProviderStateRestarting indicates the frame provider is in the process of restarting.
	FrameProviderStateRestarting
	// FrameProviderStateInit indicates the frame provider is initialized but not yet started.
	FrameProviderStateInit
	// RestartFailuresBeforeWarning is how many consecutive restart failures are
	// tolerated before the log escalates from one line per attempt to a "still
	// failing" warning. It is not a cap: the provider never stops retrying by
	// itself (see restartWithBackoff), because an unattended camera has nobody
	// to restart the application for it. The state is already
	// FrameProviderStateError from the first failure, so callers see the problem
	// before the log escalates.
	//
	// Tentative value, carried over from upstream Cacsjep/goxis, where the
	// constant was declared but never referenced; we found no measurement or spec
	// behind the 4, so it is not a tuned number.
	// Risk: too small and every short VDO maintenance blip logs a warning, too
	// large and a real outage stays quiet for minutes. Revisit once VDO recovery
	// times have been measured on a real camera. Confirmed by the owner on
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

// maxConsecutiveFrameErrors is how many unexpected frame errors in a row the
// poll loop takes before it rebuilds the stream. A single bad frame is skipped:
// GetVideoFrame has already retried it internally, and tearing the stream down
// costs about restartDelay worth of video.
//
// Tentative value, set by the owner on 2026-12-23 together with the "it must
// recover on its own" decision; there is no measurement behind the 4.
// Risk: too small and one unlucky burst of bad frames rebuilds the stream and
// drops roughly 2s of video; too large and a permanently broken stream keeps
// churning through failing reads for longer before it is replaced. Revisit once
// the real distribution of bad frames on a camera is known.
const maxConsecutiveFrameErrors = 4

// backoffDelay returns how long to wait before the next restart attempt, given
// the number of consecutive failures so far.
func backoffDelay(failures int) time.Duration {
	d := restartDelay
	for i := 0; i < failures && d < maxRestartDelay; i++ {
		d *= 2
	}
	if d > maxRestartDelay {
		return maxRestartDelay
	}
	return d
}

// FrameProvider encapsulates the management of video frame streaming, including starting, stopping, and restarting the stream.
type FrameProvider struct {
	Config             VideoSteamConfiguration // Configuration for the video stream.
	Stream             *VdoStream              // Internal video stream reference.
	state              FrameProviderState      // Current state of the frame provider.
	running            int32                   // Flag indicating whether the frame provider is actively running (atomic).
	stopped            int32                   // Flag to ensure Stop() only runs once (atomic).
	wg                 sync.WaitGroup          // WaitGroup to track the frame fetching goroutine.
	FrameStreamChannel chan *VideoFrame        // Channel for delivering video frames to consumers.
	stopCh             chan struct{}           // Channel to signal goroutine to stop.
	restartRetries     int                     // Counter for the number of restart attempts.
	outReso            *VdoResolution
	frameProccessor    func([]byte) []byte
	RestartCallback    func() // Callback function to be called when the frame provider is restarted
	// mu guards the fields that the poll goroutine writes while callers read them
	// from State()/Stats()/Stop(): Stream, state, restartRetries and lastError.
	mu        sync.RWMutex
	lastError string
	// newStream overrides how createStream builds a stream. Only tests set it;
	// nil means the real VDO stream is used.
	newStream func() (*VdoStream, error)
}

// FrameProviderStats provides statistical information about the operation of a FrameProvider.
type FrameProviderStats struct {
	InternalChannelBufferLen int         // The current length of the frame stream channel buffer.
	RestartRetries           int         // The number of restart attempts made since the last successful start.
	StreamStats              StreamStats // Statistics gathered from the video stream.
	LastError                string
}

// NewFrameProvider initializes a new FrameProvider with the given configuration and application context.
// It prepares the frame provider for operation but does not start streaming frames until Start is called.
func NewFrameProvider(config VideoSteamConfiguration) (*FrameProvider, error) {
	fp := &FrameProvider{
		Config:             config,
		state:              FrameProviderStateInit,
		FrameStreamChannel: make(chan *VideoFrame, 1),
		stopCh:             make(chan struct{}),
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

// stream returns the current stream, which is nil while a restart has not
// managed to create a new one.
func (fp *FrameProvider) stream() *VdoStream {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	return fp.Stream
}

func (fp *FrameProvider) setStream(stream *VdoStream) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	fp.Stream = stream
}

// Start begins the frame streaming process, marking the FrameProvider as running and initiating the frame fetching loop.
// If an error occurs while starting the stream, the provider moves to FrameProviderStateError and the error is returned.
// Handles automatic restart in case of an expected Vdo error.
// Uses poll-based approach like Axis C examples for clean shutdown.
func (fp *FrameProvider) Start() error {
	stream := fp.stream()
	if stream == nil {
		err := errors.New("frame provider has no stream to start")
		fp.setState(FrameProviderStateError)
		fp.setLastError(err)
		return err
	}
	if err := streamStart(stream); err != nil {
		fp.setState(FrameProviderStateError)
		fp.setLastError(err)
		return err
	}

	atomic.StoreInt32(&fp.running, 1)
	fp.setState(FrameProviderStateStarted)
	fp.setLastError(nil)

	fp.wg.Add(1)
	go func() {
		defer fp.wg.Done()
		fp.pollLoop()
	}()
	return nil
}

// pollLoop uses poll-based buffer retrieval like Axis C examples.
// Simple loop: poll with timeout, get buffer when data ready.
func (fp *FrameProvider) pollLoop() {
	const pollTimeoutMs = 100

	// Unexpected frame errors seen in a row; only this goroutine touches it.
	frameErrors := 0

	for atomic.LoadInt32(&fp.running) == 1 {
		stream := fp.stream()
		if stream == nil {
			// A previous restart failed to create a stream. Retry on the
			// backoff instead of dereferencing a nil stream.
			if !fp.restartWithBackoff() {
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
			if !fp.restartWithBackoff() {
				return
			}
			continue
		}

		ready, err := waitForFrame(fd, pollTimeoutMs)
		if err != nil {
			// EINTR is retried inside waitForFrame, so what is left (EBADF,
			// EINVAL, ...) means the fd is unusable: only a new stream fixes
			// that, and continuing without one would spin at full speed.
			fp.setLastError(err)
			if !fp.restartWithBackoff() {
				return
			}
			continue
		}
		if !ready {
			continue
		}

		video_frame := streamFrame(stream)
		if video_frame.Error != nil {
			fp.setLastError(video_frame.Error)
			if video_frame.ErrorExpected {
				// The restart hands out a fresh stream, so the bad frames of
				// the old one must not count against it.
				frameErrors = 0
				if !fp.restartWithBackoff() {
					return
				}
				continue
			}
			// An unexpected error is usually one bad frame, so skip it. Only a
			// run of them says the stream itself is gone, and then it gets the
			// same backoff restart as an expected error - otherwise the loop
			// would read the same broken stream forever without recovering.
			// The restart also bounds the CPU: a stream that fails instantly
			// gets at most maxConsecutiveFrameErrors quick turns of the loop
			// before the next backoff wait, so it cannot spin a core.
			frameErrors++
			if frameErrors < maxConsecutiveFrameErrors {
				continue
			}
			frameErrors = 0
			if !fp.restartWithBackoff() {
				return
			}
			continue
		}

		// A delivered frame means the stream is healthy again: clear the
		// failure counts, which is also what the backoff grows from.
		frameErrors = 0
		fp.resetRestartRetries()
		fp.setLastError(nil)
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

// Seams for the three VDO calls the restart/poll path makes on a stream.
// Production always runs the real ones; the tests in this package replace them
// so the restart state machine can be exercised without a camera - every one of
// these is a cgo call that would dereference a NULL VdoStream on a fake.
var (
	streamStart = (*VdoStream).Start
	streamFd    = (*VdoStream).GetFd
	streamFrame = GetVideoFrame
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
		return pollFds[0].Revents&unix.POLLIN != 0, nil
	}
}

// Stop halts the frame streaming process and releases resources.
// Cleanup happens in a background goroutine to avoid blocking.
// Like Axis C examples, we don't call vdo_stream_stop() - just unref.
// The poll-based loop will exit on next timeout (100ms max).
func (fp *FrameProvider) Stop() {
	if !atomic.CompareAndSwapInt32(&fp.stopped, 0, 1) {
		return
	}

	atomic.StoreInt32(&fp.running, 0)
	fp.setState(FrameProviderStateStopped)
	close(fp.stopCh)
	// NOTE: We don't call fp.Stream.Stop() - Axis C examples don't either.
	// The poll loop will exit on next timeout since running=0.

	// Cleanup in background - wait for goroutine then Unref.
	// The stream is read after wg.Wait(): a restart that was still in flight when
	// Stop() ran may have replaced it, and that newer stream is the one to free.
	go func() {
		fp.wg.Wait()
		if stream := fp.stream(); stream != nil {
			stream.Unref()
		}
	}()
}

// Restart attempts to restart the video stream, after waiting out the backoff
// for the failures seen so far (see backoffDelay). The wait ends early when
// Stop() runs, and Restart then does nothing.
// Note: This is called from within the goroutine, so we don't use Stop() which would deadlock.
// Like Axis C examples, we don't call vdo_stream_stop() - just unref.
// If the stream cannot be recreated or started the provider is left in
// FrameProviderStateError with Stream == nil, and the poll loop keeps retrying
// on a longer backoff (see restartWithBackoff).
func (fp *FrameProvider) Restart() error {
	if fp.State() == FrameProviderStateStopped {
		return nil
	}
	if atomic.LoadInt32(&fp.stopped) == 1 {
		return nil
	}
	if !fp.waitBeforeRestart(backoffDelay(fp.restartRetryCount())) {
		return nil
	}
	fp.setStateIfNotStopped(FrameProviderStateRestarting)
	failures := fp.incRestartRetries()

	// The old stream is released before a new one is created, like the Axis C
	// examples. Clear fp.Stream first: once Unref has run the object is gone, so
	// Stop()/Stats() on another goroutine would otherwise reach freed memory, and
	// if createStream fails there is no stream to hand out at all.
	// NOTE: We don't call Stop() on the old stream - Axis C examples don't either.
	old := fp.stream()
	fp.setStream(nil)
	if old != nil {
		old.Unref()
	}

	stream, err := fp.createStream()
	if err != nil {
		fp.restartFailed(err, failures)
		return err
	}
	fp.setStream(stream)

	defer func() {
		if fp.RestartCallback != nil {
			fp.RestartCallback()
		}
	}()

	if err := streamStart(stream); err != nil {
		// A stream that refused to start never delivers frames, so drop it
		// instead of leaving the poll loop polling a dead fd: the nil-stream
		// branch then retries on the backoff.
		fp.setStream(nil)
		stream.Unref()
		fp.restartFailed(err, failures)
		return err
	}
	fp.setStateIfNotStopped(FrameProviderStateStarted)
	fp.setLastError(nil)
	return nil
}

// restartFailed records a failed restart attempt. The state goes to
// FrameProviderStateError on the first failure already, so a caller polling
// State()/LastError() sees the outage immediately; the log escalates only once
// the failures keep piling up, to keep a single VDO maintenance blip quiet.
func (fp *FrameProvider) restartFailed(err error, failures int) {
	fp.setLastError(err)
	fp.setStateIfNotStopped(FrameProviderStateError)
	next := backoffDelay(failures)
	if failures >= RestartFailuresBeforeWarning {
		log.Printf("axvdo: frame provider restart failed %d times in a row, last error: %v; still retrying every %s", failures, err, next)
		return
	}
	log.Printf("axvdo: frame provider restart %d failed: %v; retrying in %s", failures, err, next)
}

// waitBeforeRestart waits out the backoff, but returns false as soon as Stop()
// closes stopCh so a shutdown does not have to sit through a 30s sleep.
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

// restartWithBackoff restarts the stream after a poll or frame error. It never
// gives up on its own: every consecutive failure waits longer (backoffDelay) up
// to maxRestartDelay, and the provider keeps trying until Stop() runs or a
// frame arrives - a camera in the field has nobody to restart the application
// for it. It returns false only once Stop() has run, so the poll loop exits.
func (fp *FrameProvider) restartWithBackoff() bool {
	if atomic.LoadInt32(&fp.stopped) == 1 {
		return false
	}
	// Restart records its own error, state and log line. A failure leaves
	// Stream nil and is retried on the next iteration.
	_ = fp.Restart()
	return atomic.LoadInt32(&fp.stopped) == 0
}

// State returns the current state of the FrameProvider.
func (fp *FrameProvider) State() FrameProviderState {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	return fp.state
}

func (fp *FrameProvider) setState(state FrameProviderState) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	fp.state = state
}

// setStateIfNotStopped is setState for the writes the poll goroutine makes:
// Stop() sets the stopped flag before it writes FrameProviderStateStopped, so
// re-reading the flag under mu closes the window in which a restart finishing
// at the same moment would leave FrameProviderStateError on a provider the
// caller has already stopped.
func (fp *FrameProvider) setStateIfNotStopped(state FrameProviderState) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	if atomic.LoadInt32(&fp.stopped) == 1 {
		return
	}
	fp.state = state
}

// incRestartRetries counts one restart attempt and returns the new counter value.
func (fp *FrameProvider) incRestartRetries() int {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	fp.restartRetries++
	return fp.restartRetries
}

func (fp *FrameProvider) resetRestartRetries() {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	fp.restartRetries = 0
}

func (fp *FrameProvider) restartRetryCount() int {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	return fp.restartRetries
}

// IsRunning checks if the FrameProvider is currently active and streaming frames.
func (fp *FrameProvider) IsRunning() bool {
	return atomic.LoadInt32(&fp.running) == 1
}

func (fp *FrameProvider) setLastError(err error) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	if err == nil {
		fp.lastError = ""
		return
	}
	fp.lastError = err.Error()
}

func (fp *FrameProvider) LastError() string {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	return fp.lastError
}

// Stats gathers and returns statistical information about the frame provider's operation.
func (fp *FrameProvider) Stats() (*FrameProviderStats, error) {
	stream := fp.stream()
	if stream == nil {
		return nil, errors.New("frame provider has no stream, last error: " + fp.LastError())
	}
	m, err := stream.GetInfo()
	if err != nil {
		return nil, err
	}
	stats := StreamStats{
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

	return &FrameProviderStats{
		StreamStats:              stats,
		RestartRetries:           fp.restartRetryCount(),
		InternalChannelBufferLen: len(fp.FrameStreamChannel),
		LastError:                fp.LastError(),
	}, nil
}
