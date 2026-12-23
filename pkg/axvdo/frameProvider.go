package axvdo

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

// FrameProviderState defines the possible states of a FrameProvider.
type FrameProviderState int

const (
	// FrameProviderStateError indicates an error state where the frame provider cannot recover without intervention.
	FrameProviderStateError FrameProviderState = iota
	// FrameProviderStateStopped indicates the frame provider is stopped and not currently providing frames.
	FrameProviderStateStopped
	// FrameProviderStateStarted indicates the frame provider is actively providing frames.
	FrameProviderStateStarted
	// FrameProviderStateRestarting indicates the frame provider is in the process of restarting.
	FrameProviderStateRestarting
	// FrameProviderStateInit indicates the frame provider is initialized but not yet started.
	FrameProviderStateInit
	// MaxRestartRetries defines the maximum number of restart attempts for the frame provider before entering an error state.
	//
	// Value origin: carried over from upstream Cacsjep/goxis, where the constant
	// was declared but never referenced. We found no measurement or spec behind
	// the 4, so treat it as an inherited default rather than a tuned value.
	// Risk: together with restartDelay the provider gives up after about
	// 4 x 2s = 8s. If a camera needs longer than that to come back from a VDO
	// maintenance restart, the provider stops in FrameProviderStateError instead
	// of recovering on its own and the caller has to build a new FrameProvider.
	// Revisit once VDO recovery times have been measured on a real camera.
	MaxRestartRetries int = 4
)

// restartDelay is how long Restart waits before it recreates the stream.
//
// Value origin: carried over from upstream Cacsjep/goxis, where the same 2s sat
// inline in Restart; we found no measurement behind it either. Risk: too short
// and a maintenance restart burns the whole retry budget before VDO is back, too
// long and recovery is needlessly slow. Revisit together with MaxRestartRetries.
const restartDelay = 2 * time.Second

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
	if err := stream.Start(); err != nil {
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

	for atomic.LoadInt32(&fp.running) == 1 {
		stream := fp.stream()
		if stream == nil {
			// A previous restart failed to create a stream. Retry on the same
			// budget instead of dereferencing a nil stream.
			if !fp.restartOrGiveUp() {
				return
			}
			continue
		}

		fd, err := stream.GetFd()
		if err != nil {
			fp.setLastError(err)
			time.Sleep(time.Millisecond * pollTimeoutMs)
			continue
		}

		ready, err := waitForFrame(fd, pollTimeoutMs)
		if err != nil {
			fp.setLastError(err)
			continue
		}
		if !ready {
			continue
		}

		video_frame := GetVideoFrame(stream)
		if video_frame.Error != nil {
			fp.setLastError(video_frame.Error)
			if video_frame.ErrorExpected && !fp.restartOrGiveUp() {
				return
			}
			continue
		}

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

// Restart attempts to restart the video stream.
// Note: This is called from within the goroutine, so we don't use Stop() which would deadlock.
// Like Axis C examples, we don't call vdo_stream_stop() - just unref.
// If the new stream cannot be created the provider is left in
// FrameProviderStateError with Stream == nil; the poll loop keeps retrying until
// MaxRestartRetries is reached (see restartOrGiveUp).
func (fp *FrameProvider) Restart() error {
	if fp.State() == FrameProviderStateStopped {
		return nil
	}
	if atomic.LoadInt32(&fp.stopped) == 1 {
		return nil
	}
	time.Sleep(restartDelay)
	fp.setState(FrameProviderStateRestarting)
	fp.incRestartRetries()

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
		fp.setLastError(err)
		fp.setState(FrameProviderStateError)
		return err
	}
	fp.setStream(stream)

	defer func() {
		if fp.RestartCallback != nil {
			fp.RestartCallback()
		}
	}()

	if err := stream.Start(); err != nil {
		fp.setLastError(err)
		fp.setState(FrameProviderStateError)
		return err
	}
	fp.setState(FrameProviderStateStarted)
	fp.setLastError(nil)
	return nil
}

// restartOrGiveUp restarts the stream after an expected VDO error or a failed
// restart. It returns false once MaxRestartRetries attempts have been used, or
// when Stop() has already run: the poll loop then exits and leaves the provider
// in FrameProviderStateError with IsRunning() false, so the caller can read the
// reason from State()/LastError() and build a new FrameProvider.
func (fp *FrameProvider) restartOrGiveUp() bool {
	if atomic.LoadInt32(&fp.stopped) == 1 {
		return false
	}
	if fp.restartRetryCount() >= MaxRestartRetries {
		fp.setState(FrameProviderStateError)
		atomic.StoreInt32(&fp.running, 0)
		return false
	}
	// Restart records its own error and state. A failure leaves Stream nil and is
	// retried on the next iteration until the retry budget is used up.
	_ = fp.Restart()
	return true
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
