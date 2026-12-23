package axvdo

import (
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
	MaxRestartRetries int = 4
)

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
	// from State()/Stats(): state, restartRetries and lastError.
	mu        sync.RWMutex
	lastError string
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
	fp.Stream = stream
	return fp, nil
}

// createStream initializes the video stream based on the FrameProvider's configuration.
// This is a helper method used internally by the FrameProvider.
func (fp *FrameProvider) createStream() (*VdoStream, error) {
	return NewVideoStreamFromConfig(fp.Config)
}

// Start begins the frame streaming process, marking the FrameProvider as running and initiating the frame fetching loop.
// If an error occurs while starting the stream, the provider moves to FrameProviderStateError and the error is returned.
// Handles automatic restart in case of an expected Vdo error.
// Uses poll-based approach like Axis C examples for clean shutdown.
func (fp *FrameProvider) Start() error {
	if err := fp.Stream.Start(); err != nil {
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
		fd, err := fp.Stream.GetFd()
		if err != nil {
			fp.setLastError(err)
			time.Sleep(time.Millisecond * pollTimeoutMs)
			continue
		}

		pollFds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
		n, err := unix.Poll(pollFds, pollTimeoutMs)
		if err != nil {
			fp.setLastError(err)
			continue
		}
		if n <= 0 {
			continue
		}

		if pollFds[0].Revents&unix.POLLIN == 0 {
			continue
		}

		video_frame := GetVideoFrame(fp.Stream)
		if video_frame.Error != nil {
			fp.setLastError(video_frame.Error)
			if video_frame.ErrorExpected {
				if err := fp.Restart(); err != nil {
					fp.setState(FrameProviderStateError)
				}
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

	// Cleanup in background - wait for goroutine then Unref
	stream := fp.Stream
	go func() {
		fp.wg.Wait()
		stream.Unref()
	}()
}

// Restart attempts to restart the video stream.
// Note: This is called from within the goroutine, so we don't use Stop() which would deadlock.
// Like Axis C examples, we don't call vdo_stream_stop() - just unref.
func (fp *FrameProvider) Restart() error {
	if fp.State() == FrameProviderStateStopped {
		return nil
	}
	if atomic.LoadInt32(&fp.stopped) == 1 {
		return nil
	}
	time.Sleep(time.Second * 2)
	var err error
	fp.setState(FrameProviderStateRestarting)
	fp.incRestartRetries()
	// NOTE: We don't call fp.Stream.Stop() - Axis C examples don't either.
	fp.Stream.Unref()
	if fp.Stream, err = fp.createStream(); err != nil {
		fp.setLastError(err)
		fp.setState(FrameProviderStateError)
		return err
	}

	defer func() {
		if fp.RestartCallback != nil {
			fp.RestartCallback()
		}
	}()

	if err := fp.Stream.Start(); err != nil {
		fp.setLastError(err)
		fp.setState(FrameProviderStateError)
		return err
	}
	fp.setState(FrameProviderStateStarted)
	fp.setLastError(nil)
	return nil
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
	m, err := fp.Stream.GetInfo()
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
