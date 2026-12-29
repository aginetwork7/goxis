package axvdo

import (
	"bytes"
	"errors"
	"io"
	"log"
	"os"
	"strings"
	"testing"

	"github.com/Cacsjep/goxis/pkg/axsyslog"
)

// captureStdLog redirects the standard library log for the rest of the test.
func captureStdLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	out, flags := log.Writer(), log.Flags()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(out); log.SetFlags(flags) })
	return &buf
}

// captureStdout returns what f printed to os.Stdout; the syslog's console
// copy goes there, which is the only part of it a test can observe.
func captureStdout(t *testing.T, f func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	orig := os.Stdout
	os.Stdout = w
	defer func() { os.Stdout = orig }()
	f()
	w.Close()
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

// TestRestartDiagnosticsGoToTheInjectedSyslog pins A4: the restart lines go to
// the syslog handed to NewFrameProvider - on a camera stderr does not reach the
// system log - and only fall back to the standard library log without one.
func TestRestartDiagnosticsGoToTheInjectedSyslog(t *testing.T) {
	stdLog := captureStdLog(t)
	sl := axsyslog.NewSyslog("axvdo-test", axsyslog.LOG_PID, axsyslog.LOG_DEBUG)
	defer sl.Close()
	sl.EnableConsole()

	fp := &FrameProvider{logger: sl}
	console := captureStdout(t, func() {
		fp.restartFailed(errors.New("create vdo stream: boom"), 1)
		fp.restartFailed(errors.New("create vdo stream: boom"), RestartFailuresBeforeWarning)
	})

	if stdLog.Len() != 0 {
		t.Fatalf("standard log got %q, want nothing while a syslog is injected", stdLog.String())
	}
	if !strings.Contains(console, "restart 1 failed: create vdo stream: boom") {
		t.Fatalf("syslog console output = %q, want the single-failure line", console)
	}
	if !strings.Contains(console, "still retrying") {
		t.Fatalf("syslog console output = %q, want the escalated line", console)
	}
}

func TestRestartDiagnosticsFallBackToTheStandardLog(t *testing.T) {
	stdLog := captureStdLog(t)
	fp := &FrameProvider{}
	fp.restartFailed(errors.New("create vdo stream: boom"), 1)
	if !strings.Contains(stdLog.String(), "restart 1 failed: create vdo stream: boom") {
		t.Fatalf("standard log = %q, want the restart line when no syslog is injected", stdLog.String())
	}
}
