package axvdo

import (
	"testing"
	"unsafe"
)

// TestVdoChannelUnrefReleasesOnce pins the ownership fix: the channel getters
// hand out a reference the caller owns, and VdoChannel had no way to release
// it, so every lookup leaked a GObject. Unref releases it once and is a no-op
// afterwards, like VdoStream.Unref.
func TestVdoChannelUnrefReleasesOnce(t *testing.T) {
	orig := channelUnref
	t.Cleanup(func() { channelUnref = orig })
	var released []*VdoChannel
	channelUnref = func(c *VdoChannel) { released = append(released, c) }

	ch := &VdoChannel{}
	*(*unsafe.Pointer)(unsafe.Pointer(&ch.Ptr)) = unsafe.Pointer(new(byte))

	ch.Unref()
	ch.Unref()
	if len(released) != 1 || released[0] != ch {
		t.Fatalf("releases = %d, want exactly 1 for this channel", len(released))
	}
	if ch.Ptr != nil {
		t.Fatal("Ptr is still set after Unref")
	}
}

// TestGetVdoChannelResolutionsReleasesTheChannel pins the one in-package
// caller of VdoChannelGet: it looked the channel up for every call and never
// released it.
func TestGetVdoChannelResolutionsReleasesTheChannel(t *testing.T) {
	origUnref, origGet, origResos := channelUnref, channelGet, channelResolutions
	t.Cleanup(func() { channelUnref, channelGet, channelResolutions = origUnref, origGet, origResos })

	ch := &VdoChannel{}
	*(*unsafe.Pointer)(unsafe.Pointer(&ch.Ptr)) = unsafe.Pointer(new(byte))
	channelGet = func(uint) (*VdoChannel, error) { return ch, nil }
	channelResolutions = func(*VdoChannel, *VdoMap) ([]VdoResolution, error) {
		return []VdoResolution{{Width: 1920, Height: 1080}}, nil
	}
	released := 0
	channelUnref = func(*VdoChannel) { released++ }

	resos, err := GetVdoChannelResolutions(1)
	if err != nil || len(resos) != 1 {
		t.Fatalf("GetVdoChannelResolutions = %v, %v; want the one resolution", resos, err)
	}
	if released != 1 {
		t.Fatalf("channel releases = %d, want 1", released)
	}
}

// TestCollectResolutionsHasNoPadding pins the GetResolutions fix: the result
// holds exactly the entries libvdo reported, without count 0x0 entries in
// front of them.
func TestCollectResolutionsHasNoPadding(t *testing.T) {
	reported := []VdoResolution{{Width: 1920, Height: 1080}, {Width: 640, Height: 360}}
	got := collectResolutions(len(reported), func(i int) VdoResolution { return reported[i] })
	if len(got) != len(reported) {
		t.Fatalf("got %d resolutions %v, want %d %v", len(got), got, len(reported), reported)
	}
	for i := range reported {
		if got[i] != reported[i] {
			t.Fatalf("resolution %d = %v, want %v", i, got[i], reported[i])
		}
	}
}
