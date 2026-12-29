package axvdo

import (
	"errors"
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

// TestChannelMapGettersRejectANullMap pins the three channel map getters
// against a NULL map without an error. libvdo should always set the GError
// when it returns NULL, but if it does not, the getter used to hand out a
// non-nil *VdoMap around NULL, and the caller's first read was a cgo call on
// it. A NULL map is now reported as a failure, the way vdoFailure reports
// every failure without a GError.
func TestChannelMapGettersRejectANullMap(t *testing.T) {
	origInfo, origSettings := channelInfoMap, channelSettingsMap
	t.Cleanup(func() { channelInfoMap, channelSettingsMap = origInfo, origSettings })

	ch := &VdoChannel{}
	*(*unsafe.Pointer)(unsafe.Pointer(&ch.Ptr)) = unsafe.Pointer(new(byte))
	getters := map[string]struct {
		call        func() (*VdoMap, error)
		wantChannel *VdoChannel
	}{
		"GetInfo":                 {ch.GetInfo, ch},
		"GetGlobalVdoChannelInfo": {GetGlobalVdoChannelInfo, nil},
		"GetSettings":             {ch.GetSettings, ch},
	}
	libvdoErr := errors.New("libvdo failed")
	real := NewVdoMap()
	defer real.Unref()
	results := map[string]struct {
		ptr           unsafe.Pointer
		err           error
		wantMap       bool
		wantErr       error
		wantVdoFailed bool
	}{
		"NULL without an error": {wantVdoFailed: true},
		"error":                 {err: libvdoErr, wantErr: libvdoErr},
		"map":                   {ptr: unsafe.Pointer(real.Ptr), wantMap: true},
	}
	for gname, g := range getters {
		for rname, r := range results {
			t.Run(gname+"/"+rname, func(t *testing.T) {
				stub := func(c *VdoChannel) (unsafe.Pointer, error) {
					if c != g.wantChannel {
						t.Errorf("libvdo was asked for channel %p, want %p", c, g.wantChannel)
					}
					return r.ptr, r.err
				}
				channelInfoMap = func(*VdoChannel) (unsafe.Pointer, error) {
					t.Fatal("unexpected vdo_channel_get_info call")
					return nil, nil
				}
				channelSettingsMap = func(*VdoChannel) (unsafe.Pointer, error) {
					t.Fatal("unexpected vdo_channel_get_settings call")
					return nil, nil
				}
				if gname == "GetSettings" {
					channelSettingsMap = stub
				} else {
					channelInfoMap = stub
				}

				m, err := g.call()
				switch {
				case r.wantMap:
					if err != nil || m == nil || unsafe.Pointer(m.Ptr) != r.ptr {
						t.Fatalf("%s() = (%v, %v), want the map libvdo returned", gname, m, err)
					}
				case r.wantVdoFailed:
					var vdoErr *VdoError
					if m != nil || !errors.As(err, &vdoErr) || vdoErr.Code != VdoErrorCodeFailed {
						t.Fatalf("%s() = (%v, %v), want no map and a VdoErrorCodeFailed error", gname, m, err)
					}
				default:
					if m != nil || !errors.Is(err, r.wantErr) {
						t.Fatalf("%s() = (%v, %v), want no map and %v", gname, m, err, r.wantErr)
					}
				}
			})
		}
	}
}
