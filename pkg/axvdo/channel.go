package axvdo

/*
#cgo pkg-config: vdostream
#include <vdo-stream.h>
#include <vdo-channel.h>
*/
import "C"
import (
	"errors"
	"math"
	"unsafe"

	"github.com/Cacsjep/goxis/pkg/glib"
)

// https://axiscommunications.github.io/acap-documentation/docs/acap-sdk-version-3/api/src/api/vdostream/html/vdo-channel_8h.html
type VdoChannel struct {
	Ptr *C.VdoChannel
}

// Unref releases this channel. VdoChannelGet, VdoChannelGetAll and
// VdoChannelGetFiltered all create a new VdoChannel object the caller owns
// (vdo-channel.h: "Free with g_object_unref()"), so every channel they return
// has to be released with this once it is no longer used. Calling it again is
// a no-op.
func (c *VdoChannel) Unref() {
	if c.Ptr != nil {
		channelUnref(c)
		c.Ptr = nil
	}
}

// channelUnref is the libvdo release behind Unref; the tests replace it.
var channelUnref = func(c *VdoChannel) { C.g_object_unref(C.gpointer(c.Ptr)) }

// Get an existing channel.
// Create a new VdoChannel object representing an existing channel session with the specified channel number.
// The caller owns the channel: release it with Unref.
//
// https://axiscommunications.github.io/acap-documentation/docs/acap-sdk-version-3/api/src/api/vdostream/html/vdo-channel_8h.html#ae5223c6a11ae8f3583457c4917a0b820
func VdoChannelGet(channel_nbr uint) (*VdoChannel, error) {
	var gerr *C.GError
	ch := C.vdo_channel_get(C.uint(channel_nbr), &gerr)
	if ch == nil {
		return nil, vdoFailure(gerr)
	}
	return &VdoChannel{Ptr: ch}, nil
}

// VdoChannelGetAll creates a new VdoChannel for every existing channel.
// The GList libvdo returns is converted into a slice and freed here; the
// channels themselves belong to the caller, who
// releases each of them with Unref.
//
// https://axiscommunications.github.io/acap-documentation/docs/acap-sdk-version-3/api/src/api/vdostream/html/vdo-channel_8h.html#ab1032730452f1617fd004f9aa46ded70
func VdoChannelGetAll() ([]*VdoChannel, error) {
	var gerr *C.GError
	vdoChannelsPtr := uintptr(
		unsafe.Pointer(
			C.vdo_channel_get_all(
				&gerr,
			),
		),
	)

	if err := newVdoError(gerr); err != nil {
		return nil, err
	}
	return collectVdoChannels(vdoChannelsPtr, "VdoChannelGetAll"), nil
}

// collectVdoChannels drains a GList of VdoChannel pointers into a slice and
// frees the list. Both channel getters share it so the two copies cannot drift.
func collectVdoChannels(listPtr uintptr, caller string) []*VdoChannel {
	var channels []*VdoChannel
	list := glib.WrapList(listPtr)
	list.DataWrapper(wrapVdoChannel)
	list.Foreach(func(item interface{}) {
		vdoChannel, ok := item.(*VdoChannel)
		if !ok {
			panic(caller + ": item is not of type *VdoChannel")
		}
		channels = append(channels, vdoChannel)
	})
	list.Free()
	return channels
}

// VdoChannelGetFiltered creates a new VdoChannel for every existing channel
// that matches the filter. The GList libvdo returns is converted into a slice
// and freed here; the channels themselves belong to the caller, who
// releases each of them with Unref.
//
// https://axiscommunications.github.io/acap-documentation/docs/acap-sdk-version-3/api/src/api/vdostream/html/vdo-channel_8h.html#a045ce99305ee3e07ce2a243a6fd28861
func VdoChannelGetFiltered(filter *VdoMap) ([]*VdoChannel, error) {
	var gerr *C.GError
	vdoChannelsPtr := uintptr(
		unsafe.Pointer(
			C.vdo_channel_get_filtered(
				filter.Ptr,
				&gerr,
			),
		),
	)

	if err := newVdoError(gerr); err != nil {
		return nil, err
	}
	return collectVdoChannels(vdoChannelsPtr, "VdoChannelGetFiltered"), nil
}

// VdoChannelGetFilterd keeps the misspelled historical name working.
//
// Deprecated: use VdoChannelGetFiltered. The return type changed from
// []*VdoStream to []*VdoChannel, so this is not a drop-in alias for callers
// written against the old signature.
func VdoChannelGetFilterd(filter *VdoMap) ([]*VdoChannel, error) {
	return VdoChannelGetFiltered(filter)
}

// Get the ID for this channel.
//
// https://axiscommunications.github.io/acap-documentation/docs/acap-sdk-version-3/api/src/api/vdostream/html/vdo-channel_8h.html#a2ba1def293a637c15586eb871a586596
func (c *VdoChannel) GetId() (channel_id uint) {
	cid := C.vdo_channel_get_id(c.Ptr)
	return uint(cid)
}

// Get the info for this channel.
// This function is called in order to get a pointer to the info map for this channel.
// The returned pointer is a pointer to a newly allocated VdoMap owned by the caller of this function
//
// https://axiscommunications.github.io/acap-documentation/docs/acap-sdk-version-3/api/src/api/vdostream/html/vdo-channel_8h.html#a19ca10165dba07f8295cd0933bfcaa49
func (c *VdoChannel) GetInfo() (*VdoMap, error) {
	return channelMap(channelInfoMap, c)
}

// Get the info for this channel.
// This function is called in order to get a pointer to the info map for this channel.
// The returned pointer is a pointer to a newly allocated VdoMap owned by the caller of this function
//
// https://axiscommunications.github.io/acap-documentation/docs/api/src/api/vdostream/html/vdo-channel_8h.html#ab364b357cef90100a312a14ff945b95d
func GetGlobalVdoChannelInfo() (*VdoMap, error) {
	return channelMap(channelInfoMap, nil)
}

// channelInfoMap and channelSettingsMap are vdo_channel_get_info and
// vdo_channel_get_settings: the map and the error libvdo set, nil when it set
// none. A nil channel asks for the global info. The tests replace them.
var (
	channelInfoMap = func(c *VdoChannel) (unsafe.Pointer, error) {
		var gerr *C.GError
		m := C.vdo_channel_get_info(channelPtr(c), &gerr)
		if err := newVdoError(gerr); err != nil {
			return nil, err
		}
		return unsafe.Pointer(m), nil
	}
	channelSettingsMap = func(c *VdoChannel) (unsafe.Pointer, error) {
		var gerr *C.GError
		m := C.vdo_channel_get_settings(channelPtr(c), &gerr)
		if err := newVdoError(gerr); err != nil {
			return nil, err
		}
		return unsafe.Pointer(m), nil
	}
)

func channelPtr(c *VdoChannel) *C.VdoChannel {
	if c == nil {
		return nil
	}
	return c.Ptr
}

// channelMap wraps the map a channel getter returned. libvdo returns NULL
// together with an error when it fails; a NULL without one is reported as a
// failure too (vdoFailure), because wrapping it would hand the caller a non-nil
// *VdoMap whose first read is a cgo call on NULL.
func channelMap(get func(*VdoChannel) (unsafe.Pointer, error), c *VdoChannel) (*VdoMap, error) {
	m, err := get(c)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return nil, vdoFailure(nil)
	}
	return NewVdoMapFromC((*C.VdoMap)(m)), nil
}

// Fetch all valid resolutions for a channel with specified stream format.
// Get a VdoResolutionSet of valid resolutions.
// Specifying filter or NULL for default.
//
// https://axiscommunications.github.io/acap-documentation/docs/acap-sdk-version-3/api/src/api/vdostream/html/vdo-channel_8h.html#ab95177576e046dd6a42c9f87013089ec
func (c *VdoChannel) GetResolutions(filter *VdoMap) ([]VdoResolution, error) {
	var gerr *C.GError
	var filterMap *C.VdoMap
	if filter != nil {
		filterMap = filter.Ptr
	} else {
		filterMap = nil
	}
	resoSet := C.vdo_channel_get_resolutions(
		c.Ptr,
		filterMap,
		&gerr,
	)

	if err := newVdoError(gerr); err != nil {
		return nil, err
	}

	if resoSet == nil {
		return nil, errors.New("VdoResolutionSet is nil ")
	}

	defer C.g_free(C.gpointer(resoSet))

	firstResolutionPtr := uintptr(unsafe.Pointer(resoSet)) + unsafe.Sizeof(resoSet.count)
	return collectResolutions(int(resoSet.count), func(i int) VdoResolution {
		resolutionPtr := (*C.VdoResolution)(unsafe.Pointer(firstResolutionPtr + uintptr(i)*unsafe.Sizeof(C.VdoResolution{})))
		return VdoResolution{Width: int(resolutionPtr.width), Height: int(resolutionPtr.height)}
	}), nil
}

// collectResolutions builds the result of GetResolutions from the count libvdo
// reports and a reader for the i-th entry. It is separate only so the slice
// handling can be tested without libvdo: the slice used to be made with length
// count and then appended to, which put count 0x0 entries in front of the real
// ones.
func collectResolutions(count int, at func(i int) VdoResolution) []VdoResolution {
	resolutions := make([]VdoResolution, 0, count)
	for i := 0; i < count; i++ {
		resolutions = append(resolutions, at(i))
	}
	return resolutions
}

// ChooseStreamResolution finds the smallest resolution that meets or exceeds the requested dimensions
func (c *VdoChannel) ChooseStreamResolution(reqWidth, reqHeight int) (*VdoResolution, error) {
	resos, err := c.GetResolutions(nil)
	if err != nil {
		return nil, err
	}

	bestResolution := VdoResolution{}
	bestResolutionArea := math.MaxInt32

	for _, res := range resos {
		if res.Width >= reqWidth && res.Height >= reqHeight {
			area := res.Width * res.Height
			if area < bestResolutionArea {
				bestResolution = res
				bestResolutionArea = area
			}
		}
	}

	if bestResolutionArea == math.MaxInt32 {
		return nil, errors.New("no suitable resolution found")
	}

	return &bestResolution, nil
}

// Get the settings for this channel.
// This function is called in order to get a pointer to the settings map for this channel.
// The returned pointer is a pointer to a newly allocated VdoMap owned by the caller of this function. For example:
//
// https://axiscommunications.github.io/acap-documentation/docs/acap-sdk-version-3/api/src/api/vdostream/html/vdo-channel_8h.html#a13a6f7939f63317f8b8798e9f3a75ea0
func (c *VdoChannel) GetSettings() (*VdoMap, error) {
	return channelMap(channelSettingsMap, c)
}

// Update the framerate for the specified channel.
// This function is invoked in order to update the framerate of a channel.
// All streams that are connected to this channel may be changed.
// Only streams with a higher fps set than the channel framerate will be affected.
//
// https://axiscommunications.github.io/acap-documentation/docs/acap-sdk-version-3/api/src/api/vdostream/html/vdo-channel_8h.html#a44e1103d8690783c53103d326e9da5e0
func (c *VdoChannel) SetFramerate(framerate float32) error {
	var gerr *C.GError
	if int(C.vdo_channel_set_framerate(c.Ptr, C.gdouble(framerate), &gerr)) == 0 {
		return vdoFailure(gerr)
	}
	return nil
}

// Update the settings for this channel.
//
// https://axiscommunications.github.io/acap-documentation/docs/acap-sdk-version-3/api/src/api/vdostream/html/vdo-channel_8h.html#a3e17d1d5abf72b3c826a70284eb1ae99
func (c *VdoChannel) SetSettings(settings *VdoMap) error {
	var gerr *C.GError
	if int(C.vdo_channel_set_settings(c.Ptr, settings.Ptr, &gerr)) == 0 {
		return vdoFailure(gerr)
	}
	return nil
}

// Returns a list of resolutions for the given video channel
// Video channel, 0 is overview, 1, 2, ... are view areas.
func GetVdoChannelResolutions(video_channel int) ([]VdoResolution, error) {
	s, err := channelGet(uint(video_channel))
	if err != nil {
		return nil, err
	}
	defer s.Unref()
	return channelResolutions(s, nil)
}

// Seams for the libvdo calls GetVdoChannelResolutions makes; the tests replace
// them to check the channel is released.
var (
	channelGet         = VdoChannelGet
	channelResolutions = (*VdoChannel).GetResolutions
)

// Returns the higest resolution for a video channel
// Video channel, 0 is overview, 1, 2, ... are view areas.
func GetVdoChannelMaxResolution(video_channel int) (*VdoResolution, error) {
	resolutions, err := GetVdoChannelResolutions(video_channel)
	if err != nil {
		return nil, err
	}

	var highest VdoResolution
	maxPixels := 0

	for _, res := range resolutions {
		pixels := res.Width * res.Height
		if pixels > maxPixels {
			highest = res
			maxPixels = pixels
		}
	}

	return &highest, nil
}

func wrapVdoStream(ptr unsafe.Pointer) interface{} {
	return &VdoStream{
		Ptr: (*C.VdoStream)(ptr),
	}
}

func wrapVdoChannel(ptr unsafe.Pointer) interface{} {
	return &VdoChannel{
		Ptr: (*C.VdoChannel)(ptr),
	}
}
