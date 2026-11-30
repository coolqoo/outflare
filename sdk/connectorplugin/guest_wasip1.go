package connectorplugin

import (
	"encoding/json"
	"unsafe"
)

var request, response []byte

// Allocate reserves the input buffer. Export it as outflare_alloc.
func Allocate(size uint32) uint32 {
	request = make([]byte, size)
	return uint32(uintptr(unsafe.Pointer(unsafe.SliceData(request))))
}

// Invoke decodes input and retains the response until the next call.
// Export a wrapper as outflare_invoke.
func Invoke(ptr, size uint32, handler func(Invocation) Result) uint64 {
	if len(request) != int(size) || ptr != uint32(uintptr(unsafe.Pointer(unsafe.SliceData(request)))) {
		return 0
	}
	var in Invocation
	if json.Unmarshal(request, &in) != nil {
		return 0
	}
	response, _ = json.Marshal(handler(in))
	return uint64(uintptr(unsafe.Pointer(unsafe.SliceData(response))))<<32 | uint64(len(response))
}

//go:wasmimport outflare_v1 exchange
func exchange(ptr, size uint32) uint32

//go:wasmimport outflare_v1 read
func read(ptr, size uint32) uint32

// Host calls an interface granted to this invocation.
func Host(in HostRequest) HostResponse {
	b, err := json.Marshal(in)
	if err != nil {
		return HostResponse{Result: Result{Error: "invalid"}}
	}
	n := exchange(uint32(uintptr(unsafe.Pointer(unsafe.SliceData(b)))), uint32(len(b)))
	if n == 0 || n > 16<<20 {
		return HostResponse{Result: Result{Error: "unavailable"}}
	}
	out := make([]byte, n)
	if read(uint32(uintptr(unsafe.Pointer(unsafe.SliceData(out)))), n) != n {
		return HostResponse{Result: Result{Error: "unavailable"}}
	}
	var result HostResponse
	if json.Unmarshal(out, &result) != nil {
		result.Error = "invalid"
	}
	return result
}
