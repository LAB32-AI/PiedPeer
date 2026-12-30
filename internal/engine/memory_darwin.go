package engine

import "strconv"

// memWrap starts the engine through a shell that first limits the
// address space of the process (RLIMIT_AS), as a second bound that holds
// without the node: an allocation above it fails in the engine itself.
//
// macOS takes a limit only above what the process has mapped already,
// which is about 466 GB for every arm64 process (the shared region), so
// the limit is what the shell itself has (`ps -o vsz=`) plus the room
// given here: twice the limit for resident memory and 4 GiB, because
// mapped is more than resident (the weights can be mapped and copied to
// the GPU). Measured on macOS 27 arm64: a limit below the mapped size is
// refused with "Invalid argument"; one above it is kept (llama-server
// build 12359 ends with std::bad_alloc). If the limit cannot be set the
// engine starts without it, and the measuring in watchMemory is the bound.
func memWrap(name string, args []string, limit int64) (string, []string) {
	roomKB := (2*limit + 4<<30) >> 10
	script := `v=$(ps -o vsz= -p $$) && ulimit -v $((v + $0)) 2>/dev/null; exec "$@"`
	return "/bin/sh", append([]string{"-c", script, strconv.FormatInt(roomKB, 10), name}, args...)
}
