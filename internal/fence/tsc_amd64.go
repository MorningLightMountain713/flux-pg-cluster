package fence

// readTSC reads the processor's cycle counter (RDTSC: RDTSCP is missing from
// QEMU's default processor models).
func readTSC() uint64

var cycleCounter = readTSC
