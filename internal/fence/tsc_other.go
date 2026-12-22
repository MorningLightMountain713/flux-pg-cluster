//go:build !amd64

package fence

// No other processor's counter is known to run while a hypervisor holds the
// machine: KVM on arm64 stops the guest's.
var cycleCounter func() uint64
