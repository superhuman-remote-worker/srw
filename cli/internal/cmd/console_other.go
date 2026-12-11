//go:build !windows

package cmd

// enableVirtualTerminal: a terminal outside Windows reads escape sequences
// as it is.
func enableVirtualTerminal(uintptr) bool { return true }
