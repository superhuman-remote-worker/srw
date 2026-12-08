//go:build windows

package cmd

import "golang.org/x/sys/windows"

// enableVirtualTerminal switches a Windows console to escape sequences and
// says whether it reads them now. A console that cannot (a Windows before
// 10) and a handle that is no console say no.
func enableVirtualTerminal(descriptor uintptr) bool {
	handle := windows.Handle(descriptor)
	var mode uint32
	if err := windows.GetConsoleMode(handle, &mode); err != nil {
		return false
	}
	if mode&windows.ENABLE_VIRTUAL_TERMINAL_PROCESSING != 0 {
		return true
	}
	return windows.SetConsoleMode(handle, mode|windows.ENABLE_VIRTUAL_TERMINAL_PROCESSING) == nil
}
