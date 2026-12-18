//go:build unix

package main

import (
	"os"

	"golang.org/x/sys/unix"
)

// termSize returns the size of the terminal f is, and false when f is not a
// terminal.
func termSize(f *os.File) (width, height int, ok bool) {
	ws, err := unix.IoctlGetWinsize(int(f.Fd()), unix.TIOCGWINSZ)
	if err != nil {
		return 0, 0, false
	}
	return int(ws.Col), int(ws.Row), true
}
