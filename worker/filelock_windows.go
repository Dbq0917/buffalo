//go:build windows

package worker

import (
	"errors"

	"golang.org/x/sys/windows"
)

// lockExclusive acquires a blocking exclusive lock on the file handle.
func lockExclusive(fd uintptr) error {
	var overlapped windows.Overlapped
	return windows.LockFileEx(windows.Handle(fd), windows.LOCKFILE_EXCLUSIVE_LOCK, 0, 1, 0, &overlapped)
}

// tryLockExclusive acquires an exclusive lock without blocking.
func tryLockExclusive(fd uintptr) (bool, error) {
	var overlapped windows.Overlapped
	err := windows.LockFileEx(windows.Handle(fd),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0, 1, 0, &overlapped)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
		return false, nil
	}
	return false, err
}

func unlockExclusive(fd uintptr) error {
	var overlapped windows.Overlapped
	return windows.UnlockFileEx(windows.Handle(fd), 0, 1, 0, &overlapped)
}
