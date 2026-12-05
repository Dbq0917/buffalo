//go:build !windows

package worker

import (
	"errors"
	"syscall"
)

// lockExclusive acquires a blocking exclusive advisory lock on fd.
func lockExclusive(fd uintptr) error {
	return syscall.Flock(int(fd), syscall.LOCK_EX)
}

// tryLockExclusive acquires an exclusive lock without blocking. It returns
// locked=false when another process (or another open file description in the
// same process) already holds the lock.
func tryLockExclusive(fd uintptr) (locked bool, err error) {
	err = syscall.Flock(int(fd), syscall.LOCK_EX|syscall.LOCK_NB)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return false, nil
	}
	return false, err
}

func unlockExclusive(fd uintptr) error {
	return syscall.Flock(int(fd), syscall.LOCK_UN)
}
