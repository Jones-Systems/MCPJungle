//go:build linux || darwin

package cmd

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
)

type registrationGuard struct{ file *os.File }

// The lock is on the database inode, so symlink and hard-link aliases share a writer gate.
func acquireRegistrationGuard(dsn, path string) (*registrationGuard, error) {
	if dsn != "" || path == ":memory:" || strings.HasPrefix(path, "file:") || strings.ContainsAny(path, "?#") {
		return nil, nil
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	file, err := os.OpenFile(absolute, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = lockRegistrationGuard(int(file.Fd())); err != nil {
		_ = file.Close()
		if errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EACCES) {
			return nil, fmt.Errorf("registration database %s already has a writer; stop the other gateway first: %w", absolute, err)
		}
		return nil, fmt.Errorf("cannot lock registration database %s: %w", absolute, err)
	}
	return &registrationGuard{file: file}, nil
}
func (g *registrationGuard) verify(path string) error {
	held, err := g.file.Stat()
	if err != nil {
		return err
	}
	active, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !os.SameFile(held, active) {
		return fmt.Errorf("registration database identity changed")
	}
	return nil
}
func (g *registrationGuard) close() error { return g.file.Close() }

var retainedRegistrationGuards struct {
	sync.Mutex
	guards []*registrationGuard
}

// Keep the descriptor reachable when a failed drain leaves workers alive.
func (g *registrationGuard) retain() {
	retainedRegistrationGuards.Lock()
	defer retainedRegistrationGuards.Unlock()
	retainedRegistrationGuards.guards = append(retainedRegistrationGuards.guards, g)
}
