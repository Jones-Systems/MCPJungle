//go:build linux || darwin

package cmd

import (
	"fmt"
	"os"
	"sync"

	"github.com/mcpjungle/mcpjungle/internal/db"
)

type registrationGuard struct{ file *os.File }

// The lock is on the database inode, so symlink and hard-link aliases share a writer gate.
func acquireRegistrationGuard(dsn, path string) (*registrationGuard, error) {
	if dsn != "" {
		return nil, nil
	}
	filename, create, err := db.SQLiteDatabaseFile(path)
	if err != nil || filename == "" {
		return nil, err
	}
	flags := os.O_RDWR
	if create {
		flags |= os.O_CREATE
	}
	file, err := os.OpenFile(filename, flags, 0600)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() {
		_ = file.Close()
		return nil, fmt.Errorf("registration database must be a regular file")
	}
	if err = lockRegistrationGuard(int(file.Fd())); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("registration database already has a writer: %w", err)
	}
	return &registrationGuard{file: file}, nil
}
func (g *registrationGuard) verify(path string) error {
	held, err := g.file.Stat()
	if err != nil {
		return err
	}
	for _, filename := range []string{path, g.file.Name()} {
		active, err := os.Stat(filename)
		if err != nil {
			return err
		}
		if !os.SameFile(held, active) {
			return fmt.Errorf("registration database identity changed")
		}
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
