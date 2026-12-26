//go:build !linux && !darwin

package db

import (
	"errors"
	"os"

	"gorm.io/gorm"
)

var errSQLiteGuardUnsupported = errors.New("registration writer guard is unavailable on this platform")

func NewGuardedSQLiteConnection(string, *os.File, func(string) error) (*gorm.DB, error) {
	return nil, errSQLiteGuardUnsupported
}

func VerifyGuardedSQLiteConnection(*gorm.DB, *os.File) error {
	return errSQLiteGuardUnsupported
}
