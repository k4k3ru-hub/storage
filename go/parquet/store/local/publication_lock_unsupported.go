//go:build !darwin && !linux

package local

import (
	"context"
	"errors"
	"os"
)

func acquirePublicationLock(_ context.Context, _ *os.File) error {
	return errors.New("local publication locking is unsupported on this platform")
}
