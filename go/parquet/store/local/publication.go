package local

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/k4k3ru-hub/storage/go/parquet/store"
)

var (
	ErrReferenceChanged     = errors.New("local publication reference changed")
	ErrPublicationUncertain = errors.New("local publication durability is uncertain")
)

// ObjectReference identifies immutable contents in the local store.
type ObjectReference struct {
	Key    string
	SHA256 string
}

// PublishReference replaces a reference only after verifying and syncing its dependencies.
// An empty expectedSHA256 requires that the reference does not exist.
// References are regular files. Directory paths may contain symlinks.
// If durability is uncertain, keep both generations' dependencies until the reference can be pinned.
func (s *Store) PublishReference(ctx context.Context, key, expectedSHA256 string, value []byte, dependencies []ObjectReference) error {
	return s.UpdateReference(ctx, key, expectedSHA256, func([]byte) ([]byte, []ObjectReference, error) {
		return value, dependencies, nil
	})
}

// UpdateReference checks the expected reference and prepares and publishes a replacement under one lock.
// The callback can prepare replacement objects but must leave the existing reference and its objects intact.
// References in the same parent directory share the lock. The callback must not publish or pin there.
func (s *Store) UpdateReference(ctx context.Context, key, expectedSHA256 string, prepare func([]byte) ([]byte, []ObjectReference, error)) error {
	return s.updateReference(ctx, key, expectedSHA256, prepare, store.ObjectWriter.Commit, s.syncReference)
}

func (s *Store) updateReference(
	ctx context.Context, key, expectedSHA256 string,
	prepare func([]byte) ([]byte, []ObjectReference, error),
	commit func(store.ObjectWriter, context.Context) error,
	syncReference func(context.Context, string, string) error,
) error {
	if prepare == nil {
		return fmt.Errorf("local publication prepare callback is required")
	}
	return s.withPublicationLock(ctx, key, true, func(path string) error {
		current, err := os.ReadFile(path)
		switch {
		case errors.Is(err, os.ErrNotExist):
			if expectedSHA256 != "" {
				return ErrReferenceChanged
			}
		case err != nil:
			return fmt.Errorf("read local publication reference: %w", err)
		case contentSHA256(current) != expectedSHA256:
			return ErrReferenceChanged
		}
		value, dependencies, err := prepare(current)
		if err != nil {
			return err
		}
		if err := s.syncReferenceDependencies(ctx, path, dependencies); err != nil {
			return err
		}
		writer, err := s.Create(ctx, key, store.CreateParams{Overwrite: expectedSHA256 != ""})
		if err != nil {
			return err
		}
		defer writer.Abort(context.WithoutCancel(ctx))
		if _, err := writer.Write(value); err != nil {
			return fmt.Errorf("write local publication reference: %w", err)
		}
		digest := contentSHA256(value)
		if err := commit(writer, ctx); err != nil {
			commitErr := fmt.Errorf("replace local publication reference: %w", err)
			visible, readErr := os.ReadFile(path)
			if errors.Is(readErr, os.ErrNotExist) && expectedSHA256 == "" {
				return commitErr
			}
			if readErr == nil {
				visibleSHA256 := contentSHA256(visible)
				if visibleSHA256 == expectedSHA256 && visibleSHA256 != digest {
					return commitErr
				}
			}
			return errors.Join(ErrPublicationUncertain, commitErr, readErr)
		}
		if err := syncReference(ctx, key, digest); err != nil {
			return errors.Join(ErrPublicationUncertain, err)
		}
		return nil
	})
}

// PinReference verifies a reference and its immutable dependencies under the publication lock.
// No reference is returned if it cannot be proved and synced after a writer interruption.
// The dependency verifier must not publish or pin another reference in the same directory.
func (s *Store) PinReference(ctx context.Context, key string, dependencies func([]byte) ([]ObjectReference, error)) ([]byte, error) {
	var pinned []byte
	err := s.withVerifiedReference(ctx, key, "", dependencies, func(value []byte) error {
		pinned = value
		return nil
	})
	return pinned, err
}

// WithVerifiedReference runs recovery or retirement under the publication lock after checking the
// expected digest and syncing the reference and its dependencies. The callback must preserve those
// objects and cannot publish or pin another reference in the same directory.
func (s *Store) WithVerifiedReference(ctx context.Context, key, expectedSHA256 string, dependencies func([]byte) ([]ObjectReference, error), apply func([]byte) error) error {
	if expectedSHA256 == "" || apply == nil {
		return fmt.Errorf("local publication reference digest and callback are required")
	}
	return s.withVerifiedReference(ctx, key, expectedSHA256, dependencies, apply)
}

func (s *Store) withVerifiedReference(ctx context.Context, key, expectedSHA256 string, dependencies func([]byte) ([]ObjectReference, error), apply func([]byte) error) error {
	if dependencies == nil {
		return fmt.Errorf("local publication dependency verifier is required")
	}
	return s.withPublicationLock(ctx, key, false, func(path string) error {
		value, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %s", store.ErrNotFound, key)
		}
		if err != nil {
			return fmt.Errorf("read local publication reference: %w", err)
		}
		digest := contentSHA256(value)
		if expectedSHA256 != "" && digest != expectedSHA256 {
			return ErrReferenceChanged
		}
		objects, err := dependencies(bytes.Clone(value))
		if err != nil {
			return err
		}
		if err := s.syncReferenceDependencies(ctx, path, objects); err != nil {
			return err
		}
		if err := s.syncReference(ctx, key, digest); err != nil {
			return errors.Join(ErrPublicationUncertain, err)
		}
		return apply(value)
	})
}

func (s *Store) withPublicationLock(ctx context.Context, key string, createParent bool, apply func(string) error) error {
	path, err := s.resolve(key)
	if err != nil {
		return err
	}
	parent := filepath.Dir(path)
	if createParent {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return fmt.Errorf("create local publication directory: %w", err)
		}
	}
	// Lock the physical parent directory so aliases and overlapping stores share the lock.
	lock, err := os.Open(parent)
	if errors.Is(err, os.ErrNotExist) && !createParent {
		return fmt.Errorf("%w: %s", store.ErrNotFound, key)
	}
	if err != nil {
		return fmt.Errorf("open local publication lock: %w", err)
	}
	defer lock.Close()
	if err := acquirePublicationLock(ctx, lock); err != nil {
		return fmt.Errorf("lock local publication reference: %w", err)
	}
	info, err := os.Lstat(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat local publication reference: %w", err)
	}
	if info != nil && !info.Mode().IsRegular() {
		return fmt.Errorf("local publication reference %q must be a regular file", key)
	}
	return apply(path)
}

func (s *Store) syncReference(ctx context.Context, key, digest string) error {
	return s.syncPublicationDependencies(ctx, []ObjectReference{{Key: key, SHA256: digest}})
}

func (s *Store) syncReferenceDependencies(ctx context.Context, referencePath string, references []ObjectReference) error {
	reference, err := os.Stat(referencePath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat local publication reference: %w", err)
	}
	for _, ref := range references {
		path, err := s.resolve(ref.Key)
		if err != nil {
			return err
		}
		if path == referencePath {
			return fmt.Errorf("local publication reference cannot depend on itself")
		}
		if reference != nil {
			info, err := os.Stat(path)
			if err != nil {
				return fmt.Errorf("stat local publication dependency %q: %w", ref.Key, err)
			}
			if os.SameFile(reference, info) {
				return fmt.Errorf("local publication reference cannot depend on an alias of itself")
			}
		}
	}
	return s.syncPublicationDependencies(ctx, references)
}

func (s *Store) syncPublicationDependencies(ctx context.Context, references []ObjectReference) error {
	directories := make(map[string]struct{})
	for _, ref := range references {
		if err := ctx.Err(); err != nil {
			return err
		}
		path, err := s.resolve(ref.Key)
		if err != nil {
			return err
		}
		if err := syncPublicationObject(path, ref.SHA256); err != nil {
			return fmt.Errorf("verify and sync local publication dependency %q: %w", ref.Key, err)
		}
		if err := collectPublicationDirectories(path, directories); err != nil {
			return fmt.Errorf("resolve local publication object %q: %w", ref.Key, err)
		}
	}
	for path := range directories {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := syncPublicationDirectory(path); err != nil {
			return fmt.Errorf("sync local publication directory: %w", err)
		}
	}
	return nil
}

// Collect the directories traversed to reach a file, including each symlink's
// containing directory. These entries must survive along with the target.
func collectPublicationDirectories(path string, directories map[string]struct{}) error {
	const separator = string(filepath.Separator)
	root := filepath.VolumeName(path) + separator
	parent, remaining := root, strings.TrimPrefix(path, root)
	for links := 0; remaining != ""; {
		var name string
		name, remaining, _ = strings.Cut(remaining, separator)
		switch name {
		case "", ".":
			continue
		case "..":
			directories[parent] = struct{}{}
			parent = filepath.Dir(parent)
			continue
		}
		directories[parent] = struct{}{}
		path := filepath.Join(parent, name)
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink == 0 {
			parent = path
			continue
		}
		links++
		if links > 40 {
			return fmt.Errorf("too many symbolic links")
		}
		target, err := os.Readlink(path)
		if err != nil {
			return err
		}
		if filepath.IsAbs(target) {
			parent = filepath.VolumeName(target) + separator
			target = strings.TrimPrefix(target, parent)
		}
		remaining = target + separator + remaining
	}
	return nil
}

func syncPublicationObject(path, expected string) (err error) {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("publication dependency is not a regular file")
	}
	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		return err
	}
	if hex.EncodeToString(digest.Sum(nil)) != expected {
		return fmt.Errorf("publication dependency SHA-256 mismatch")
	}
	return file.Sync()
}

func syncPublicationDirectory(path string) (err error) {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, directory.Close()) }()
	return directory.Sync()
}

func contentSHA256(value []byte) string {
	sum := sha256.Sum256(value)
	return hex.EncodeToString(sum[:])
}
