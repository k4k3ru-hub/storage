//go:build darwin || linux

package local

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/k4k3ru-hub/storage/go/parquet/store"
)

func TestPublicationReferenceRejectsIncompleteDependencies(t *testing.T) {
	ctx := t.Context()
	s, err := New(Params{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	const reference = "generations/published"
	data := writePublicationObject(t, s, "data/parts/observation", []byte("parquet"))
	metadata := writePublicationObject(t, s, "provenance/commits/observation", []byte("commit"))
	original := []byte("original generation")
	current := []ObjectReference{data, metadata}
	if err := s.PublishReference(ctx, reference, "", original, current); err != nil {
		t.Fatal(err)
	}
	unavailable := ObjectReference{Key: "provenance/commits/missing", SHA256: metadata.SHA256}
	if err := s.PublishReference(ctx, reference, contentSHA256(original), []byte("replacement"), []ObjectReference{data, unavailable}); err == nil {
		t.Fatal("published a generation with a missing commit")
	}
	mismatch := ObjectReference{Key: metadata.Key, SHA256: data.SHA256}
	if err := s.PublishReference(ctx, reference, contentSHA256(original), []byte("replacement"), []ObjectReference{data, mismatch}); err == nil {
		t.Fatal("published a generation with an invalid dependency digest")
	}
	got, err := s.PinReference(ctx, reference, func(value []byte) ([]ObjectReference, error) {
		if !bytes.Equal(value, original) {
			t.Fatalf("active generation changed: %q", value)
		}
		return current, nil
	})
	if err != nil || !bytes.Equal(got, original) {
		t.Fatalf("pin initial generation: %q, %v", got, err)
	}
	if err := s.PublishReference(ctx, reference, "", []byte("replacement"), current); !errors.Is(err, ErrReferenceChanged) {
		t.Fatalf("bad reference mismatch result: %v", err)
	}
	if err := s.PublishReference(ctx, reference, contentSHA256(original), []byte("replacement"), current); err != nil {
		t.Fatal(err)
	}
	if got, err := s.PinReference(ctx, reference, func([]byte) ([]ObjectReference, error) {
		return []ObjectReference{data, unavailable}, nil
	}); err == nil || got != nil {
		t.Fatalf("pinned invalid dependency: %q, %v", got, err)
	}
}

func TestPublicationReferenceSharesLockAcrossStoreInstances(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	first, err := New(Params{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	second, err := New(Params{Root: filepath.Join(root, "generation")})
	if err != nil {
		t.Fatal(err)
	}
	const reference = "generation/active"
	initial := []byte("initial")
	if err := first.PublishReference(ctx, reference, "", initial, nil); err != nil {
		t.Fatal(err)
	}

	noDependencies := func([]byte) ([]ObjectReference, error) { return nil, nil }
	stale := contentSHA256([]byte("stale"))
	err = first.WithVerifiedReference(ctx, reference, stale, noDependencies, func([]byte) error {
		t.Error("stale reference entered the retirement callback")
		return nil
	})
	if !errors.Is(err, ErrReferenceChanged) {
		t.Fatalf("expected stale reference error: %v", err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		err := first.WithVerifiedReference(ctx, reference, contentSHA256(initial), noDependencies, func([]byte) error {
			close(entered)
			<-release
			return nil
		})
		done <- err
	}()
	<-entered
	timed, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	err = second.PublishReference(timed, "active", contentSHA256(initial), []byte("replacement"), nil)
	cancel()
	close(release)
	if pinErr := <-done; pinErr != nil {
		t.Fatal(pinErr)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("overlapping writer was expected to time out: %v", err)
	}
	if err := second.PublishReference(ctx, "active", contentSHA256(initial), []byte("replacement"), nil); err != nil {
		t.Fatal(err)
	}
}

func TestPublicationReferenceBeforeReplacementFailure(t *testing.T) {
	ctx := t.Context()
	s, err := New(Params{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	const key = "manifest/active"
	original := []byte("original")
	injected := errors.New("failed before replacement")
	for _, previous := range []bool{false, true} {
		expected := ""
		if previous {
			if err := s.PublishReference(ctx, key, "", original, nil); err != nil {
				t.Fatal(err)
			}
			expected = contentSHA256(original)
		}
		err := s.updateReference(ctx, key, expected, func([]byte) ([]byte, []ObjectReference, error) {
			return []byte("replacement"), nil, nil
		}, func(store.ObjectWriter, context.Context) error { return injected }, s.syncReference)
		if !errors.Is(err, injected) || errors.Is(err, ErrPublicationUncertain) {
			t.Fatalf("expected confirmed replacement failure: %v", err)
		}
		got, err := s.PinReference(ctx, key, func([]byte) ([]ObjectReference, error) { return nil, nil })
		if previous {
			if err != nil || !bytes.Equal(got, original) {
				t.Fatalf("failed commit changed an existing reference: %q, %v", got, err)
			}
		} else if !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("failed commit created a reference: %q, %v", got, err)
		}
	}
}

func TestPublicationReferenceSyncsSymlinkAncestors(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can open a directory without read permissions")
	}
	ctx := t.Context()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(Params{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"aliases", "bridge", "physical/child", "physical/data"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("../bridge/middle/../data", filepath.Join(root, "aliases/entry")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../physical/child", filepath.Join(root, "bridge/middle")); err != nil {
		t.Fatal(err)
	}
	const ref = "manifest/current"
	input := writePublicationObject(t, s, "physical/data/input", []byte("input"))
	old := []byte("old generation")
	if err := s.PublishReference(ctx, ref, "", old, []ObjectReference{input}); err != nil {
		t.Fatal(err)
	}
	aliased := ObjectReference{Key: "aliases/entry/input", SHA256: input.SHA256}
	if err := s.PublishReference(ctx, ref, contentSHA256(old), old, []ObjectReference{aliased}); err != nil {
		t.Fatalf("cannot publish through a resolvable symlink chain: %v", err)
	}
	bridge := filepath.Join(root, "bridge")
	if err := os.Chmod(bridge, 0o111); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(bridge, 0o755)
	if err := s.PublishReference(ctx, ref, contentSHA256(old), []byte("new"), []ObjectReference{aliased}); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("publish skipped syncing the directory containing an intermediate symlink: %v", err)
	}
	got, err := s.PinReference(ctx, ref, func([]byte) ([]ObjectReference, error) { return []ObjectReference{input}, nil })
	if err != nil || !bytes.Equal(got, old) {
		t.Fatalf("failed dependency sync changed the reference: %q, %v", got, err)
	}
}

func TestPublicationReferenceRejectsFileSymlink(t *testing.T) {
	ctx := t.Context()
	s, err := New(Params{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	const target = "physical/current"
	original := []byte("original")
	if err := s.PublishReference(ctx, target, "", original, nil); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(s.root, "aliases"), 0o755); err != nil {
		t.Fatal(err)
	}
	const alias = "aliases/current"
	if err := os.Symlink("../"+target, filepath.Join(s.root, alias)); err != nil {
		t.Fatal(err)
	}
	dependencies := func([]byte) ([]ObjectReference, error) {
		t.Error("followed a reference file symlink")
		return nil, nil
	}
	if _, err := s.PinReference(ctx, alias, dependencies); err == nil {
		t.Fatal("pinned an alias under the wrong directory lock")
	}
	digest := contentSHA256(original)
	err = s.WithVerifiedReference(ctx, alias, digest, dependencies, func([]byte) error {
		t.Error("verified a reference under the wrong directory lock")
		return nil
	})
	if err == nil {
		t.Fatal("accepted a reference symlink for retirement")
	}
	if err := s.PublishReference(ctx, alias, digest, []byte("replacement"), nil); err == nil {
		t.Fatal("published through a reference symlink")
	}
	pinned, err := s.PinReference(ctx, target, func([]byte) ([]ObjectReference, error) { return nil, nil })
	if err != nil || !bytes.Equal(pinned, original) {
		t.Fatalf("target reference changed: %q, %v", pinned, err)
	}
}

func TestPublicationReferenceKeepsDependenciesAfterUncertainSync(t *testing.T) {
	t.Run("commit", func(t *testing.T) {
		requirePublicationRecovery(t, true)
	})
	t.Run("durability check", func(t *testing.T) {
		requirePublicationRecovery(t, false)
	})
}

func requirePublicationRecovery(t *testing.T, failCommit bool) {
	t.Helper()
	ctx := t.Context()
	params := Params{Root: filepath.Join(t.TempDir(), "scope", "generation")}
	if _, err := New(params); err != nil {
		t.Fatal(err)
	}
	s, err := New(params)
	if err != nil {
		t.Fatal(err)
	}
	const key = "manifest/active"
	input := writePublicationObject(t, s, "parts/input", []byte("input"))
	output := writePublicationObject(t, s, "parts/output", []byte("output"))
	previous := []byte("previous")
	if err := s.PublishReference(ctx, key, "", previous, []ObjectReference{input}); err != nil {
		t.Fatal(err)
	}
	replacement := []byte("replacement")
	injected := errors.New("reference directory sync failed")
	commit := store.ObjectWriter.Commit
	syncReference := s.syncReference
	if failCommit {
		commit = func(writer store.ObjectWriter, ctx context.Context) error {
			if err := writer.Commit(ctx); err != nil {
				return err
			}
			return injected
		}
	} else {
		syncReference = func(context.Context, string, string) error {
			return injected
		}
	}
	err = s.updateReference(ctx, key, contentSHA256(previous), func([]byte) ([]byte, []ObjectReference, error) {
		return replacement, []ObjectReference{output}, nil
	}, commit, syncReference)
	if !errors.Is(err, ErrPublicationUncertain) || !errors.Is(err, injected) {
		t.Fatalf("uncertain publication must remain distinguishable: %v", err)
	}
	for _, part := range []ObjectReference{input, output} {
		object, err := s.Open(ctx, part.Key)
		if err != nil {
			t.Fatalf("lost an object before resolving uncertain publication: %v", err)
		}
		if err := object.Close(); err != nil {
			t.Fatal(err)
		}
	}
	pinned, err := s.PinReference(ctx, key, func([]byte) ([]ObjectReference, error) {
		return []ObjectReference{output}, nil
	})
	if err != nil || !bytes.Equal(pinned, replacement) {
		t.Fatalf("pin after interrupted publication: %q, %v", pinned, err)
	}
}

func TestPublicationReferenceCannotBeItsOwnDependency(t *testing.T) {
	ctx := t.Context()
	s, err := New(Params{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	const key = "manifest/active"
	initial := []byte("initial")
	if err := s.PublishReference(ctx, key, "", initial, nil); err != nil {
		t.Fatal(err)
	}
	const alias = "manifest/alias"
	if err := os.Link(filepath.Join(s.root, key), filepath.Join(s.root, alias)); err != nil {
		t.Fatal(err)
	}
	for _, dependency := range []string{key, alias} {
		ref := ObjectReference{Key: dependency, SHA256: contentSHA256(initial)}
		if err := s.PublishReference(ctx, key, ref.SHA256, []byte("replacement"), []ObjectReference{ref}); err == nil {
			t.Fatalf("accepted a self-reference via %q", dependency)
		}
	}
}

func writePublicationObject(t *testing.T, s *Store, key string, value []byte) ObjectReference {
	t.Helper()
	w, err := s.Create(t.Context(), key, store.CreateParams{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort(t.Context())
	if _, err := w.Write(value); err != nil {
		t.Fatal(err)
	}
	if err := w.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	return ObjectReference{Key: key, SHA256: contentSHA256(value)}
}
