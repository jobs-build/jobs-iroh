package amber

import (
	"bytes"
	"math/rand"
	"runtime"
	"sync"
	"testing"

	"github.com/amber-store/core/chunkers"
	"github.com/amber-store/core/fstree"
	"github.com/amber-store/core/key"
)

// collect runs build and returns its root key and every emitted object, in
// emit order.
func collect(t *testing.T, build func(emit fstree.Emit) (key.Key, error)) (key.Key, []fstree.Object) {
	t.Helper()
	var objs []fstree.Object
	k, err := build(func(o fstree.Object) error {
		objs = append(objs, fstree.Object{Key: o.Key, Bytes: bytes.Clone(o.Bytes)})
		return nil
	})
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	return k, objs
}

// TestBuildFileSmallKey holds BuildFile's shortcut for small data against
// the chunker it skips: at EVERY length from nothing to past the chunker's
// minimum size, the key — and the objects emitted, byte for byte — are what
// the chunker path produces. The shortcut rests on the chunker never cutting
// inside its minimum size (32 KiB, the boundary included); this is the test
// that would notice a chunker that started to.
func TestBuildFileSmallKey(t *testing.T) {
	if defByteOpts.MinSize != chunkers.DefaultMinSize || chunkers.DefaultMinSize != 32<<10 {
		t.Fatalf("the shortcut is written for a 32 KiB minimum chunk; it is %d / %d", defByteOpts.MinSize, chunkers.DefaultMinSize)
	}
	const past = 64 // lengths checked beyond the minimum size (chunker path both ways)
	max := defByteOpts.MinSize + past
	data := make([]byte, max)
	if _, err := rand.New(rand.NewSource(7)).Read(data); err != nil {
		t.Fatal(err)
	}

	// A chunker allocates 2 MiB a call, so 32 Ki lengths are spread over
	// the CPUs; each worker reports the first length it found differing.
	workers := runtime.GOMAXPROCS(0)
	var wg sync.WaitGroup
	var mu sync.Mutex
	bad := -1
	report := func(n int) {
		mu.Lock()
		if bad < 0 || n < bad {
			bad = n
		}
		mu.Unlock()
	}
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			discard := func(fstree.Object) error { return nil }
			for n := w; n <= max; n += workers {
				got, err := BuildFile(data[:n], discard)
				if err != nil {
					report(n)
					return
				}
				want, err := buildFileChunked(data[:n], discard)
				if err != nil || got != want {
					report(n)
					return
				}
			}
		}()
	}
	wg.Wait()
	if bad >= 0 {
		got, _ := FileKey(data[:bad])
		want, err := buildFileChunked(data[:bad], func(fstree.Object) error { return nil })
		t.Fatalf("length %d: BuildFile key %s, chunker path key %s (err %v)", bad, got, want, err)
	}

	// The emitted objects too, at the lengths that matter: nothing, one
	// byte, around the boundary, and nil against empty.
	for _, n := range []int{0, 1, 2, 4096, defByteOpts.MinSize - 1, defByteOpts.MinSize, defByteOpts.MinSize + 1} {
		gk, gobjs := collect(t, func(emit fstree.Emit) (key.Key, error) { return BuildFile(data[:n], emit) })
		wk, wobjs := collect(t, func(emit fstree.Emit) (key.Key, error) { return buildFileChunked(data[:n], emit) })
		if gk != wk {
			t.Errorf("length %d: key %s != chunker path %s", n, gk, wk)
		}
		if len(gobjs) != len(wobjs) {
			t.Errorf("length %d: %d objects emitted, chunker path emits %d", n, len(gobjs), len(wobjs))
			continue
		}
		for i := range gobjs {
			if gobjs[i].Key != wobjs[i].Key || !bytes.Equal(gobjs[i].Bytes, wobjs[i].Bytes) {
				t.Errorf("length %d: object %d differs from the chunker path's", n, i)
			}
		}
	}
	nilKey, err := FileKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	emptyKey, err := FileKey([]byte{})
	if err != nil {
		t.Fatal(err)
	}
	if nilKey != emptyKey {
		t.Errorf("FileKey(nil) %s != FileKey(empty) %s", nilKey, emptyKey)
	}

	// Content cannot matter below the minimum size, but the worst case for
	// a content-defined chunker is cheap to add: all zeros and all ones at
	// the boundary.
	for _, fill := range []byte{0x00, 0xff} {
		flat := bytes.Repeat([]byte{fill}, defByteOpts.MinSize)
		for _, n := range []int{defByteOpts.MinSize - 1, defByteOpts.MinSize} {
			got, err := FileKey(flat[:n])
			if err != nil {
				t.Fatal(err)
			}
			want, err := buildFileChunked(flat[:n], func(fstree.Object) error { return nil })
			if err != nil || got != want {
				t.Errorf("%d bytes of %#02x: key %s != chunker path %s (err %v)", n, fill, got, want, err)
			}
		}
	}
}

// BenchmarkFileKeySmall shows what the shortcut is for: the key of a
// definition-sized file, with and without a chunker.
func BenchmarkFileKeySmall(b *testing.B) {
	data := bytes.Repeat([]byte("definition "), 40)
	discard := func(fstree.Object) error { return nil }
	b.Run("shortcut", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := BuildFile(data, discard); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("chunker", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := buildFileChunked(data, discard); err != nil {
				b.Fatal(err)
			}
		}
	})
}
