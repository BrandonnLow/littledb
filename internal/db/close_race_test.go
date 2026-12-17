package db

import (
	"fmt"
	"sync"
	"testing"
)

// TestReadDuringClose reads from a store while another goroutine closes it, as
// happens when a snapshot install replaces a node's store. Each read must return
// the right value or an error. Run it with -race, which is what catches the bug.
func TestReadDuringClose(t *testing.T) {
	for round := 0; round < 20; round++ {
		d, err := Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := d.Put([]byte("k"), []byte("v")); err != nil {
			t.Fatal(err)
		}
		// Flush, so reads go to the SSTable file that Close closes.
		if err := d.FlushForTesting(); err != nil {
			t.Fatal(err)
		}

		const readers = 4
		var started, done sync.WaitGroup
		started.Add(readers)
		errs := make(chan error, readers)
		for r := 0; r < readers; r++ {
			done.Go(func() {
				for i := 0; ; i++ {
					v, err := d.Get([]byte("k"))
					if i == 0 {
						started.Done()
					}
					if err != nil {
						return // closed
					}
					if string(v) != "v" {
						errs <- fmt.Errorf("Get(k) = %q, want v", v)
						return
					}
				}
			})
		}
		started.Wait()
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		done.Wait()
		close(errs)
		for err := range errs {
			t.Error(err)
		}
	}
}
