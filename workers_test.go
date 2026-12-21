package genetic

import (
	"context"
	"math/rand/v2"
	"sync/atomic"
	"testing"
	"time"
)

// FuzzParallel: however loops nest, every iteration runs once, never more
// leaves at once than the budget holds, nor more top iterations, and the whole
// ends; each top iteration runs a loop of loops, some of them its leaves
func FuzzParallel(f *testing.F) {
	f.Add(uint64(1), uint8(4), uint8(11), uint8(20), uint8(3))
	f.Add(uint64(2), uint8(24), uint8(11), uint8(200), uint8(0))
	f.Add(uint64(3), uint8(2), uint8(1), uint8(1), uint8(9))
	f.Add(uint64(4), uint8(7), uint8(64), uint8(2), uint8(5))
	f.Fuzz(func(t *testing.T, seed uint64, size, tops, mids, leaves uint8) {
		budget := int(size%32) + 1
		var ran [256][256][16]atomic.Int32
		var leafs, topsIn, mostLeafs, mostTops atomic.Int64
		most := func(m *atomic.Int64, n int64) {
			for o := m.Load(); n > o && !m.CompareAndSwap(o, n); o = m.Load() {
			}
		}
		ctx := WithWorkers(context.Background(), budget)
		done := make(chan struct{})
		go func() {
			defer close(done)
			Parallel(ctx, int(tops), func(ctx context.Context, i int) {
				most(&mostTops, topsIn.Add(1))
				defer topsIn.Add(-1)
				Parallel(ctx, int(mids), func(ctx context.Context, j int) {
					n := int(leaves % 16)
					if rng := rand.New(rand.NewPCG(seed, uint64(i)<<8|uint64(j))); rng.IntN(2) == 0 {
						n = 0 // a mid of no loop is a leaf itself
					}
					if n == 0 {
						most(&mostLeafs, leafs.Add(1))
						ran[i][j][0].Add(1)
						time.Sleep(time.Duration((i*31+j*17)%50) * time.Microsecond)
						leafs.Add(-1)
						return
					}
					Parallel(ctx, n, func(_ context.Context, k int) {
						most(&mostLeafs, leafs.Add(1))
						ran[i][j][k].Add(1)
						time.Sleep(time.Duration(k*7%50) * time.Microsecond)
						leafs.Add(-1)
					})
				})
			})
		}()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Fatalf("%d tops of %d mids on %d workers never ended", tops, mids, budget)
		}
		if mostLeafs.Load() > int64(budget) || mostTops.Load() > int64(budget) {
			t.Fatalf("%d leaves and %d tops at once on %d workers", mostLeafs.Load(), mostTops.Load(), budget)
		}
		for i := range int(tops) {
			for j := range int(mids) {
				n := int(leaves % 16)
				if rng := rand.New(rand.NewPCG(seed, uint64(i)<<8|uint64(j))); rng.IntN(2) == 0 {
					n = 1
				}
				for k := range n {
					if got := ran[i][j][k].Load(); got != 1 {
						t.Fatalf("iteration %d/%d/%d ran %d times", i, j, k, got)
					}
				}
			}
		}
	})
}
