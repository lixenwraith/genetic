package genetic

import (
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newBatchEngine(parallelism int, seed uint64) *Engine[[]float64, float64] {
	bounds := make([]ParameterBounds, 16)
	for i := range bounds {
		bounds[i] = ParameterBounds{Min: -1, Max: 1}
	}
	cfg := DefaultConfig()
	cfg.PoolSize = 64
	cfg.Parallelism = parallelism
	cfg.Seed = seed
	return NewEngine[[]float64, float64](
		func(_ context.Context, g []float64) float64 {
			s := 0.0
			for _, v := range g {
				s -= v * v
			}
			return s
		},
		func(rng *rand.Rand) []float64 {
			g := make([]float64, len(bounds))
			for i := range g {
				g[i] = rng.Float64()*2 - 1
			}
			return g
		},
		&TournamentSelector[[]float64, float64]{TournamentSize: 3},
		&UniformCombiner[[]float64, float64, float64]{MixProbability: 0.5},
		&BoundedPerturbator{Bounds: bounds},
		cfg,
	)
}

// Elites carry over, so the best score never falls between generations
func TestEngine_BestNeverFalls(t *testing.T) {
	e := newBatchEngine(1, 1)
	e.SetTerminator(func(_ *Pool[[]float64, float64], i int) bool { return i == 60 })
	pool, err := e.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	h := e.History()
	for i := 1; i < len(h); i++ {
		if h[i].BestScore < h[i-1].BestScore {
			t.Fatalf("best fell from %v to %v at generation %d", h[i-1].BestScore, h[i].BestScore, i)
		}
	}
	if pool.Stats.BestScore < h[0].BestScore || pool.Stats.BestScore < -0.5 {
		t.Fatalf("no progress: %v -> %v", h[0].BestScore, pool.Stats.BestScore)
	}
}

// Scoring fans out to workers, but the result is the serial one
func TestEngine_ParallelismDoesNotChangeTheResult(t *testing.T) {
	run := func(parallelism int) []Candidate[[]float64, float64] {
		e := newBatchEngine(parallelism, 2)
		e.SetTerminator(func(_ *Pool[[]float64, float64], i int) bool { return i == 20 })
		pool, err := e.Run(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return pool.Members
	}
	if !reflect.DeepEqual(run(1), run(4)) {
		t.Fatal("parallel evaluation changed the pool")
	}
}

// A stop is seen inside a generation, which it leaves unbred: the run ends with
// ctx's error and the pool the last whole generation left, and the next Run
// breeds that generation as an unbroken run does
func TestEngine_AStopInsideAGenerationLeavesItUnbred(t *testing.T) {
	whole := newBatchEngine(4, 3)
	whole.cfg.MaxIterations = 12
	want, err := whole.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	e := newBatchEngine(4, 3)
	e.cfg.MaxIterations = 12
	ctx, cancel := context.WithCancel(context.Background())
	calls, eval := 0, e.evaluator
	var mu sync.Mutex
	e.evaluator = func(ctx context.Context, g []float64) float64 {
		mu.Lock()
		if calls++; calls == 64*6+30 { // inside the sixth generation
			cancel()
		}
		mu.Unlock()
		return eval(ctx, g)
	}
	pool, err := e.Run(ctx)
	if err != context.Canceled || pool.Generation != 5 {
		t.Fatalf("got %v at generation %d, want the stop after 5", err, pool.Generation)
	}
	got, err := e.Run(context.Background())
	if err != nil || !reflect.DeepEqual(got.Members, want.Members) || !reflect.DeepEqual(e.History(), whole.History()) {
		t.Fatalf("the run broken off and run again ends at %v, unbroken %v (%v)", got.Stats, want.Stats, err)
	}
}

// TestEngine_AScoreInPartsKeepsItsWorkersBusy: eleven candidates a generation,
// each scored as 200 parts on a budget of 24, keep 24 parts in flight through
// the generation, its first and last candidates alike, and never more
func TestEngine_AScoreInPartsKeepsItsWorkersBusy(t *testing.T) {
	const workers, parts, part = 24, 200, time.Millisecond
	e := newBatchEngine(0, 5)
	e.cfg.PoolSize, e.cfg.EliteCount, e.cfg.MaxIterations = 12, 1, 1
	e.next, e.free = make([]Candidate[[]float64, float64], 0, 12), freeList[[]float64]{}
	e.free.init(12)
	type span struct{ from, to time.Time }
	var mu sync.Mutex
	var spans [][]span // a candidate's parts, by the order it was scored in
	var flying, most atomic.Int64
	e.evaluator = func(ctx context.Context, g []float64) float64 {
		mu.Lock()
		own := make([]span, parts)
		spans = append(spans, own)
		mu.Unlock()
		Parallel(ctx, parts, func(_ context.Context, k int) {
			n := flying.Add(1)
			for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
			}
			own[k].from = time.Now()
			time.Sleep(part)
			own[k].to = time.Now()
			flying.Add(-1)
		})
		return g[0]
	}
	ctx := WithWorkers(context.Background(), workers)
	e.initialize(ctx)
	spans = spans[:0]
	if !e.step(ctx) || len(spans) != 11 {
		t.Fatalf("a generation of %d candidates", len(spans))
	}
	if m := most.Load(); m > workers {
		t.Fatalf("%d parts in flight on %d workers", m, workers)
	}
	// busy is the parts in flight over the generation, its mean and its most
	busy := func(of [][]span) (mean float64, most int) {
		type edge struct {
			at time.Time
			d  int
		}
		var edges []edge
		for _, c := range of {
			for _, s := range c {
				edges = append(edges, edge{s.from, 1}, edge{s.to, -1})
			}
		}
		slices.SortFunc(edges, func(a, b edge) int { return cmp.Or(a.at.Compare(b.at), a.d-b.d) })
		var area float64
		n := 0
		for i, x := range edges {
			if i > 0 {
				area += float64(n) * x.at.Sub(edges[i-1].at).Seconds()
			}
			n += x.d
			most = max(most, n)
		}
		return area / edges[len(edges)-1].at.Sub(edges[0].at).Seconds(), most
	}
	if mean, _ := busy(spans); mean < 0.8*workers {
		t.Errorf("%.1f parts in flight through the generation, of %d workers", mean, workers)
	}
	for _, c := range []int{0, len(spans) - 1} {
		if _, m := busy(spans[c : c+1]); m < workers*2/3 {
			t.Errorf("the generation's candidate %d ran at most %d of its parts at once, of %d workers", c, m, workers)
		}
	}
}

// A generation reuses the buffers of the members it replaced
func TestEngine_GenerationAllocatesNothing(t *testing.T) {
	e := newBatchEngine(1, 4)
	ctx := context.Background()
	e.initialize(ctx)
	e.step(ctx)
	if n := testing.AllocsPerRun(20, func() { e.step(ctx) }); n != 0 {
		t.Fatalf("expected 0 allocs per generation, got %v", n)
	}
}

func BenchmarkEngine_Generation(b *testing.B) {
	for name, p := range map[string]int{"serial": 1, "parallel4": 4} {
		b.Run(name, func(b *testing.B) {
			e := newBatchEngine(p, 9)
			ctx := WithWorkers(context.Background(), p)
			e.initialize(ctx)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				e.step(ctx)
			}
		})
	}
}

// spin is n steps of work, a millisecond at 4e5 on a 2.1 GHz core
func spin(n int, x float64) float64 {
	for range n {
		x = x*0.999999 + 1e-7
	}
	return x
}

// benchThreads are the thread counts a benchmark is read at: 1, 4, 8 and all
func benchThreads() []int {
	t := []int{1, 4, 8}
	if n := runtime.GOMAXPROCS(0); !slices.Contains(t, n) {
		t = append(t, n)
	}
	return t
}

// BenchmarkEngine_Run is ten generations under an evaluator that costs nothing
// and one that costs a millisecond, at each thread count and pool size
func BenchmarkEngine_Run(b *testing.B) {
	for _, cost := range []struct {
		name string
		work int
	}{{"free", 0}, {"1ms", 4e5}} {
		for _, pool := range []int{12, 32, 128} {
			for _, threads := range benchThreads() {
				b.Run(fmt.Sprintf("%s/pool%d/threads%d", cost.name, pool, threads), func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						e := newBatchEngine(threads, 9)
						e.cfg.PoolSize, e.cfg.MaxIterations = pool, 10
						e.next, e.free = make([]Candidate[[]float64, float64], 0, pool), freeList[[]float64]{}
						e.free.init(pool)
						eval := e.evaluator
						e.evaluator = func(ctx context.Context, g []float64) float64 { return eval(ctx, g) + spin(cost.work, g[0]) }
						if _, err := e.Run(context.Background()); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
	}
}

// BenchmarkEngine_RunInParts is a generation of eleven candidates, each scored
// as the sum of 200 parts of 50µs each, at each thread count
func BenchmarkEngine_RunInParts(b *testing.B) {
	const parts, work = 200, 2e4
	for _, threads := range benchThreads() {
		b.Run(fmt.Sprintf("threads%d", threads), func(b *testing.B) {
			e := newBatchEngine(threads, 9)
			e.cfg.PoolSize, e.cfg.EliteCount = 12, 1
			e.next, e.free = make([]Candidate[[]float64, float64], 0, 12), freeList[[]float64]{}
			e.free.init(12)
			e.evaluator = func(ctx context.Context, g []float64) float64 {
				sums := make([]float64, parts)
				Parallel(ctx, parts, func(_ context.Context, k int) { sums[k] = spin(work, g[k%len(g)]) })
				var sum float64
				for _, v := range sums {
					sum += v
				}
				return sum
			}
			ctx := WithWorkers(context.Background(), threads)
			e.initialize(ctx)
			for b.Loop() {
				e.step(ctx)
			}
		})
	}
}

// BenchmarkMemoize is a memoized evaluator called from every thread at once,
// over keys mostly scored before, an evaluation costing a tenth of a millisecond
func BenchmarkMemoize(b *testing.B) {
	for _, keys := range []int{16, 1024} {
		b.Run(fmt.Sprintf("keys%d", keys), func(b *testing.B) {
			var scored atomic.Int64
			eval := Memoize(func(g []int) string { return strconv.Itoa(g[0]) }, func(_ context.Context, g []int) float64 {
				scored.Add(1)
				return spin(4e4, float64(g[0]))
			})
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				rng := rand.New(rand.NewPCG(rand.Uint64(), 1))
				g := []int{0}
				for pb.Next() {
					g[0] = rng.IntN(keys)
					eval(context.Background(), g)
				}
			})
			b.ReportMetric(float64(scored.Load())/float64(keys), "evals/key")
		})
	}
}

// TestEngine_SeedsScheduleAndCheckpoint: seeds open the first generation, a
// schedule moves the strength the perturbator sees, and a run stopped and
// restored from its checkpoint ends where an unbroken run ends.
func TestEngine_SeedsScheduleAndCheckpoint(t *testing.T) {
	seed := []float64{0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6}
	fresh := func() *Engine[[]float64, float64] {
		e := newBatchEngine(1, 9)
		e.SetSeeds([][]float64{append([]float64(nil), seed...)})
		return e
	}
	e := fresh()
	e.SetTerminator(func(p *Pool[[]float64, float64], gen int) bool {
		if gen == 0 {
			found := false
			for _, m := range p.Members {
				found = found || reflect.DeepEqual(m.Data, seed)
			}
			if !found {
				t.Error("the seed is not in the first generation")
			}
		}
		return gen == 3
	})
	var strengths []float64
	e.SetSchedule(func(gen int, stats PoolStats[float64]) (float64, float64) {
		strengths = append(strengths, 0.01*float64(gen+1))
		return 0.2, strengths[len(strengths)-1]
	})
	if _, err := e.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(strengths) != 3 || strengths[2] != 0.03 {
		t.Errorf("schedule ran %v", strengths)
	}
	st, err := e.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	st.Members = append([]Candidate[[]float64, float64](nil), st.Members...)
	for i := range st.Members {
		st.Members[i].Data = append([]float64(nil), st.Members[i].Data...)
	}
	rest := fresh()
	if err := rest.Restore(st); err != nil {
		t.Fatal(err)
	}
	rest.SetSchedule(func(gen int, _ PoolStats[float64]) (float64, float64) { return 0.2, 0.01 * float64(gen+1) })
	e.SetTerminator(nil)
	e.SetSchedule(func(gen int, _ PoolStats[float64]) (float64, float64) { return 0.2, 0.01 * float64(gen+1) })
	a, _ := e.Run(context.Background())
	b, _ := rest.Run(context.Background())
	if a.Generation != b.Generation || !reflect.DeepEqual(a.Members, b.Members) {
		t.Errorf("a restored run diverged: generation %d vs %d, best %g vs %g", a.Generation, b.Generation, a.Stats.BestScore, b.Stats.BestScore)
	}
	bad := st
	bad.Version = 99
	if err := fresh().Restore(bad); err == nil {
		t.Error("another layout restored")
	}
}

// TestAdaptiveStrengthFollowsSuccess rises after a better best and falls after
// a stall, within its bounds.
func TestAdaptiveStrengthFollowsSuccess(t *testing.T) {
	s := AdaptiveStrength[float64](0.2, 0.1, 0.01, 0.5, 2)
	_, a := s(0, PoolStats[float64]{BestScore: 1})
	_, b := s(1, PoolStats[float64]{BestScore: 2})
	_, c := s(2, PoolStats[float64]{BestScore: 2})
	_, d := s(3, PoolStats[float64]{BestScore: 2})
	if a != 0.1 || b != 0.2 || c != 0.1 || d != 0.05 {
		t.Errorf("strengths %g %g %g %g", a, b, c, d)
	}
	for i := range 20 {
		_, d = s(4+i, PoolStats[float64]{BestScore: 2})
	}
	if d != 0.01 {
		t.Errorf("fell past the floor to %g", d)
	}
}

// TestMemoizeScoresAKeyOnce counts evaluations of two keys asked from many
// workers at once, a call for a key in flight waiting for its score, and one
// scored under a stopped context scored again
func TestMemoizeScoresAKeyOnce(t *testing.T) {
	var calls atomic.Int64
	eval := Memoize(func(g []int) string { return fmt.Sprint(g) }, func(_ context.Context, g []int) float64 {
		calls.Add(1)
		time.Sleep(10 * time.Millisecond) // so the calls for a key meet in flight
		return float64(g[0])
	})
	keys := [][]int{{1, 2}, {2, 1}}
	Parallel(WithWorkers(context.Background(), 8), 48, func(ctx context.Context, i int) {
		if got := eval(ctx, keys[i%2]); got != float64(keys[i%2][0]) {
			t.Errorf("%v scored %v", keys[i%2], got)
		}
	})
	if n := calls.Load(); n != 2 {
		t.Errorf("%d evaluations for two keys", n)
	}
	stopped, stop := context.WithCancel(context.Background())
	stop()
	eval(stopped, []int{3})
	eval(context.Background(), []int{3})
	if n := calls.Load(); n != 4 {
		t.Errorf("a score under a stopped context was kept: %d evaluations", n)
	}
}

// TestCategoricalPerturbatorStaysInItsCategories moves elements only to other
// categories of their own count, at the rate asked.
func TestCategoricalPerturbatorStaysInItsCategories(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	cp := &CategoricalPerturbator{Categories: 4, Per: []int{1, 2}}
	moved := 0
	for range 1000 {
		g := []int{0, 1, 3, 2}
		cp.Perturb(&g, 0.5, 0, rng)
		if g[0] != 0 || g[1] < 0 || g[1] > 1 || g[2] < 0 || g[2] > 3 || g[3] < 0 || g[3] > 3 {
			t.Fatalf("left its categories: %v", g)
		}
		if g[2] != 3 {
			moved++
		}
	}
	if moved < 400 || moved > 600 {
		t.Errorf("moved %d of 1000 at rate 0.5", moved)
	}
}
