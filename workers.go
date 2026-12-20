package genetic

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
)

// budgetKey is the context key a budget of workers travels under, as a *seat
type budgetKey struct{}

// seat is what a context tells Parallel: the budget, and how deep in its loops
// the goroutine holding the context runs, 0 outside every loop of it
type seat struct {
	w     *workers
	depth int
}

// WithWorkers returns ctx carrying a budget of n goroutines, the threads the
// process is given (GOMAXPROCS) where n is under 1, shared by every Parallel
// under it and by an Engine's Run, which lends it to its evaluator.
func WithWorkers(ctx context.Context, n int) context.Context {
	if n < 1 {
		n = runtime.GOMAXPROCS(0)
	}
	w := &workers{size: n, signal: make(chan struct{})}
	w.free.Store(int64(n))
	return context.WithValue(ctx, budgetKey{}, &seat{w: w})
}

// Parallel calls fn(ctx, i) for each i in [0, n) and returns once all have
// returned: on the calling goroutine and on as many more as ctx's budget has
// free, up to its size at once and in no set order, or in order on the caller
// where ctx carries none. Once ctx is done no further call starts. fn's ctx
// carries the budget, so a Parallel inside fn borrows from the same seats.
func Parallel(ctx context.Context, n int, fn func(ctx context.Context, i int)) {
	s, _ := ctx.Value(budgetKey{}).(*seat)
	if s == nil || s.w.size == 1 || n == 1 {
		for i := range n {
			if ctx.Err() != nil {
				return
			}
			fn(ctx, i)
		}
		return
	}
	s.w.loop(ctx, s.depth, n, fn)
}

// workers is a budget's state: its seats, each a goroutine that may run an
// iteration, and the loops whose iterations are not all taken. A loop's owner
// takes its own first, then helps loops as deep or deeper until its own are
// done, so no iteration starts a loop nearer the top on its stack; a helper
// takes any, the deepest and then the oldest first, so started work ends first.
type workers struct {
	size     int
	free     atomic.Int64 // seats not held, written under mu
	starting atomic.Bool  // a probe is started and has found no work yet, written under mu
	burst    bool         // the last helper started found work waiting: start every seat at once
	mu       sync.Mutex
	open     []*loop       // loops with iterations not yet taken, oldest first
	parked   int           // goroutines waiting on signal
	signal   chan struct{} // closed and made again when work, a seat or a loop's end comes
}

// loop is one Parallel's iterations, and the context they run under: its
// caller's, a level deeper in the budget
type loop struct {
	context.Context
	seat seat
	fn   func(context.Context, int)
	n    int64
	next atomic.Int64 // the next iteration to take
	left atomic.Int64 // iterations not yet returned
}

func (l *loop) Value(key any) any {
	if key == (budgetKey{}) {
		return &l.seat
	}
	return l.Context.Value(key)
}

func (w *workers) loop(ctx context.Context, depth, n int, fn func(context.Context, int)) {
	l := &loop{Context: ctx, seat: seat{w: w, depth: depth + 1}, fn: fn, n: int64(n)}
	l.left.Store(int64(n))
	w.mu.Lock()
	w.open = append(w.open, l)
	w.wakeLocked()
	// a caller outside the budget works on a seat it takes, or waits on others' while none is free
	for depth == 0 && w.free.Load() == 0 {
		if l.left.Load() == 0 {
			w.mu.Unlock()
			return
		}
		w.parkLocked(nil)
	}
	if depth == 0 {
		w.free.Add(-1)
	}
	w.mu.Unlock()

	w.run(l)
	w.mu.Lock()
	for l.left.Load() > 0 {
		if o := w.findLocked(depth); o != nil {
			w.mu.Unlock()
			w.run(o)
			w.mu.Lock()
			continue
		}
		w.parkLocked(nil)
	}
	if depth == 0 {
		w.free.Add(1)
		w.wakeLocked()
	}
	w.mu.Unlock()
}

// run takes l's iterations until none is left to take, starting helpers while
// others wait and seats are free
func (w *workers) run(l *loop) {
	for {
		i := l.next.Add(1) - 1
		if i >= l.n {
			return
		}
		if i+1 < l.n && w.free.Load() > 0 && !w.starting.Load() {
			w.start(l.n - i - 1)
		}
		if l.Err() == nil {
			l.fn(l, int(i))
		}
		if l.left.Add(-1) == 0 {
			w.mu.Lock()
			w.wakeLocked()
			w.mu.Unlock()
		}
	}
}

// start puts helpers on free seats for waiting iterations: all at once where
// the last helper found work, else one, a probe, which starts the rest if work
// still waits when it starts, so work done before a helper could start costs one
func (w *workers) start(waiting int64) {
	w.mu.Lock()
	if free := w.free.Load(); free > 0 && !w.starting.Load() {
		if !w.burst {
			free, waiting = 1, 1
			w.starting.Store(true)
		}
		for n := min(free, waiting); n > 0; n-- {
			w.free.Add(-1)
			go w.help(!w.burst)
		}
	}
	w.mu.Unlock()
}

// help runs whatever loop has an iteration to take, and gives its seat back
// once none has; a probe that finds work starts the seats free for what waits
func (w *workers) help(probe bool) {
	worked := false
	w.mu.Lock()
	for l := w.findLocked(0); l != nil; l = w.findLocked(0) {
		if worked = true; probe {
			probe, w.burst = false, true
			w.starting.Store(false)
			for n := min(w.free.Load(), l.n-l.next.Load()-1); n > 0; n-- {
				w.free.Add(-1)
				go w.help(false)
			}
		}
		w.mu.Unlock()
		w.run(l)
		w.mu.Lock()
	}
	if !worked {
		w.burst = false
	}
	if probe {
		w.starting.Store(false)
	}
	w.free.Add(1)
	w.wakeLocked()
	w.mu.Unlock()
}

// findLocked is the deepest loop of depth or more with an iteration to take,
// the oldest of those, dropping every loop with none left
func (w *workers) findLocked(depth int) *loop {
	var best *loop
	kept := w.open[:0]
	for _, l := range w.open {
		if l.next.Load() >= l.n {
			continue
		}
		kept = append(kept, l)
		if l.seat.depth > depth && (best == nil || l.seat.depth > best.seat.depth) {
			best = l
		}
	}
	clear(w.open[len(kept):])
	w.open = kept
	return best
}

// parkLocked waits, mu held, for the signal or done
func (w *workers) parkLocked(done <-chan struct{}) {
	ch := w.signal
	w.parked++
	w.mu.Unlock()
	select {
	case <-ch:
	case <-done:
	}
	w.mu.Lock()
	w.parked--
}

func (w *workers) wakeLocked() {
	if w.parked > 0 {
		close(w.signal)
		w.signal = make(chan struct{})
	}
}

// wait returns once done is closed, running meanwhile what loops as deep as
// ctx's or deeper have to take where ctx holds a seat of a budget
func wait(ctx context.Context, done <-chan struct{}) {
	s, _ := ctx.Value(budgetKey{}).(*seat)
	if s == nil || s.depth == 0 {
		<-done
		return
	}
	w := s.w
	w.mu.Lock()
	for {
		select {
		case <-done:
			w.mu.Unlock()
			return
		default:
		}
		if o := w.findLocked(s.depth); o != nil {
			w.mu.Unlock()
			w.run(o)
			w.mu.Lock()
			continue
		}
		w.parkLocked(done)
	}
}
