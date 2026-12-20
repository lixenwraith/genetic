# Performance

What the engines cost, read on the benchmarks the repository keeps (`go test
-run X -bench .`), before and after the pass that lent a batch engine's workers
to its evaluator: a Xeon at 2.1 GHz of four threads (`GOMAXPROCS` 4), Go 1.27.4,
the median of six runs, four for a millisecond's evaluator, the two builds run
in turn and read by `benchstat`.

## The engines' own cost

A free generation of 64 members of 16 genes on one thread is three quarters
operators and their draws, a fifth the sort and the rest the evaluation and the
free list. On four threads it spent a fifth more waking and parking the workers
it started each generation, in ten allocations; scored on its caller, with one
helper started while a candidate waits and the rest only once one finds work
still waiting, it starts one and allocates one:

```
a generation of 64, free     before     after
1 thread                     26.6 µs    27.0 µs    0 allocations, 0
4 threads                    45.6 µs    37.6 µs    10 allocations, 1
```

`Engine.Run`, ten generations under an evaluator that costs nothing and one
that costs a millisecond:

```
pool  threads     free evaluator          1 ms evaluator
                  before     after        before     after
12    1            50 µs      48 µs        93 ms      94 ms
12    4           147 µs      60 µs        27 ms      27 ms
12    8           162 µs      59 µs        26 ms      26 ms
32    1           130 µs     130 µs       309 ms     316 ms
32    4           268 µs     161 µs        86 ms      86 ms
32    8           315 µs     151 µs        83 ms      84 ms
128   1           678 µs     670 µs       1.34 s     1.38 s
128   4           961 µs     806 µs       354 ms     349 ms
128   8          1035 µs     799 µs       349 ms     346 ms
```

The millisecond's column moves within its noise. Its pool of 12 on four threads
read 6.5% slower while helpers started one after another, each waiting on an
idle thread's wake: a budget whose last helper found work waiting now starts
every free seat at once.

## A score in parts

Eleven candidates a generation (a pool of 12, one elite), each the sum of 200
parts its evaluator runs through `Parallel`, and before it in turn. On four
threads the candidates' three rounds become the parts' even share; 24 workers,
whose parts sleep a millisecond so the cores do not count, show what a machine of
24 threads gets (`TestEngine_AScoreInPartsKeepsItsWorkersBusy`):

```
                                                    before     after
4 threads, parts of 50 µs of work: a generation     30.5 ms    27.4 ms
24 workers, parts of 1 ms asleep: a generation       225 ms     107 ms
24 workers: parts in flight through it                11.0       23.9
```

## Memoize and the streaming engine

`Memoize` read from four threads at once, over 16 and over 1,024 keys, a score
held: 99 and 145 ns before, under one lock, 31 and 28 ns after, read with none.
The streaming engine's propose and report path is unchanged, 310 ns from one
thread and 644 from every thread, in three allocations: the two stats snapshots
it publishes and the copy its caller keeps.
