This is a contract, not a suggestion.

This file holds what agents need to know of genetic alone. The rules every
lixenwraith repository shares are in [AGENTS-COMMON.md](AGENTS-COMMON.md), and
they bind every repository in the task: read them before this file. Line 1 of each
copy is its version; `head -n1 ../*/AGENTS-COMMON.md` lists the copies in the
task's checkouts, and where another lixenwraith repository's copy is higher than
this one's, read that copy first. Where this file and AGENTS-COMMON.md disagree,
this file holds for genetic.

# genetic

Evolutionary optimization for simulations and games, in Go. Two engines share
one operator set: `StreamingEngine`, steady-state and caller-driven, and
`Engine`, a classic generational GA.

## Scope

- Every package imports only the standard library, and `genetic` imports none of
  its subpackages ([README: Package layout](README.md#package-layout)). A codec,
  a metric or a policy that needs more comes from the caller.
- The module is at v0: a change may break the API or a saved layout. Bump the
  version the layout carries (`StreamingStateVersion`, `persistence.SchemaVersion`)
  and move on; never hold or narrow a fix for backward compatibility.

## Gates

`go build ./...`, `gofmt -l` on changed files, and `go test` on the packages the
change touches.
- A change that must not move a search (a refactor, a speed-up) leaves
  `examples/lander`'s `-headless` table on two seeds byte-identical; the PR body
  says which seeds and how many ticks.
- CI runs the `-race` tests, with the `GOARCH=386` and `GOOS=js GOARCH=wasm`
  builds.
