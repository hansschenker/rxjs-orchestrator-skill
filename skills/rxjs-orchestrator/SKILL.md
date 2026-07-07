---
name: rxjs-orchestrator
description: >-
  Design and write RxJS orchestration code for common async patterns. Use when
  the user wants to implement live search, parallel HTTP requests, polling,
  sequential pipelines, retry logic, stream combination, or any async
  coordination with observables. Trigger on: "rxjs for X", "live search rxjs",
  "parallel requests rxjs", "polling rxjs", "combine streams", "rxjs pipeline",
  "retry with rxjs", "rxjs pattern for X". Also trigger when the user describes
  a multi-step async job and wants it modelled as observables, even if they
  never say "rxjs". Do NOT use for single-operator questions — answer those
  directly.
---

# RxJS Orchestrator

Turn an async coordination problem into a **typed, composable RxJS stream**.

The deep material lives in two reference files:

- `references/api-reference.md` — every operator you'll reach for, its signature,
  and what breaks if you misuse it.
- `references/patterns.md` — 10 named patterns with runnable TypeScript, mapped
  to use cases: live search, fan-out, polling, retry, loop, etc.

Starter templates are in `assets/templates/`. Three worked examples are in
`assets/examples/`.

---

## Step 1 — Confirm this needs RxJS orchestration

Not every async problem needs a stream. Be honest:

| The job | Right tool |
|---|---|
| A single `fetch` call | `async/await` — no stream |
| One event handler, no coordination | `addEventListener` — no stream |
| Multi-source, cancellable, composable async | **RxJS** ✅ |

RxJS earns its weight when work is **event-driven**, **cancellable**, or needs
**coordination across multiple async sources**. If the user describes one of
those — or the use case is live search, polling, parallel requests, retry, or
combining UI events with data — proceed.

---

## Step 2 — Answer the two questions that pick your operator

These two questions resolve the operator choice in almost every case. Write the
answers down before touching code.

### Question 1 — What happens to in-flight work when a new trigger arrives?

This picks the **flattening operator** — the single most common source of RxJS bugs.

| Answer | Operator | Canonical use case |
|---|---|---|
| Cancel it, only care about the latest | `switchMap` | Live search, typeahead, navigation |
| Queue it, run in order | `concatMap` | Sequential writes, ordered side-effects |
| Ignore the new trigger | `exhaustMap` | Prevent double-submit, button debounce |
| Run all of them concurrently | `mergeMap` | Fire-and-forget, parallel pipelines |

**If no new trigger can arrive mid-flight** (a fixed list run once), skip this
question and go straight to Question 2.

### Question 2 — Do you need all results at once, or can you use each as it arrives?

| Answer | Operator |
|---|---|
| All at once (combine, dedup, count) | `forkJoin` |
| As each arrives | `mergeMap` |

`forkJoin` is a **barrier** — it waits for every inner observable to complete
before emitting anything. `mergeMap` emits each result the moment it lands.
Default to `mergeMap`; reach for `forkJoin` only when the next step genuinely
needs the full set.

---

## Step 3 — Pick the pattern

Match the job to one of the 10 patterns in `references/patterns.md`:

| Use case | Pattern |
|---|---|
| Search input, typeahead, navigation | **Pattern 1 — Live Search** |
| Fire N requests, combine results | **Pattern 2 — Parallel Fan-out** |
| Steps that must run in order | **Pattern 3 — Sequential Pipeline** |
| Steps that can run concurrently per item | **Pattern 4 — Concurrent Pipeline** |
| Prevent duplicate submissions | **Pattern 5 — Prevent Double Submit** |
| Check for updates on a schedule | **Pattern 6 — Polling** |
| Collect until a target count | **Pattern 7 — Accumulate to Target** |
| Keep searching until nothing new found | **Pattern 8 — Discovery Loop** |
| Retry on failure with backoff | **Pattern 9 — Resilient Request** |
| Share expensive work across subscribers | **Pattern 10 — Cache + Multicast** |

Read the chosen pattern, copy the template, and adapt it to the actual types.

---

## Step 4 — Write the stream

### The file shape

Every stream file should export a factory function, not a bare observable. This
makes testing and reuse straightforward.

```ts
import { Observable, switchMap, debounceTime, distinctUntilChanged } from 'rxjs'

export function liveSearch$(
  query$: Observable<string>,
  search: (q: string) => Observable<Result[]>
): Observable<Result[]> {
  return query$.pipe(
    debounceTime(300),
    distinctUntilChanged(),
    switchMap(search),
  )
}
```

Rules:
- **Name observables with a `$` suffix** — `query$`, `result$`, `destroy$`.
- **Always type the return** — `Observable<T>`, never `Observable<any>`.
- **Define schemas / interfaces before the stream** — one `interface` per
  meaningful shape, not inline object types.
- **Pass async work as a function argument**, not imported inside — it makes
  the stream testable.

### Handling errors at the right level

The scope of `catchError` determines what survives a failure.

```ts
// ❌ Wrong — one HTTP error kills the whole search stream
query$.pipe(
  switchMap(search),
  catchError(() => EMPTY),  // stream ends here on first error
)

// ✅ Right — error contained to the inner observable, stream continues
query$.pipe(
  switchMap(q =>
    search(q).pipe(
      catchError(() => of([]))  // this query returns empty; next query still works
    )
  ),
)
```

Always put `catchError` **inside** the inner observable for streams that must
survive individual failures.

### Unsubscription

Every subscription must eventually end. Three patterns in order of preference:

```ts
// 1. Angular / framework: async pipe handles it automatically
results$ | async

// 2. Component with a destroy signal
query$.pipe(takeUntil(this.destroy$))

// 3. Imperative: store and call
const sub = query$.subscribe(...)
sub.unsubscribe()
```

---

## Step 5 — Check the gotchas

Run through this list before handing over the code:

- **Wrong flattening operator.** Live search with `mergeMap` shows stale results
  when a slow earlier request resolves after a fast later one. Live search always
  needs `switchMap`.
- **Subscribing inside `mergeMap`.** Writing `mergeMap(x => { fetch(x).then(...); return EMPTY })` 
  creates untracked subscriptions. The inner work must return an observable.
- **`forkJoin([])`.** `forkJoin` with an empty array completes immediately
  without emitting — guard with `if (!items.length) return of([])`.
- **`expand` without a stop.** `expand` is recursive — without `takeWhile` or a
  `take`, it runs forever.
- **`shareReplay` without `{ refCount: true }`.** Without `refCount`, the source
  stays subscribed even after all subscribers unsubscribe, leaking memory.
  Default to `shareReplay({ bufferSize: 1, refCount: true })`.
- **`combineLatest` not emitting.** `combineLatest` waits until every source has
  emitted at least once. If one source never emits, the combined stream never
  starts. Use `startWith` on sources that might be slow.
- **Retry inside the wrong scope.** `retry(3)` on the outer stream retries the
  *entire* chain including the source. Usually you want `retry` only on the inner
  HTTP call.

---

## Worked example — live search

The shape: user types → debounce 300 ms → cancel previous request → fetch →
display. Classic `switchMap` case.

```ts
import {
  Observable, Subject, EMPTY,
  switchMap, debounceTime, distinctUntilChanged, catchError, shareReplay,
} from 'rxjs'

interface SearchResult {
  id: string
  title: string
}

export function liveSearch$(
  query$: Observable<string>,
  fetch: (q: string) => Observable<SearchResult[]>,
): Observable<SearchResult[]> {
  return query$.pipe(
    debounceTime(300),
    distinctUntilChanged(),
    switchMap(q =>
      q.trim().length < 2
        ? EMPTY
        : fetch(q).pipe(catchError(() => EMPTY))
    ),
  )
}
```

Usage:
```ts
const querySubject = new Subject<string>()
const results$ = liveSearch$(querySubject, q => fromFetch(`/api/search?q=${q}`, {
  selector: r => r.json() as Promise<SearchResult[]>,
}))

inputEl.addEventListener('input', e => querySubject.next(e.target.value))
results$.subscribe(results => renderList(results))
```

Trace it: user types "rx" → 300 ms wait → request starts → user types "rxjs"
before the response → previous request cancelled (`switchMap`) → new request
starts → result renders. No stale results, no race condition.

---

## When the user wants to learn, not just get code

If the request is "explain RxJS operators" rather than "build me a stream", walk
them through `references/api-reference.md` — it groups operators by purpose and
explains the tradeoffs. Then offer to scaffold their use case from a template so
they have something runnable to study.
