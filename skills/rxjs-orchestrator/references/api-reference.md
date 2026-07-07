# RxJS Orchestration — Operator Reference

Grouped by purpose. Each section covers what the operator does, its signature,
when to use it vs the alternatives, and what breaks if you misuse it.

---

## Contents

1. [Flattening operators](#1-flattening-operators) — the most important group
2. [Combination operators](#2-combination-operators)
3. [Iteration operators](#3-iteration-operators)
4. [Accumulation operators](#4-accumulation-operators)
5. [Control operators](#5-control-operators)
6. [Time operators](#6-time-operators)
7. [Error handling](#7-error-handling)
8. [Multicasting](#8-multicasting)
9. [Creation helpers](#9-creation-helpers)
10. [Caps and limits](#10-caps-and-limits)

---

## 1. Flattening operators

These are the operators you choose in Step 2 of the skill. They all do the same
thing — subscribe to an inner observable for each outer value — but differ in
what they do when a new outer value arrives while an inner observable is still
active.

### `switchMap`

```ts
switchMap<T, R>(project: (value: T) => Observable<R>): Observable<R>
```

**Cancels** the previous inner observable when a new outer value arrives. Only
the latest inner observable's results flow through.

Use when: you only care about the response to the **most recent** input. Live
search, typeahead, route navigation, any "latest wins" scenario.

```ts
searchQuery$.pipe(
  debounceTime(300),
  switchMap(q => http.get<Result[]>(`/search?q=${q}`)),
)
```

**Breaks when:** order matters or every request must complete (e.g. saving user
data — `switchMap` could cancel an in-flight save).

---

### `concatMap`

```ts
concatMap<T, R>(project: (value: T) => Observable<R>): Observable<R>
```

**Queues** inner observables. Subscribes to the next only after the current
completes. Preserves order. Can accumulate a backlog.

Use when: order matters and every emission must be processed — sequential writes,
ordered side-effects, upload queues.

```ts
saveAction$.pipe(
  concatMap(data => http.post('/save', data)),
)
```

**Breaks when:** the source emits faster than the inner can complete — the
queue grows unboundedly. Add a `bufferCount` or `throttle` upstream if needed.

---

### `mergeMap` (alias: `flatMap`)

```ts
mergeMap<T, R>(
  project: (value: T) => Observable<R>,
  concurrent?: number
): Observable<R>
```

**Runs all** inner observables concurrently. Emits results as they arrive,
with no ordering guarantee. The `concurrent` parameter caps active inner
subscriptions (default: unlimited).

Use when: independence — requests do not depend on each other and order does not
matter. Parallel file processing, fire-and-forget logging, concurrent pipelines.

```ts
fileIds$.pipe(
  mergeMap(id => loadFile$(id), 5),  // max 5 concurrent
)
```

**Breaks when:** you want cancellation (use `switchMap`) or ordering (use
`concatMap`). Also breaks for live search — a slow earlier request can resolve
after a fast later one, showing stale results.

---

### `exhaustMap`

```ts
exhaustMap<T, R>(project: (value: T) => Observable<R>): Observable<R>
```

**Ignores** new outer values while an inner observable is active. The current
inner must complete before a new one can start.

Use when: the first action must finish before another can begin — form submit
buttons, login flows, preventing double-writes.

```ts
submitClick$.pipe(
  exhaustMap(() => http.post('/submit', formData)),
)
```

**Breaks when:** the user genuinely wants to cancel and retry (use `switchMap`).

---

### Choosing between them — the decision table

| New event arrives while previous is in-flight | Operator |
|---|---|
| Cancel previous, only care about latest | `switchMap` |
| Queue it, run in order after current | `concatMap` |
| Ignore it, current must finish first | `exhaustMap` |
| Run both concurrently | `mergeMap` |

---

## 2. Combination operators

### `forkJoin`

```ts
forkJoin(sources: ObservableInput[]): Observable<any[]>
forkJoin(sourcesObject: { [key: string]: ObservableInput }): Observable<{ [key: string]: any }>
```

Waits for **all** sources to complete, then emits one array (or object) of their
last values. A barrier — nothing emits until every source has finished.

Use when: you need all results before the next step — parallel requests where
the response handler needs all data, combining configuration from multiple APIs.

```ts
forkJoin([
  http.get<User>('/user'),
  http.get<Settings>('/settings'),
]).subscribe(([user, settings]) => init(user, settings))
```

**Breaks when:**
- Any source errors — the whole `forkJoin` errors. Wrap each source in
  `catchError` if partial failure is acceptable.
- Array is empty — `forkJoin([])` completes immediately without emitting.
  Guard: `items.length ? forkJoin(items) : of([])`.
- Sources are long-lived (never complete) — `forkJoin` never emits.

---

### `combineLatest`

```ts
combineLatest(sources: ObservableInput[]): Observable<any[]>
```

Emits an array of the **latest value from each source** whenever any source
emits — but only after every source has emitted at least once.

Use when: derived state from multiple streams — a form's validity from multiple
field streams, a view model from user + filters + pagination.

```ts
combineLatest([user$, filters$, page$]).pipe(
  switchMap(([user, filters, page]) => fetchResults$(user, filters, page))
)
```

**Breaks when:** one source never emits — the combined stream never starts. Fix
with `startWith(initialValue)` on the slow source.

---

### `merge`

```ts
merge(...sources: ObservableInput[]): Observable<any>
```

Subscribes to all sources simultaneously and emits values from each as they
arrive — no waiting, no combining.

Use when: multiple event sources that feed the same handler — keyboard shortcuts
and button clicks both triggering the same action.

```ts
merge(keyboardSave$, buttonSave$).pipe(
  exhaustMap(() => save$())
)
```

---

### `zip`

```ts
zip(...sources: ObservableInput[]): Observable<any[]>
```

Pairs the Nth emission of each source together. Emits when all sources have
emitted their Nth value.

Use when: strict pairing — animate a list where each item has both a "start" and
"end" event that must be matched positionally.

Rarely needed in practice. Prefer `combineLatest` for state combination and
`forkJoin` for parallel requests.

---

## 3. Iteration operators

### `expand`

```ts
expand<T>(project: (value: T) => Observable<T>): Observable<T>
```

Recursively applies `project` to each emission and merges the results back into
the stream. The RxJS equivalent of a `while` loop or `expand` in a workflow.

**Always pair with `takeWhile` or `take`** — without a stop condition, it runs
forever.

```ts
// Paginate until no next page
fetchPage$(1).pipe(
  expand(page => page.nextPage ? fetchPage$(page.nextPage) : EMPTY),
  takeWhile(page => page.items.length > 0),
)
```

---

### `repeat`

```ts
repeat(count?: number | RepeatConfig): MonoTypeOperatorFunction<T>
```

Re-subscribes to the source after it completes. With `{ delay }`, waits before
re-subscribing.

```ts
http.get('/status').pipe(
  repeat({ delay: 5000 }),  // poll every 5 seconds
  takeUntil(stop$),
)
```

---

### `interval` / `timer`

```ts
interval(period: number): Observable<number>
timer(dueTime: number, intervalOrScheduler?: number): Observable<number>
```

`interval(n)` emits 0, 1, 2, … every `n` ms starting immediately.
`timer(d, n)` emits after delay `d`, then every `n` ms.

Use `timer` for polling (first tick after delay), `interval` for metronomes.

```ts
timer(0, 10000).pipe(       // immediately, then every 10s
  switchMap(() => fetchStatus$()),
  takeUntil(stop$),
)
```

---

## 4. Accumulation operators

### `scan`

```ts
scan<T, R>(accumulator: (acc: R, value: T) => R, seed: R): Observable<R>
```

Running accumulation — emits the accumulated value after every source emission.
Like `Array.reduce` but streams the intermediate results.

```ts
addToCart$.pipe(
  scan((cart, item) => [...cart, item], [] as CartItem[])
)
```

---

### `reduce`

```ts
reduce<T, R>(accumulator: (acc: R, value: T) => R, seed: R): Observable<R>
```

Like `scan` but emits only the final accumulated value when the source completes.

---

### `toArray`

```ts
toArray<T>(): Observable<T[]>
```

Collects all emissions into an array and emits it when the source completes.
Equivalent to `reduce((acc, v) => [...acc, v], [])`.

Use after `forkJoin` alternatives or any bounded source that you need as an array
for the next step.

---

## 5. Control operators

### `takeUntil`

```ts
takeUntil<T>(notifier: Observable<any>): Observable<T>
```

Completes the stream when the notifier emits. The canonical cleanup mechanism
for component-scoped subscriptions.

```ts
this.data$.pipe(
  takeUntil(this.destroy$),
).subscribe(render)

ngOnDestroy() { this.destroy$.next(); this.destroy$.complete() }
```

---

### `takeWhile`

```ts
takeWhile<T>(predicate: (value: T) => boolean, inclusive?: boolean): Observable<T>
```

Completes the stream when the predicate returns false. Use for budget guards and
loop stops.

```ts
results$.pipe(
  takeWhile(acc => acc.length < 100),
)
```

`inclusive: true` emits the value that triggered the stop (the first false).

---

### `filter`

```ts
filter<T>(predicate: (value: T) => boolean): Observable<T>
```

Passes only values where the predicate is true. Combine with `distinctUntilChanged`
to suppress duplicate emissions.

---

### `distinctUntilChanged`

```ts
distinctUntilChanged<T>(comparator?: (previous: T, current: T) => boolean): Observable<T>
```

Suppresses consecutive duplicate emissions. Essential in live search to avoid
refetching when the user selects the same character.

---

## 6. Time operators

### `debounceTime`

```ts
debounceTime<T>(dueTime: number): Observable<T>
```

Waits `dueTime` ms after the last emission before passing the value through.
Resets the timer on each new emission.

Live search standard: 250–300 ms.

---

### `throttleTime`

```ts
throttleTime<T>(duration: number, scheduler?, config?: ThrottleConfig): Observable<T>
```

Emits the first value in a window, then ignores the rest until the window
expires. Opposite behaviour to `debounceTime`.

Use for rate-limiting scroll events, resize events, mousemove.

---

### `auditTime`

```ts
auditTime<T>(duration: number): Observable<T>
```

Emits the **last** value in a window after the window expires — like
`throttleTime` but takes the last, not the first.

Use when you want to emit at a fixed rate but always show the most recent value.

---

### `delay`

```ts
delay<T>(due: number | Date): Observable<T>
```

Delays each emission by a fixed amount. Use in retry strategies.

---

## 7. Error handling

### `catchError`

```ts
catchError<T, O extends ObservableInput<any>>(
  selector: (err: any, caught: Observable<T>) => O
): Observable<T | ObservedValueOf<O>>
```

Intercepts an error and returns a fallback observable. **Scope matters critically:**

```ts
// Outer catchError — one error ends the whole stream
source$.pipe(
  mergeMap(fetch$),
  catchError(() => of(fallback))   // stream ends after first error
)

// Inner catchError — errors contained per item, stream continues
source$.pipe(
  mergeMap(x => fetch$(x).pipe(
    catchError(() => of(null))     // this item fails gracefully; next proceeds
  ))
)
```

Always put `catchError` inside the inner observable for streams that must
survive individual failures.

---

### `retry`

```ts
retry(count: number | RetryConfig): MonoTypeOperatorFunction<T>
```

Re-subscribes to the source on error, up to `count` times.

```ts
// Simple: retry 3 times
http.get('/data').pipe(retry(3))

// With delay: exponential backoff
http.get('/data').pipe(
  retry({
    count: 3,
    delay: (error, retryCount) => timer(Math.pow(2, retryCount) * 1000)
  })
)
```

---

## 8. Multicasting

### `shareReplay`

```ts
shareReplay(bufferSize: number): MonoTypeOperatorFunction<T>
shareReplay(config: ShareReplayConfig): MonoTypeOperatorFunction<T>
```

Multicasts the source and replays the last `bufferSize` emissions to new
subscribers. The canonical cache operator.

**Always use `{ bufferSize: 1, refCount: true }`** unless you have a specific
reason not to:

```ts
const config$ = http.get('/config').pipe(
  shareReplay({ bufferSize: 1, refCount: true })
)
```

- `bufferSize: 1` — replay the last value to late subscribers.
- `refCount: true` — unsubscribe from the source when all subscribers unsubscribe
  (prevents memory leaks). Without it, the source stays active forever.

---

### `share`

```ts
share(): MonoTypeOperatorFunction<T>
```

Multicasts without replay. New subscribers miss past emissions. Use for
event streams where only future events matter.

---

### `Subject` / `BehaviorSubject` / `ReplaySubject`

```ts
new Subject<T>()           // no initial value, no replay
new BehaviorSubject<T>(v)  // emits current value to new subscribers
new ReplaySubject<T>(n)    // replays last n emissions
```

Subjects are both an observable and an observer — you push values into them with
`.next()`. Use as an adapter between imperative code and observable pipelines.

```ts
const search$ = new Subject<string>()
inputEl.addEventListener('input', e => search$.next(e.target.value))
```

---

## 9. Creation helpers

| Creator | Use |
|---|---|
| `of(v1, v2, …)` | Sync emissions from known values |
| `from(array \| promise \| iterable)` | Wrap arrays, Promises, iterables |
| `fromEvent(el, 'click')` | DOM or Node.js events |
| `fromFetch(url, options?)` | Fetch API, cancels on unsubscribe |
| `EMPTY` | Completes immediately, emits nothing |
| `NEVER` | Never emits, never completes |
| `throwError(() => err)` | Immediately errors |
| `defer(() => observable$)` | Lazy creation — re-runs factory on each subscribe |

---

## 10. Caps and limits

| Concern | Default | How to control |
|---|---|---|
| `mergeMap` concurrency | Unlimited | Pass `concurrent` as second arg: `mergeMap(fn, 5)` |
| `forkJoin` with empty array | Completes without emitting | Guard: `arr.length ? forkJoin(arr) : of([])` |
| `expand` without stop | Infinite | Always pair with `takeWhile` or `take(n)` |
| `shareReplay` without refCount | Source never unsubscribes | Use `{ refCount: true }` |
| `combineLatest` stall | Waits for all sources to emit | Use `startWith` on slow sources |
| `BehaviorSubject` after complete | Ignores `.next()` | Check `.closed` before calling `.next()` |
