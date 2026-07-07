# RxJS Orchestration Patterns

Two sections:

- **Part A — Foundational patterns** apply to *every* stream you write. They are
  the opinionated defaults for error handling, concurrency, subscription
  lifecycle, and logging. Decide these once per project; apply consistently.
- **Part B — Use-case patterns** map to specific jobs: live search, parallel
  fetch, polling, retry, loop, etc.

---

# Part A — Foundational Patterns

These are not optional extras. They are the decisions that determine whether a
stream is safe and debuggable. Pick a stance for each and stick to it.

---

## F1 — Error handling: contain failures at the inner level

**Rule:** `catchError` belongs inside the inner observable, not on the outer
stream. An uncaught inner error kills the outer stream permanently.

```ts
// ❌ One HTTP failure ends all future searches
query$.pipe(
  switchMap(q => search$(q)),
  catchError(() => of([])),           // stream ends here on first error
)

// ✅ Each query fails independently; the stream recovers
query$.pipe(
  switchMap(q =>
    search$(q).pipe(
      catchError(err => {
        console.error('Search failed:', err)
        return of([])                 // this query returns empty; next works fine
      })
    )
  ),
)
```

For parallel fan-outs, wrap each source individually:

```ts
forkJoin(
  endpoints.map(url =>
    http.get(url).pipe(catchError(() => of(null)))  // partial failure ok
  )
).pipe(
  map(results => results.filter(Boolean))
)
```

**When outer `catchError` is correct:** a one-shot stream (a single request)
where failure means the whole operation failed and you want to return a fallback
for the entire thing.

---

## F2 — Concurrency: cap `mergeMap`, default to 5

**Rule:** never leave `mergeMap` concurrency unbounded in production. Pick a cap
that fits your backend's limits and pass it as the second argument.

```ts
// ❌ Unbounded — can fire 1000 requests if 1000 items arrive
fileIds$.pipe(mergeMap(id => uploadFile$(id)))

// ✅ Max 5 concurrent uploads
fileIds$.pipe(mergeMap(id => uploadFile$(id), 5))
```

**Suggested defaults:**

| Use case | Concurrency |
|---|---|
| External API with rate limit | 2–3 |
| Own backend, read operations | 5–10 |
| Own backend, write operations | 3–5 |
| CPU-bound local work | `navigator.hardwareConcurrency ?? 4` |
| `forkJoin` (fixed list) | automatic — all at once |

For `forkJoin` over a large array, convert to `mergeMap` with a cap:

```ts
// ❌ forkJoin fires all 200 requests at once
forkJoin(items.map(fetchItem$))

// ✅ Controlled concurrency, still collects all results
from(items).pipe(
  mergeMap(fetchItem$, 10),
  toArray(),
)
```

---

## F3 — Subscription lifecycle: always use `takeUntil`

**Rule:** every long-lived subscription must have a teardown. The `takeUntil`
pattern is the most composable.

```ts
// Component pattern
class SearchComponent {
  private destroy$ = new Subject<void>()

  ngOnInit() {
    results$.pipe(
      takeUntil(this.destroy$)
    ).subscribe(render)
  }

  ngOnDestroy() {
    this.destroy$.next()
    this.destroy$.complete()
  }
}
```

For streams that should stop on a condition (not a lifecycle event):

```ts
// Stop when budget is exhausted
results$.pipe(takeWhile(() => budget.remaining() > 0))

// Stop after N items
stream$.pipe(take(100))

// Stop when a cancellation signal arrives
operation$.pipe(takeUntil(cancel$))
```

**Prefer the `async` pipe** in template-driven frameworks — it subscribes and
unsubscribes automatically and removes the need for manual teardown.

**Never subscribe inside `mergeMap`/`switchMap`:**

```ts
// ❌ Creates untracked inner subscriptions
source$.pipe(
  mergeMap(x => {
    innerStream$(x).subscribe(handleResult)  // not managed by the outer stream
    return EMPTY
  })
)

// ✅ Return the inner observable; the operator manages it
source$.pipe(
  mergeMap(x => innerStream$(x))
)
```

---

## F4 — Logging: use `tap` for side effects, never in operators

**Rule:** all logging, metrics, and side effects go in `tap`. Never add console
calls inside `map`, `filter`, or `mergeMap` — those are for transformations.

```ts
import { tap } from 'rxjs'

query$.pipe(
  tap(q => console.log('[search] query:', q)),
  debounceTime(300),
  tap(q => console.log('[search] debounced:', q)),
  switchMap(q => search$(q).pipe(
    tap(results => console.log('[search] results:', results.length)),
  )),
  tap({
    error: err => console.error('[search] error:', err),
    complete: () => console.log('[search] stream complete'),
  }),
)
```

**Structured `tap` for observability:**

```ts
function logOperator<T>(label: string) {
  return tap<T>({
    next:     v => console.log(`[${label}] next`, v),
    error:    e => console.error(`[${label}] error`, e),
    complete: () => console.log(`[${label}] complete`),
  })
}

// Usage
query$.pipe(
  logOperator('query'),
  switchMap(search$),
  logOperator('results'),
)
```

**In production:** swap `console.log` for your observability tool (DataDog,
Sentry, OpenTelemetry) inside the same `tap` without changing stream logic.

---

# Part B — Use-Case Patterns

---

## Pattern 1 — Live Search

**When:** user types into an input and you want to fetch results, cancelling
in-flight requests when the input changes.

**Operators:** `debounceTime` → `distinctUntilChanged` → `switchMap`

```ts
import {
  Observable, EMPTY,
  debounceTime, distinctUntilChanged, switchMap, catchError,
} from 'rxjs'

interface SearchResult {
  id: string
  title: string
}

export function liveSearch$<T>(
  query$: Observable<string>,
  fetch: (q: string) => Observable<T[]>,
  options = { debounce: 300, minLength: 2 },
): Observable<T[]> {
  return query$.pipe(
    debounceTime(options.debounce),
    distinctUntilChanged(),
    switchMap(q =>
      q.trim().length < options.minLength
        ? EMPTY
        : fetch(q).pipe(catchError(() => EMPTY))  // F1: contain errors
    ),
  )
}
```

**Also use for:** route navigation (cancel previous page load), any "latest wins"
fetch triggered by user interaction.

---

## Pattern 2 — Parallel Fan-out

Two variants. Pick based on whether you need all results at once.

### 2a. Need all results (barrier)

```ts
import { forkJoin, of, Observable } from 'rxjs'
import { catchError, map } from 'rxjs/operators'

export function parallelFetch$<T>(
  items: string[],
  fetch: (id: string) => Observable<T>,
): Observable<(T | null)[]> {
  if (!items.length) return of([])           // guard: forkJoin([]) emits nothing

  return forkJoin(
    items.map(id =>
      fetch(id).pipe(catchError(() => of(null)))  // F1: partial failure ok
    )
  )
}
```

### 2b. Process as results arrive (no barrier)

```ts
import { from, Observable } from 'rxjs'
import { mergeMap, toArray } from 'rxjs/operators'

export function parallelStream$<T>(
  items: string[],
  fetch: (id: string) => Observable<T>,
  concurrency = 5,                           // F2: always cap
): Observable<T[]> {
  return from(items).pipe(
    mergeMap(id => fetch(id), concurrency),
    toArray(),
  )
}
```

Use 2a when the next step needs everything (rendering a combined view, merging
reports). Use 2b when items can be processed independently or the list is large.

---

## Pattern 3 — Sequential Pipeline

**When:** steps must run in order and each step depends on the previous result.

**Operator:** `concatMap`

```ts
import { from, Observable } from 'rxjs'
import { concatMap, tap } from 'rxjs/operators'

interface Task { id: string; payload: unknown }
interface Result { taskId: string; output: unknown }

export function sequentialPipeline$<T extends Task, R extends Result>(
  tasks$: Observable<T>,
  process: (task: T) => Observable<R>,
): Observable<R> {
  return tasks$.pipe(
    tap(t => console.log('[pipeline] starting task', t.id)),
    concatMap(task =>
      process(task).pipe(
        tap(r => console.log('[pipeline] completed', r.taskId)),
        catchError(err => {             // F1: log and continue or rethrow
          console.error('[pipeline] task failed', task.id, err)
          throw err                     // rethrow to stop sequence on failure
        })
      )
    ),
  )
}
```

---

## Pattern 4 — Concurrent Pipeline (multi-stage, no barrier)

**When:** items flow through ordered stages but should advance independently —
item A can be in stage 2 while item B is still in stage 1.

**Operators:** nested `mergeMap`

```ts
import { Observable, from, of, mergeMap, catchError, toArray } from 'rxjs'

export function concurrentPipeline$<T, S, R>(
  items: T[],
  stage1: (item: T) => Observable<S>,
  stage2: (result: S, item: T) => Observable<R>,
  concurrency = 5,
): Observable<R[]> {
  return from(items).pipe(
    mergeMap(
      item => stage1(item).pipe(
        mergeMap(s1Result => stage2(s1Result, item)),
        catchError(err => {
          console.error('[pipeline] item failed:', err)
          return of(null as unknown as R)   // F1: failed item returns null
        })
      ),
      concurrency,                           // F2: cap outer concurrency
    ),
    toArray(),                               // collect: Observable<R> → Observable<R[]>
  )
}
```

Example: review a list of files (stage 1) then verify each finding (stage 2).
File A's findings are verified while file B is still being reviewed.

---

## Pattern 5 — Prevent Double Submit

**When:** a user action must not fire twice — form submission, payment, irreversible
operations.

**Operator:** `exhaustMap`

```ts
import { Observable, fromEvent } from 'rxjs'
import { exhaustMap, tap } from 'rxjs/operators'

export function guardedSubmit$<T>(
  trigger$: Observable<unknown>,
  submit: () => Observable<T>,
): Observable<T> {
  return trigger$.pipe(
    tap(() => console.log('[submit] triggered')),
    exhaustMap(() =>
      submit().pipe(
        tap(() => console.log('[submit] complete')),
        catchError(err => {                 // F1: error per attempt
          console.error('[submit] failed:', err)
          return of(null as unknown as T)
        })
      )
    ),
  )
}

// Usage
const saveButton$ = fromEvent(saveBtn, 'click')
guardedSubmit$(saveButton$, () => http.post('/save', data))
  .pipe(takeUntil(destroy$))              // F3: lifecycle
  .subscribe(handleSuccess)
```

---

## Pattern 6 — Polling

**When:** check for updates on a fixed schedule. Stop when a condition is met or
a signal fires.

**Operators:** `timer` → `switchMap` → `takeUntil` / `takeWhile`

```ts
import { Observable, timer } from 'rxjs'
import { switchMap, takeUntil, takeWhile, tap } from 'rxjs/operators'

export function poll$<T>(
  fetch: () => Observable<T>,
  options: {
    intervalMs: number
    initialDelayMs?: number
    until$?: Observable<unknown>
    stopWhen?: (result: T) => boolean
  },
): Observable<T> {
  const { intervalMs, initialDelayMs = 0, until$, stopWhen } = options

  let stream$ = timer(initialDelayMs, intervalMs).pipe(
    tap(tick => console.log('[poll] tick', tick)),
    switchMap(() =>
      fetch().pipe(catchError(err => {    // F1: failed tick is skipped
        console.error('[poll] fetch failed:', err)
        return EMPTY
      }))
    ),
  )

  if (stopWhen) stream$ = stream$.pipe(takeWhile(r => !stopWhen(r), true))
  if (until$)   stream$ = stream$.pipe(takeUntil(until$))

  return stream$
}

// Poll job status every 3s, stop when done or on component destroy
poll$(() => getJobStatus$(jobId), {
  intervalMs: 3000,
  stopWhen: status => status.done,
  until$: destroy$,
}).subscribe(updateUI)
```

---

## Pattern 7 — Accumulate to Target

**When:** discovery with a known goal — collect N items, process pages until you
have enough results.

**Operators:** `expand` → `takeWhile` → `reduce`

```ts
import { Observable } from 'rxjs'
import { expand, takeWhile, reduce, map } from 'rxjs/operators'

interface Page<T> { items: T[]; nextCursor: string | null }

export function accumulateUntil$<T>(
  firstPage$: Observable<Page<T>>,
  fetchPage: (cursor: string) => Observable<Page<T>>,
  target: number,
): Observable<T[]> {
  return firstPage$.pipe(
    expand(page =>
      page.nextCursor && page.items.length < target
        ? fetchPage(page.nextCursor)
        : EMPTY                           // stop expanding
    ),
    takeWhile(page => page.items.length > 0),
    reduce((acc, page) => {
      acc.push(...page.items)
      return acc
    }, [] as T[]),
    map(items => items.slice(0, target)), // trim to exact target
  )
}
```

---

## Pattern 8 — Discovery Loop (until dry)

**When:** you do not know how many items exist. Keep fetching until N consecutive
rounds find nothing new.

**Operators:** `expand` + dry-streak counter + `takeWhile`

```ts
import { of, Observable } from 'rxjs'
import { expand, takeWhile, reduce } from 'rxjs/operators'

interface DiscoveryState<T> {
  found: T[]
  seen: Set<string>
  dryStreak: number
  round: number
}

export function discoverUntilDry$<T>(
  fetch: (seen: string[]) => Observable<T[]>,
  getId: (item: T) => string,
  maxDryStreak = 2,
  maxRounds = 20,
): Observable<T[]> {
  const initial: DiscoveryState<T> = {
    found: [], seen: new Set(), dryStreak: 0, round: 0,
  }

  return of(initial).pipe(
    expand(state =>
      fetch([...state.seen]).pipe(
        map(items => {
          const fresh = items.filter(i => !state.seen.has(getId(i)))
          fresh.forEach(i => state.seen.add(getId(i)))
          const dryStreak = fresh.length === 0 ? state.dryStreak + 1 : 0
          console.log(`[discover] round ${state.round + 1}: +${fresh.length} new, dry streak ${dryStreak}`)
          return {
            found: [...state.found, ...fresh],
            seen: state.seen,
            dryStreak,
            round: state.round + 1,
          }
        }),
        catchError(() => of({ ...state, dryStreak: state.dryStreak + 1, round: state.round + 1 }))
      )
    ),
    takeWhile(
      state => state.dryStreak < maxDryStreak && state.round < maxRounds,
      true  // inclusive: emit the final state
    ),
    reduce((_, state) => state),          // keep only the last state
    map(state => state.found),
  )
}
```

---

## Pattern 9 — Resilient Request (retry + exponential backoff)

**When:** a request can transiently fail and should be retried, but not hammered.

**Operators:** `retry` with delay + `catchError` for permanent failures

```ts
import { Observable, timer } from 'rxjs'
import { retry, catchError, tap } from 'rxjs/operators'

export function resilientRequest$<T>(
  request$: Observable<T>,
  options = { maxRetries: 3, baseDelayMs: 1000 },
): Observable<T> {
  const { maxRetries, baseDelayMs } = options

  return request$.pipe(
    retry({
      count: maxRetries,
      delay: (error, attempt) => {
        const delay = baseDelayMs * Math.pow(2, attempt - 1)  // 1s, 2s, 4s
        console.warn(`[retry] attempt ${attempt}/${maxRetries}, waiting ${delay}ms`, error?.message)
        return timer(delay)
      },
    }),
    catchError(err => {
      console.error('[retry] all attempts exhausted:', err)
      throw err                           // re-throw as permanent failure
    }),
  )
}

// Usage — compose with any request
resilientRequest$(http.get<Data>('/api/data'), { maxRetries: 3, baseDelayMs: 500 })
  .subscribe({ next: handle, error: showPermanentError })
```

---

## Pattern 10 — Cache + Multicast

**When:** multiple subscribers need the same expensive data (HTTP call, computed
value) and it should only be fetched once.

**Operator:** `shareReplay({ bufferSize: 1, refCount: true })`

```ts
import { Observable } from 'rxjs'
import { shareReplay } from 'rxjs/operators'

export function cachedRequest$<T>(source$: Observable<T>): Observable<T> {
  return source$.pipe(
    shareReplay({ bufferSize: 1, refCount: true }),  // always use refCount: true
  )
}

// Service pattern
class ConfigService {
  readonly config$: Observable<Config> = this.http.get<Config>('/config').pipe(
    tap(c => console.log('[config] loaded:', c)),
    shareReplay({ bufferSize: 1, refCount: true }),
  )
  constructor(private http: HttpClient) {}
}

// Multiple components subscribe — only one HTTP request fires
configService.config$.subscribe(renderHeader)
configService.config$.subscribe(renderSidebar)
```

**When NOT to use `shareReplay`:** data that must be fresh on every subscribe
(user session, live prices). In that case let each subscriber trigger its own
fetch, or use polling (Pattern 6).
