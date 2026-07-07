/**
 * Template: switchMap stream (live search, typeahead, navigation)
 * Pattern 1 — Live Search
 *
 * Use when: a new trigger should cancel any in-flight work from the previous one.
 * Classic cases: search input, route changes, any "latest wins" scenario.
 *
 * Replace: QueryType, ResultType, fetchResults$, destroy$
 */

import {
  Observable, Subject, EMPTY,
  debounceTime, distinctUntilChanged, switchMap, catchError, takeUntil, tap,
} from 'rxjs'

// --- Types -------------------------------------------------------------------

type QueryType = string        // replace with your input type
type ResultType = unknown      // replace with your result type

// --- Stream factory ----------------------------------------------------------

export function switchMapStream$(
  trigger$: Observable<QueryType>,
  fetch: (query: QueryType) => Observable<ResultType[]>,
  options = { debounceMs: 300, minLength: 2 },
): Observable<ResultType[]> {
  return trigger$.pipe(
    // F4: log raw input
    tap(q => console.log('[stream] trigger:', q)),

    // Time operators
    debounceTime(options.debounceMs),
    distinctUntilChanged(),

    // Guard: skip if input is too short
    switchMap(q => {
      if (typeof q === 'string' && q.trim().length < options.minLength) {
        return EMPTY
      }

      return fetch(q).pipe(
        tap(results => console.log('[stream] results:', results)),

        // F1: contain errors to the inner observable so the stream survives
        catchError(err => {
          console.error('[stream] fetch error:', err)
          return EMPTY
        }),
      )
    }),
  )
}

// --- Usage -------------------------------------------------------------------

function example() {
  const destroy$ = new Subject<void>()
  const query$ = new Subject<QueryType>()

  const results$ = switchMapStream$(
    query$,
    q => fetch(`/api/search?q=${q}`).then(r => r.json()) as unknown as Observable<ResultType[]>,
  )

  results$.pipe(
    takeUntil(destroy$),             // F3: lifecycle teardown
  ).subscribe({
    next: results => console.log('render:', results),
    error: err => console.error('unhandled error:', err),
  })

  // Wire to input
  const input = document.querySelector<HTMLInputElement>('#search')!
  input.addEventListener('input', e => query$.next((e.target as HTMLInputElement).value))

  // Teardown (e.g. component destroy)
  // destroy$.next(); destroy$.complete()
}
