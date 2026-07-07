/**
 * Example: Live Search
 * Pattern 1 — switchMap + debounce
 *
 * Demonstrates:
 * - switchMap cancels in-flight requests on new input
 * - debounceTime + distinctUntilChanged reduce request volume
 * - catchError inside switchMap so one failure does not kill the stream (F1)
 * - takeUntil for lifecycle teardown (F3)
 * - tap for structured logging (F4)
 */

import {
  Observable, Subject, EMPTY, fromEvent,
  debounceTime, distinctUntilChanged, switchMap,
  catchError, takeUntil, tap, map,
} from 'rxjs'
import { fromFetch } from 'rxjs/fetch'

// --- Types -------------------------------------------------------------------

interface SearchResult {
  id:    string
  title: string
  url:   string
}

interface SearchResponse {
  results: SearchResult[]
  total:   number
}

// --- API layer ---------------------------------------------------------------

function searchApi(query: string): Observable<SearchResult[]> {
  return fromFetch<SearchResponse>(
    `/api/search?q=${encodeURIComponent(query)}`,
    { selector: r => r.json() },
  ).pipe(
    map(res => res.results),
  )
}

// --- Stream ------------------------------------------------------------------

export function liveSearch$(
  query$: Observable<string>,
  options = { debounceMs: 300, minLength: 2 },
): Observable<SearchResult[]> {
  return query$.pipe(
    tap(q => console.log('[search] raw input:', q)),

    debounceTime(options.debounceMs),
    distinctUntilChanged(),

    tap(q => console.log('[search] debounced query:', q)),

    switchMap(q => {
      if (q.trim().length < options.minLength) return EMPTY

      return searchApi(q).pipe(
        tap(results => console.log('[search] results:', results.length)),

        // F1: error contained to this query; next keypress still works
        catchError(err => {
          console.error('[search] failed for query:', q, err)
          return EMPTY
        }),
      )
    }),
  )
}

// --- Wiring (browser entry point) --------------------------------------------

export function initLiveSearch(
  inputEl: HTMLInputElement,
  listEl: HTMLElement,
): () => void {
  const destroy$ = new Subject<void>()

  const query$ = fromEvent(inputEl, 'input').pipe(
    map(e => (e.target as HTMLInputElement).value),
  )

  liveSearch$(query$).pipe(
    takeUntil(destroy$),   // F3: clean up when component unmounts
  ).subscribe({
    next: results => {
      listEl.innerHTML = results
        .map(r => `<li><a href="${r.url}">${r.title}</a></li>`)
        .join('')
    },
    error: err => console.error('[search] unhandled error:', err),
  })

  // Return teardown function
  return () => {
    destroy$.next()
    destroy$.complete()
  }
}
