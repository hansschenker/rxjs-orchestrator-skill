/**
 * Example: Product Search — Live Search
 * Pattern 1 — switchMap + debounce
 *
 * Demonstrates:
 * - switchMap cancels in-flight requests on new keypress (no stale results)
 * - debounceTime + distinctUntilChanged reduce request volume
 * - catchError inside switchMap so one failure does not kill the stream (F1)
 * - takeUntil for lifecycle teardown, returned as a teardown function (F3)
 * - tap for structured logging at each stage (F4)
 * - Factory function shape: accepts query$ + fetch fn, returns Observable<T>
 */

import {
  Observable, Subject, EMPTY,
  fromEvent,
  debounceTime, distinctUntilChanged, switchMap,
  catchError, takeUntil, tap, map,
} from 'rxjs'
import { fromFetch } from 'rxjs/fetch'

// --- Types -------------------------------------------------------------------

interface Product {
  id:       string
  name:     string
  price:    number
  category: string
  imageUrl: string
}

interface SearchResponse {
  products: Product[]
  total:    number
}

// --- API layer ---------------------------------------------------------------

function searchProducts(query: string): Observable<Product[]> {
  return fromFetch<SearchResponse>(
    `/api/products/search?q=${encodeURIComponent(query)}&limit=20`,
    { selector: r => r.json() },
  ).pipe(
    map(res => res.products),
  )
}

// --- Stream factory ----------------------------------------------------------

export function productSearch$(
  query$: Observable<string>,
  options = { debounceMs: 300, minLength: 2 },
): Observable<Product[]> {
  return query$.pipe(
    // F4: log raw keystrokes before debounce
    tap(q => console.log('[product-search] input:', q)),

    debounceTime(options.debounceMs),
    distinctUntilChanged(),

    tap(q => console.log('[product-search] searching:', q)),

    switchMap(q => {
      if (q.trim().length < options.minLength) return EMPTY

      return searchProducts(q).pipe(
        tap(products => console.log('[product-search] results:', products.length)),

        // F1: error contained to this query — next keypress still works
        catchError(err => {
          console.error('[product-search] fetch failed for query:', q, err)
          return EMPTY
        }),
      )
    }),
  )
}

// --- Wiring ------------------------------------------------------------------

export function initProductSearch(
  inputEl: HTMLInputElement,
  resultsEl: HTMLElement,
): () => void {                              // returns a teardown function
  const destroy$ = new Subject<void>()

  const query$ = fromEvent(inputEl, 'input').pipe(
    map(e => (e.target as HTMLInputElement).value),
  )

  productSearch$(query$).pipe(
    takeUntil(destroy$),                    // F3: clean up on unmount
  ).subscribe({
    next: products => {
      resultsEl.innerHTML = products.length
        ? products.map(p => `
            <li class="product-card">
              <img src="${p.imageUrl}" alt="${p.name}" />
              <span class="name">${p.name}</span>
              <span class="price">$${p.price.toFixed(2)}</span>
              <span class="category">${p.category}</span>
            </li>`).join('')
        : '<li class="empty">No products found.</li>'
    },
    error: err => console.error('[product-search] unhandled error:', err),
  })

  // F3: return teardown so the caller controls the subscription lifetime
  return () => {
    destroy$.next()
    destroy$.complete()
  }
}

// --- Usage -------------------------------------------------------------------

const teardown = initProductSearch(
  document.querySelector<HTMLInputElement>('#product-search')!,
  document.querySelector<HTMLElement>('#product-results')!,
)

// When the component unmounts or the route changes:
// teardown()
