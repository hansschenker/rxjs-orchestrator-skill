/**
 * Example: Parallel Fan-out with controlled concurrency
 * Pattern 2b — mergeMap + toArray (no barrier, controlled concurrency)
 *
 * Demonstrates:
 * - mergeMap with concurrency cap instead of forkJoin for large arrays (F2)
 * - catchError per item so one failure does not abort the whole batch (F1)
 * - tap for logging at each stage (F4)
 * - null filtering after collection
 *
 * Use case: fetch details for a list of IDs (products, users, records).
 */

import {
  Observable, from, of,
  mergeMap, toArray, catchError, tap, map,
} from 'rxjs'
import { fromFetch } from 'rxjs/fetch'

// --- Types -------------------------------------------------------------------

interface ProductSummary {
  id: string
}

interface ProductDetail {
  id:          string
  name:        string
  price:       number
  description: string
}

// --- API layer ---------------------------------------------------------------

function fetchProductDetail(id: string): Observable<ProductDetail> {
  return fromFetch<ProductDetail>(`/api/products/${id}`, {
    selector: r => r.json(),
  })
}

// --- Stream ------------------------------------------------------------------

const CONCURRENCY = 5  // F2: never leave mergeMap unbounded

export function fetchProductDetails$(
  products: ProductSummary[],
  concurrency = CONCURRENCY,
): Observable<ProductDetail[]> {
  if (!products.length) return of([])

  return from(products).pipe(
    tap(p => console.log('[fetch] starting:', p.id)),

    mergeMap(
      product => fetchProductDetail(product.id).pipe(
        tap(detail => console.log('[fetch] done:', detail.id, detail.name)),

        // F1: one failure returns null; other items continue
        catchError(err => {
          console.error('[fetch] failed:', product.id, err)
          return of(null as unknown as ProductDetail)
        }),
      ),
      concurrency,  // F2
    ),

    toArray(),

    // Filter out failed items
    map(results => {
      const successful = results.filter((r): r is ProductDetail => r !== null)
      console.log(`[fetch] complete: ${successful.length}/${products.length} succeeded`)
      return successful
    }),
  )
}

// --- Usage -------------------------------------------------------------------

const summaries: ProductSummary[] = [
  { id: 'p1' }, { id: 'p2' }, { id: 'p3' }, { id: 'p4' }, { id: 'p5' },
]

fetchProductDetails$(summaries).subscribe({
  next:     details => console.log('all details:', details),
  error:    err     => console.error('batch failed:', err),
  complete: ()      => console.log('done'),
})
