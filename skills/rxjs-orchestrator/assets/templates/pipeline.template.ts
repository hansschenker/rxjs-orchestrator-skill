/**
 * Template: concurrent pipeline (multi-stage, no barrier between stages)
 * Pattern 4 — Concurrent Pipeline
 *
 * Use when: items flow through ordered stages and each item should advance the
 * moment it is ready — no waiting for slower siblings. Stage 2 for item A can
 * run while item B is still in stage 1.
 *
 * The factory is generic — Item, S1, S2 are inferred from the stage functions
 * you pass in. Replace: stage1$, stage2$ in the usage example.
 */

import {
  Observable, from, of,
  mergeMap, catchError, toArray, tap, takeUntil, Subject,
} from 'rxjs'

// --- Config ------------------------------------------------------------------

const CONCURRENCY = 5       // F2: cap concurrent stage-1 subscriptions

// --- Stream factory ----------------------------------------------------------

export function concurrentPipeline$<Item, S1, S2>(
  items: Item[],
  stage1: (item: Item) => Observable<S1>,
  stage2: (s1Result: S1, originalItem: Item) => Observable<S2>,
  concurrency = CONCURRENCY,
): Observable<S2[]> {
  return from(items).pipe(
    // Stage 1 — concurrent across items, capped
    mergeMap(
      item => {
        console.log('[pipeline] stage1 start:', item)
        return stage1(item).pipe(
          tap(r => console.log('[pipeline] stage1 done:', r)),

          // Stage 2 — immediately for this item; does not wait for other items
          mergeMap(s1Result => {
            console.log('[pipeline] stage2 start for item:', item)
            return stage2(s1Result, item).pipe(
              tap(r => console.log('[pipeline] stage2 done:', r)),
            )
          }),

          // F1: failed items return null and are filtered later
          catchError(err => {
            console.error('[pipeline] item failed:', item, err)
            return of(null as unknown as S2)
          }),
        )
      },
      concurrency,   // F2
    ),
    toArray(),
  )
}

// --- Usage -------------------------------------------------------------------

function example() {
  const destroy$ = new Subject<void>()
  const files = ['src/a.ts', 'src/b.ts', 'src/c.ts']

  const review$  = (file: string) => of({ file, issues: [] })    // replace with real call
  const verify$  = (review: { issues: unknown[] }, file: string) =>
    of({ file, verified: true })                                  // replace with real call

  concurrentPipeline$(files, review$, verify$).pipe(
    takeUntil(destroy$),
  ).subscribe({
    next: results => {
      const successful = results.filter(Boolean)
      console.log('done:', successful.length, '/', files.length)
    },
    error: err => console.error('pipeline failed:', err),
  })
}
