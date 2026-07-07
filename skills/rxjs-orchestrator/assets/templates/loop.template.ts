/**
 * Template: discovery loop (expand until dry)
 * Pattern 8 — Discovery Loop
 *
 * Use when: you do not know how many items exist. Keep fetching until N
 * consecutive rounds return nothing new. Catches the long tail a fixed count misses.
 *
 * Also see Pattern 7 (Accumulate to Target) for when you have a known goal count.
 *
 * Replace: ItemType, getId, fetchNewItems$
 */

import {
  Observable, of,
  expand, takeWhile, reduce, map, catchError, tap,
} from 'rxjs'

// --- Types -------------------------------------------------------------------

type ItemType = { id: string; [key: string]: unknown }

// --- Config ------------------------------------------------------------------

const MAX_DRY_STREAK = 2    // stop after this many rounds with nothing new
const MAX_ROUNDS     = 20   // hard ceiling regardless of dry streak

// --- State type (internal) ---------------------------------------------------

interface LoopState {
  found:     ItemType[]
  seen:      Set<string>
  dryStreak: number
  round:     number
}

// --- Stream factory ----------------------------------------------------------

export function discoveryLoop$(
  fetchNewItems: (alreadySeen: string[]) => Observable<ItemType[]>,
  getId: (item: ItemType) => string = item => item.id,
): Observable<ItemType[]> {
  const initial: LoopState = {
    found: [], seen: new Set(), dryStreak: 0, round: 0,
  }

  return of(initial).pipe(
    expand(state =>
      fetchNewItems([...state.seen]).pipe(
        map(items => {
          const fresh     = items.filter(i => !state.seen.has(getId(i)))
          fresh.forEach(i => state.seen.add(getId(i)))
          const dryStreak = fresh.length === 0 ? state.dryStreak + 1 : 0

          // F4: log each round
          console.log(
            `[loop] round ${state.round + 1}: +${fresh.length} new,`,
            `total ${state.found.length + fresh.length},`,
            `dry streak ${dryStreak}`,
          )

          return {
            found:     [...state.found, ...fresh],
            seen:      state.seen,
            dryStreak,
            round:     state.round + 1,
          }
        }),

        // F1: a failed round increments the dry streak rather than crashing
        catchError(err => {
          console.error('[loop] round failed:', err)
          return of({
            ...state,
            dryStreak: state.dryStreak + 1,
            round:     state.round + 1,
          })
        }),
      )
    ),

    // Stop when dry streak or round limit is reached; inclusive emits final state
    takeWhile(
      s => s.dryStreak < MAX_DRY_STREAK && s.round <= MAX_ROUNDS,
      true,
    ),

    // Collect only the last state
    reduce((_, state) => state),
    map(state => {
      console.log('[loop] done. total found:', state.found.length)
      return state.found
    }),
  )
}

// --- Usage -------------------------------------------------------------------

function example() {
  discoveryLoop$(
    seen => of([{ id: `item-${seen.length + 1}`, name: 'example' }]),  // replace
  ).subscribe({
    next:     items  => console.log('all found:', items.length),
    error:    err    => console.error('loop failed:', err),
    complete: ()     => console.log('loop complete'),
  })
}
