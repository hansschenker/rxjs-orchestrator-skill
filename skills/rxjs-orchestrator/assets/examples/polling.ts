/**
 * Example: Polling with stop condition
 * Pattern 6 — timer + switchMap + takeWhile + takeUntil
 *
 * Demonstrates:
 * - timer for initial delay + interval
 * - switchMap so a slow response does not stack up (auto-cancel on next tick)
 * - takeWhile to stop when the job is done (inclusive: true emits the final state)
 * - takeUntil for manual cancellation (F3)
 * - catchError per tick so one failure does not end polling (F1)
 * - tap for per-tick logging (F4)
 */

import {
  Observable, Subject, timer, EMPTY,
  switchMap, takeWhile, takeUntil, catchError, tap,
} from 'rxjs'
import { fromFetch } from 'rxjs/fetch'

// --- Types -------------------------------------------------------------------

type JobStatus = 'pending' | 'running' | 'done' | 'failed'

interface JobResult {
  jobId:    string
  status:   JobStatus
  progress: number      // 0–100
  output?:  string
}

// --- API layer ---------------------------------------------------------------

function fetchJobStatus(jobId: string): Observable<JobResult> {
  return fromFetch<JobResult>(`/api/jobs/${jobId}`, {
    selector: r => r.json(),
  })
}

// --- Stream ------------------------------------------------------------------

export function pollJobStatus$(
  jobId: string,
  options = { intervalMs: 3000, initialDelayMs: 500 },
): { status$: Observable<JobResult>; cancel: () => void } {
  const cancel$ = new Subject<void>()

  const status$ = timer(options.initialDelayMs, options.intervalMs).pipe(
    tap(tick => console.log(`[poll:${jobId}] tick ${tick}`)),

    switchMap(() =>
      fetchJobStatus(jobId).pipe(
        tap(r => console.log(`[poll:${jobId}] status: ${r.status} (${r.progress}%)`)),

        // F1: failed tick is skipped; polling continues
        catchError(err => {
          console.error(`[poll:${jobId}] fetch failed:`, err)
          return EMPTY
        }),
      )
    ),

    // Stop when terminal state is reached; inclusive emits the final value
    takeWhile(r => r.status !== 'done' && r.status !== 'failed', true),

    // F3: manual cancel
    takeUntil(cancel$),
  )

  return {
    status$,
    cancel: () => { cancel$.next(); cancel$.complete() },
  }
}

// --- Usage -------------------------------------------------------------------

const { status$, cancel } = pollJobStatus$('job-abc-123')

status$.subscribe({
  next: result => {
    if (result.status === 'done') {
      console.log('job complete! output:', result.output)
    } else if (result.status === 'failed') {
      console.error('job failed')
    } else {
      console.log(`progress: ${result.progress}%`)
    }
  },
  error:    err => console.error('polling error:', err),
  complete: ()  => console.log('polling complete'),
})

// Cancel early if needed (e.g. user navigates away)
// setTimeout(cancel, 30_000)
