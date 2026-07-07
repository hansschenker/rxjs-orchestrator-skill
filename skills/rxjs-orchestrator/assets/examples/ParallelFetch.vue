<script setup lang="ts">
/**
 * ParallelFetch.vue — RxJS Parallel Fan-out demo component
 * Pattern 2b: mergeMap with concurrency cap — results stream in as they arrive
 *
 * VitePress usage:
 *   1. Copy to .vitepress/components/ParallelFetch.vue
 *   2. Register in .vitepress/theme/index.ts:
 *        app.component('ParallelFetch', ParallelFetch)
 *   3. In any .md file:
 *        <ParallelFetch />
 *
 * Key educational points shown:
 *   - Results appear in COMPLETION order, not request order (mergeMap)
 *   - Only N requests run concurrently (the concurrency cap)
 *   - One failure returns null for that item; others continue (F1)
 *   - catchError inside the inner observable keeps the stream alive (F1)
 *
 * Requires: rxjs (npm install rxjs)
 */

import { ref, computed, onUnmounted } from 'vue'
import { from, Observable, EMPTY } from 'rxjs'
import { mergeMap, tap, catchError, finalize } from 'rxjs'
import type { Subscription } from 'rxjs'

// ── Types ─────────────────────────────────────────────────────────────────────

interface Service {
  id:        string
  name:      string
  icon:      string
  category:  string
  baseDelay: number   // simulated response time in ms
}

interface FetchResult {
  service:         Service
  responseMs:      number
  requestOrder:    number
  completionOrder: number
  status:          'success' | 'error'
}

interface LogLine {
  id:    number
  time:  string
  type:  'start' | 'done' | 'error' | 'cancelled' | 'complete'
  label: string
  value: string
}

// ── Static data ───────────────────────────────────────────────────────────────

const CATEGORY_META: Record<string, { color: string; bg: string }> = {
  Security:  { color: '#8B5CF6', bg: '#F5F3FF' },
  Finance:   { color: '#10B981', bg: '#ECFDF5' },
  External:  { color: '#3B82F6', bg: '#EFF6FF' },
  Core:      { color: '#F59E0B', bg: '#FFFBEB' },
  Comms:     { color: '#EF4444', bg: '#FEF2F2' },
  Insights:  { color: '#F97316', bg: '#FFF7ED' },
  AI:        { color: '#EC4899', bg: '#FDF2F8' },
}

const SERVICES: Service[] = [
  { id: 'auth',      name: 'Auth Service',        icon: '🔐', category: 'Security', baseDelay: 280  },
  { id: 'payments',  name: 'Payments API',        icon: '💳', category: 'Finance',  baseDelay: 950  },
  { id: 'weather',   name: 'Weather API',         icon: '🌤',  category: 'External', baseDelay: 340  },
  { id: 'search',    name: 'Search Engine',       icon: '🔍', category: 'Core',     baseDelay: 210  },
  { id: 'storage',   name: 'File Storage',        icon: '📁', category: 'Core',     baseDelay: 670  },
  { id: 'email',     name: 'Email Service',       icon: '📧', category: 'Comms',    baseDelay: 820  },
  { id: 'analytics', name: 'Analytics API',       icon: '📊', category: 'Insights', baseDelay: 480  },
  { id: 'maps',      name: 'Maps API',            icon: '🗺',  category: 'External', baseDelay: 590  },
  { id: 'push',      name: 'Push Notifications',  icon: '🔔', category: 'Comms',    baseDelay: 730  },
  { id: 'ml',        name: 'ML Inference',        icon: '🤖', category: 'AI',       baseDelay: 1100 },
]

// ── Simulated API ─────────────────────────────────────────────────────────────

let requestCounter = 0

function fetchService$(service: Service, requestOrder: number): Observable<FetchResult> {
  return new Observable<FetchResult>(subscriber => {
    const jitter = (Math.random() - 0.5) * 200        // ±100ms jitter
    const delay  = Math.max(100, service.baseDelay + jitter)
    const startedAt = Date.now()

    const timer = setTimeout(() => {
      const responseMs = Date.now() - startedAt
      subscriber.next({ service, responseMs, requestOrder, completionOrder: 0, status: 'success' })
      subscriber.complete()
    }, delay)

    return () => clearTimeout(timer)
  })
}

// ── Reactive state ────────────────────────────────────────────────────────────

const selected     = ref<Set<string>>(new Set(SERVICES.slice(0, 6).map(s => s.id)))
const concurrency  = ref(3)
const status       = ref<'idle' | 'fetching' | 'done'>('idle')
const results      = ref<FetchResult[]>([])
const activeCount  = ref(0)
const logLines     = ref<LogLine[]>([])
const logCollapsed = ref(false)
const logEl        = ref<HTMLElement | null>(null)

let logCounter      = 0
let completionOrder = 0
let subscription: Subscription | null = null

const total     = computed(() => selected.value.size)
const completed = computed(() => results.value.length)
const progress  = computed(() => total.value === 0 ? 0 : (completed.value / total.value) * 100)

// ── Logging ───────────────────────────────────────────────────────────────────

function appendLog(type: LogLine['type'], label: string, value: string) {
  const now  = new Date()
  const time = [
    String(now.getMinutes()).padStart(2, '0'),
    String(now.getSeconds()).padStart(2, '0'),
  ].join(':') + '.' + String(now.getMilliseconds()).padStart(3, '0')

  logLines.value.push({ id: logCounter++, time, type, label, value })
  if (logLines.value.length > 80) logLines.value.shift()

  import('vue').then(({ nextTick }) =>
    nextTick(() => { if (logEl.value) logEl.value.scrollTop = logEl.value.scrollHeight })
  )
}

// ── Stream ────────────────────────────────────────────────────────────────────

function fetchAll() {
  if (status.value === 'fetching' || selected.value.size === 0) return

  // Reset state
  results.value      = []
  activeCount.value  = 0
  completionOrder    = 0
  requestCounter     = 0
  status.value       = 'fetching'

  const ids      = [...selected.value]
  const services = ids.map(id => SERVICES.find(s => s.id === id)!).filter(Boolean)

  appendLog('start', '[parallel-fetch] starting:', `${services.length} requests, concurrency ${concurrency.value}`)

  subscription = from(services).pipe(

    mergeMap(
      service => {
        const reqOrder = ++requestCounter
        activeCount.value++

        // F4: log when each request starts
        appendLog('start', `[parallel-fetch] request #${reqOrder}:`, service.name)

        return fetchService$(service, reqOrder).pipe(
          tap(() => {
            activeCount.value--
          }),

          // F1: error contained to this item — other requests continue
          catchError(err => {
            activeCount.value--
            appendLog('error', `[parallel-fetch] failed:`, `${service.name} — ${err}`)
            return EMPTY
          }),
        )
      },
      concurrency.value,   // F2: the cap — only N run concurrently
    ),

    finalize(() => {
      activeCount.value = 0
      status.value = 'done'
      appendLog('complete', '[parallel-fetch] complete:', `${results.value.length}/${services.length} succeeded`)
    }),

  ).subscribe({
    next: result => {
      // Assign completion order here — shows results arrive out of request order
      result.completionOrder = ++completionOrder

      // F4: log each completion
      appendLog('done',
        `[parallel-fetch] done #${result.completionOrder}:`,
        `${result.service.name} (${result.responseMs}ms, req #${result.requestOrder})`
      )

      results.value.push(result)
    },
  })
}

function reset() {
  subscription?.unsubscribe()
  results.value     = []
  activeCount.value = 0
  status.value      = 'idle'
}

function toggleService(id: string) {
  if (status.value === 'fetching') return
  const next = new Set(selected.value)
  next.has(id) ? next.delete(id) : next.add(id)
  selected.value = next
}

function selectAll()  { if (status.value !== 'fetching') selected.value = new Set(SERVICES.map(s => s.id)) }
function selectNone() { if (status.value !== 'fetching') selected.value = new Set() }

// F3: unsubscribe on unmount
onUnmounted(() => {
  subscription?.unsubscribe()
})
</script>

<template>
  <div class="pf-root">

    <!-- ── Controls ── -->
    <div class="pf-controls">
      <div class="pf-controls-top">
        <div class="pf-label">Select services to fetch</div>
        <div class="pf-select-actions">
          <button class="pf-link-btn" @click="selectAll">all</button>
          <span class="pf-divider">/</span>
          <button class="pf-link-btn" @click="selectNone">none</button>
        </div>
      </div>

      <div class="pf-service-grid">
        <button
          v-for="s in SERVICES"
          :key="s.id"
          class="pf-service-card"
          :class="{ selected: selected.has(s.id), disabled: status === 'fetching' }"
          @click="toggleService(s.id)"
        >
          <span class="pf-service-icon">{{ s.icon }}</span>
          <span class="pf-service-name">{{ s.name }}</span>
          <span class="pf-service-delay">~{{ s.baseDelay }}ms</span>
        </button>
      </div>

      <div class="pf-options">
        <div class="pf-concurrency">
          <label class="pf-concurrency-label">
            Concurrency cap
            <strong>{{ concurrency }}</strong>
          </label>
          <input
            type="range" min="1" max="5" step="1"
            v-model.number="concurrency"
            :disabled="status === 'fetching'"
            class="pf-slider"
          />
          <div class="pf-slider-ticks">
            <span v-for="n in 5" :key="n">{{ n }}</span>
          </div>
        </div>

        <div class="pf-actions">
          <button
            class="pf-fetch-btn"
            :class="{ active: status === 'fetching' }"
            :disabled="selected.size === 0 || status === 'fetching'"
            @click="fetchAll"
          >
            <span v-if="status === 'fetching'">
              <span class="pf-btn-spinner" /> Fetching…
            </span>
            <span v-else>Fetch {{ selected.size }} service{{ selected.size !== 1 ? 's' : '' }}</span>
          </button>
          <button
            v-if="status !== 'idle'"
            class="pf-reset-btn"
            @click="reset"
          >Reset</button>
        </div>
      </div>
    </div>

    <!-- ── Progress ── -->
    <div v-if="status !== 'idle'" class="pf-progress-section">
      <div class="pf-progress-bar-track">
        <div class="pf-progress-bar-fill" :style="{ width: progress + '%' }" />
      </div>
      <div class="pf-progress-stats">
        <span class="pf-stat done">{{ completed }}/{{ total }} complete</span>
        <span v-if="activeCount > 0" class="pf-stat active">{{ activeCount }} active</span>
        <span class="pf-stat cap">max {{ concurrency }} concurrent</span>
        <span v-if="status === 'done'" class="pf-stat finished">✓ done</span>
      </div>
    </div>

    <!-- ── Results ── -->
    <div class="pf-results">
      <div v-if="status === 'idle'" class="pf-placeholder">
        <span class="pf-big-icon">⚡</span>
        <p>Select services above and click Fetch to see parallel requests stream in</p>
        <p class="pf-hint">Results appear in <strong>completion order</strong>, not request order — that's <code>mergeMap</code></p>
      </div>

      <div v-else class="pf-results-grid">
        <!-- Pending slots -->
        <div
          v-if="status === 'fetching'"
          v-for="n in (total - completed)"
          :key="'pending-' + n"
          class="pf-result-card pending"
        >
          <div class="pf-card-shimmer" />
        </div>

        <!-- Completed cards (in reverse so latest is top-left) -->
        <div
          v-for="r in [...results].reverse()"
          :key="r.service.id"
          class="pf-result-card"
          :style="{ '--cat-bg': CATEGORY_META[r.service.category].bg }"
        >
          <div class="pf-result-swatch" :style="{ background: CATEGORY_META[r.service.category].bg }">
            <span class="pf-result-icon">{{ r.service.icon }}</span>
          </div>
          <div class="pf-result-body">
            <div class="pf-result-name">{{ r.service.name }}</div>
            <div class="pf-result-time">{{ r.responseMs }}ms</div>
            <div class="pf-result-orders">
              <span class="pf-order-badge req"
                    :style="{ background: CATEGORY_META[r.service.category].color }">
                req #{{ r.requestOrder }}
              </span>
              <span class="pf-order-badge cmp">
                done #{{ r.completionOrder }}
              </span>
            </div>
          </div>
        </div>
      </div>
    </div>

    <!-- ── Stream log ── -->
    <div class="pf-log-panel">
      <button class="pf-log-header" @click="logCollapsed = !logCollapsed">
        <span>
          Stream Log
          <span class="pf-log-subtitle">— tap() output</span>
        </span>
        <span class="pf-log-count">{{ logLines.length }} events {{ logCollapsed ? '▲' : '▼' }}</span>
      </button>
      <div v-show="!logCollapsed" ref="logEl" class="pf-log-body">
        <p v-if="logLines.length === 0" class="pf-log-empty">
          Click "Fetch" to see stream events…
        </p>
        <div
          v-for="line in logLines"
          :key="line.id"
          class="pf-log-line"
          :class="line.type"
        >
          <span class="pf-log-time">{{ line.time }}</span>
          <span class="pf-log-label">{{ line.label }}</span>
          <span class="pf-log-value">{{ line.value }}</span>
        </div>
      </div>
    </div>

  </div>
</template>

<style scoped>
.pf-root {
  font-family: var(--vp-font-family-base, -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif);
  border: 1px solid var(--vp-c-border, #e2e8f0);
  border-radius: 12px;
  overflow: hidden;
  margin: 24px 0;
}

/* ── Controls ── */

.pf-controls {
  padding: 18px 18px 14px;
  background: var(--vp-c-bg, #fff);
  border-bottom: 1px solid var(--vp-c-border, #e2e8f0);
}

.pf-controls-top {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 10px;
}

.pf-label {
  font-size: 12px;
  font-weight: 600;
  color: var(--vp-c-text-2, #64748b);
  text-transform: uppercase;
  letter-spacing: 0.05em;
}

.pf-select-actions {
  display: flex;
  align-items: center;
  gap: 4px;
  font-size: 12px;
  color: var(--vp-c-text-3, #94a3b8);
}

.pf-link-btn {
  background: none;
  border: none;
  padding: 0;
  font-size: 12px;
  color: #3b82f6;
  cursor: pointer;
  text-decoration: underline;
}
.pf-link-btn:hover { color: #2563eb }
.pf-divider { color: var(--vp-c-text-3, #94a3b8) }

.pf-service-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(150px, 1fr));
  gap: 8px;
  margin-bottom: 14px;
}

.pf-service-card {
  display: flex;
  align-items: center;
  gap: 7px;
  padding: 8px 10px;
  border: 1.5px solid var(--vp-c-border, #e2e8f0);
  border-radius: 8px;
  background: var(--vp-c-bg-soft, #f8fafc);
  cursor: pointer;
  text-align: left;
  transition: border-color 0.12s, background 0.12s;
  font-size: 12px;
  color: var(--vp-c-text-2, #64748b);
}
.pf-service-card:hover:not(.disabled) {
  border-color: #93c5fd;
  background: #eff6ff;
}
.pf-service-card.selected {
  border-color: #3b82f6;
  background: #eff6ff;
  color: #1e40af;
}
.pf-service-card.disabled { opacity: 0.5; cursor: not-allowed }

.pf-service-icon { font-size: 16px; flex-shrink: 0 }
.pf-service-name { flex: 1; font-weight: 500; white-space: nowrap; overflow: hidden; text-overflow: ellipsis }
.pf-service-delay { font-size: 10px; color: var(--vp-c-text-3, #94a3b8); flex-shrink: 0 }

/* Options row */

.pf-options {
  display: flex;
  align-items: flex-end;
  gap: 20px;
  flex-wrap: wrap;
}

.pf-concurrency { flex: 1; min-width: 160px }

.pf-concurrency-label {
  display: block;
  font-size: 12px;
  color: var(--vp-c-text-2, #64748b);
  margin-bottom: 6px;
}
.pf-concurrency-label strong { color: #3b82f6 }

.pf-slider {
  width: 100%;
  accent-color: #3b82f6;
  cursor: pointer;
}
.pf-slider:disabled { opacity: 0.4; cursor: not-allowed }

.pf-slider-ticks {
  display: flex;
  justify-content: space-between;
  padding: 0 2px;
  font-size: 10px;
  color: var(--vp-c-text-3, #94a3b8);
  margin-top: 2px;
}

.pf-actions {
  display: flex;
  gap: 8px;
  align-items: center;
  padding-bottom: 2px;
}

.pf-fetch-btn {
  padding: 9px 18px;
  font-size: 13px;
  font-weight: 600;
  border: none;
  border-radius: 8px;
  background: #3b82f6;
  color: #fff;
  cursor: pointer;
  display: flex;
  align-items: center;
  gap: 6px;
  transition: background 0.15s;
  white-space: nowrap;
}
.pf-fetch-btn:hover:not(:disabled) { background: #2563eb }
.pf-fetch-btn:disabled { opacity: 0.5; cursor: not-allowed }

.pf-btn-spinner {
  display: inline-block;
  width: 12px; height: 12px;
  border: 2px solid rgba(255,255,255,0.3);
  border-top-color: #fff;
  border-radius: 50%;
  animation: pf-spin 0.6s linear infinite;
}
@keyframes pf-spin { to { transform: rotate(360deg) } }

.pf-reset-btn {
  padding: 9px 14px;
  font-size: 13px;
  border: 1.5px solid var(--vp-c-border, #e2e8f0);
  border-radius: 8px;
  background: transparent;
  color: var(--vp-c-text-2, #64748b);
  cursor: pointer;
}
.pf-reset-btn:hover { border-color: #94a3b8 }

/* ── Progress ── */

.pf-progress-section {
  padding: 12px 18px 10px;
  background: var(--vp-c-bg, #fff);
  border-bottom: 1px solid var(--vp-c-border, #e2e8f0);
}

.pf-progress-bar-track {
  height: 6px;
  background: var(--vp-c-bg-soft, #f1f5f9);
  border-radius: 99px;
  overflow: hidden;
}

.pf-progress-bar-fill {
  height: 100%;
  background: #3b82f6;
  border-radius: 99px;
  transition: width 0.3s ease;
}

.pf-progress-stats {
  display: flex;
  gap: 12px;
  margin-top: 6px;
  flex-wrap: wrap;
}

.pf-stat {
  font-size: 11px;
  padding: 2px 8px;
  border-radius: 99px;
  font-weight: 500;
}
.pf-stat.done     { background: #eff6ff; color: #2563eb }
.pf-stat.active   { background: #fef3c7; color: #d97706 }
.pf-stat.cap      { background: var(--vp-c-bg-soft, #f1f5f9); color: var(--vp-c-text-2, #64748b) }
.pf-stat.finished { background: #ecfdf5; color: #059669 }

/* ── Results ── */

.pf-results {
  background: var(--vp-c-bg-soft, #f8fafc);
  min-height: 140px;
  padding: 14px;
}

.pf-placeholder {
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  padding: 32px 20px;
  color: var(--vp-c-text-3, #94a3b8);
  text-align: center;
  gap: 6px;
}
.pf-big-icon { font-size: 36px }
.pf-placeholder p { font-size: 13px; margin: 0 }
.pf-placeholder .pf-hint { font-size: 12px; margin-top: 4px }
.pf-placeholder code {
  font-family: var(--vp-font-family-mono, monospace);
  background: var(--vp-c-bg, #fff);
  border: 1px solid var(--vp-c-border, #e2e8f0);
  padding: 1px 5px;
  border-radius: 4px;
  font-size: 11px;
  color: #3b82f6;
}

.pf-results-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(150px, 1fr));
  gap: 10px;
}

/* Pending skeleton */
.pf-result-card.pending {
  border: 1px solid var(--vp-c-border, #e2e8f0);
  border-radius: 10px;
  overflow: hidden;
  height: 120px;
  background: var(--vp-c-bg, #fff);
}
.pf-card-shimmer {
  height: 100%;
  background: linear-gradient(90deg, var(--vp-c-bg-soft, #f1f5f9) 25%, var(--vp-c-bg, #fff) 50%, var(--vp-c-bg-soft, #f1f5f9) 75%);
  background-size: 200% 100%;
  animation: pf-shimmer 1.2s infinite;
}
@keyframes pf-shimmer { to { background-position: -200% 0 } }

/* Result card */
.pf-result-card {
  background: var(--vp-c-bg, #fff);
  border: 1px solid var(--vp-c-border, #e2e8f0);
  border-radius: 10px;
  overflow: hidden;
  animation: pf-pop 0.25s cubic-bezier(0.34, 1.56, 0.64, 1);
}
@keyframes pf-pop {
  from { opacity: 0; transform: scale(0.9) }
  to   { opacity: 1; transform: scale(1) }
}

.pf-result-swatch {
  height: 56px;
  display: flex;
  align-items: center;
  justify-content: center;
}
.pf-result-icon { font-size: 26px }

.pf-result-body { padding: 8px 10px 10px }

.pf-result-name {
  font-size: 12px;
  font-weight: 600;
  color: var(--vp-c-text-1, #1e293b);
  line-height: 1.3;
  margin-bottom: 3px;
}

.pf-result-time {
  font-size: 13px;
  font-weight: 700;
  color: var(--vp-c-text-1, #1e293b);
  margin-bottom: 6px;
  font-family: var(--vp-font-family-mono, monospace);
}

.pf-result-orders { display: flex; gap: 4px; flex-wrap: wrap }

.pf-order-badge {
  font-size: 10px;
  font-weight: 600;
  padding: 2px 6px;
  border-radius: 4px;
}
.pf-order-badge.req { color: #fff }
.pf-order-badge.cmp { background: var(--vp-c-bg-soft, #f1f5f9); color: var(--vp-c-text-2, #64748b) }

/* ── Stream log ── */

.pf-log-panel {
  background: #0f172a;
  border-top: 1px solid #1e293b;
}

.pf-log-header {
  width: 100%;
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 8px 14px;
  font-size: 11px;
  font-weight: 600;
  color: #475569;
  cursor: pointer;
  background: transparent;
  border: none;
  letter-spacing: 0.05em;
  text-transform: uppercase;
  text-align: left;
}
.pf-log-header:hover { color: #64748b }

.pf-log-subtitle {
  font-weight: 400;
  text-transform: none;
  letter-spacing: 0;
  color: #334155;
}

.pf-log-count {
  font-family: var(--vp-font-family-mono, monospace);
  font-size: 10px;
  background: #1e293b;
  color: #64748b;
  padding: 2px 7px;
  border-radius: 4px;
  text-transform: none;
  letter-spacing: 0;
}

.pf-log-body {
  max-height: 140px;
  overflow-y: auto;
  padding: 0 14px 10px;
  font-family: var(--vp-font-family-mono, 'SF Mono', 'Fira Code', monospace);
  font-size: 11px;
}

.pf-log-empty { color: #334155; font-size: 11px; padding: 4px 0; margin: 0 }

.pf-log-line {
  display: flex;
  gap: 10px;
  padding: 2px 0;
  line-height: 1.5;
  animation: pf-slide-in 0.1s ease;
}
@keyframes pf-slide-in { from { opacity: 0 } to { opacity: 1 } }

.pf-log-time  { color: #334155; flex-shrink: 0 }
.pf-log-value { color: #475569; word-break: break-all }

.pf-log-line.start    .pf-log-label { color: #60a5fa }
.pf-log-line.done     .pf-log-label { color: #34d399 }
.pf-log-line.error    .pf-log-label { color: #f87171 }
.pf-log-line.complete .pf-log-label { color: #a78bfa }
.pf-log-line.cancelled .pf-log-label { color: #fbbf24 }
</style>
