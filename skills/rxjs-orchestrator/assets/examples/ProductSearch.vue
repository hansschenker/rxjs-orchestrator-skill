<script setup lang="ts">
/**
 * ProductSearch.vue — RxJS Live Search demo component
 * Pattern 1: switchMap + debounceTime
 *
 * VitePress usage:
 *   1. Copy this file to .vitepress/components/ProductSearch.vue
 *   2. Register globally in .vitepress/config.ts (or theme/index.ts):
 *        import ProductSearch from './components/ProductSearch.vue'
 *        export default { enhanceApp({ app }) { app.component('ProductSearch', ProductSearch) } }
 *   3. In any .md file:
 *        <ProductSearch />
 *
 * Requires: rxjs (npm install rxjs)
 */

import { ref, onMounted, onUnmounted, nextTick } from 'vue'
import { Subject, Observable, EMPTY } from 'rxjs'
import {
  debounceTime, distinctUntilChanged, switchMap,
  tap, catchError,
} from 'rxjs'
import type { Subscription } from 'rxjs'

// ── Types ─────────────────────────────────────────────────────────────────────

interface Product {
  id:       string
  name:     string
  price:    number
  category: string
}

interface LogLine {
  id:    number
  time:  string
  type:  'input' | 'debounced' | 'searching' | 'results' | 'cancelled' | 'error'
  label: string
  value: string
}

type StatusType = 'idle' | 'debouncing' | 'searching' | 'results' | 'empty' | 'error'

// ── Static data ───────────────────────────────────────────────────────────────

const CATEGORY_META: Record<string, { color: string; bg: string; emoji: string }> = {
  Electronics: { color: '#3B82F6', bg: '#EFF6FF', emoji: '⚡' },
  Clothing:    { color: '#8B5CF6', bg: '#F5F3FF', emoji: '👕' },
  Books:       { color: '#F59E0B', bg: '#FFFBEB', emoji: '📚' },
  Home:        { color: '#10B981', bg: '#ECFDF5', emoji: '🏠' },
  Sports:      { color: '#EF4444', bg: '#FEF2F2', emoji: '🏃' },
  Food:        { color: '#F97316', bg: '#FFF7ED', emoji: '🥑' },
}

const PRODUCTS: Product[] = [
  { id: 'e1', name: 'Wireless Headphones',    category: 'Electronics', price: 79.99  },
  { id: 'e2', name: 'Mechanical Keyboard',    category: 'Electronics', price: 129.99 },
  { id: 'e3', name: 'USB-C Hub',              category: 'Electronics', price: 49.99  },
  { id: 'e4', name: 'HD Webcam',              category: 'Electronics', price: 89.99  },
  { id: 'e5', name: 'LED Desk Lamp',          category: 'Electronics', price: 34.99  },
  { id: 'c1', name: 'Running Shoes',          category: 'Clothing',    price: 99.99  },
  { id: 'c2', name: 'Merino Wool Sweater',    category: 'Clothing',    price: 69.99  },
  { id: 'c3', name: 'Waterproof Jacket',      category: 'Clothing',    price: 149.99 },
  { id: 'c4', name: 'Cotton T-Shirt',         category: 'Clothing',    price: 24.99  },
  { id: 'c5', name: 'Slim Fit Jeans',         category: 'Clothing',    price: 59.99  },
  { id: 'b1', name: 'JavaScript: Good Parts', category: 'Books',       price: 19.99  },
  { id: 'b2', name: 'Clean Code',             category: 'Books',       price: 22.99  },
  { id: 'b3', name: 'Design Patterns',        category: 'Books',       price: 34.99  },
  { id: 'b4', name: 'Pragmatic Programmer',   category: 'Books',       price: 29.99  },
  { id: 'b5', name: "You Don't Know JS",      category: 'Books',       price: 17.99  },
  { id: 'h1', name: 'Bamboo Cutting Board',   category: 'Home',        price: 28.99  },
  { id: 'h2', name: 'Cast Iron Skillet',      category: 'Home',        price: 44.99  },
  { id: 'h3', name: 'Air Purifier',           category: 'Home',        price: 89.99  },
  { id: 'h4', name: 'Ergonomic Chair',        category: 'Home',        price: 299.99 },
  { id: 'h5', name: 'Standing Desk Mat',      category: 'Home',        price: 39.99  },
  { id: 's1', name: 'Yoga Mat',               category: 'Sports',      price: 29.99  },
  { id: 's2', name: 'Resistance Bands',       category: 'Sports',      price: 19.99  },
  { id: 's3', name: 'Water Bottle',           category: 'Sports',      price: 24.99  },
  { id: 's4', name: 'Foam Roller',            category: 'Sports',      price: 34.99  },
  { id: 's5', name: 'Jump Rope',              category: 'Sports',      price: 14.99  },
  { id: 'f1', name: 'Organic Coffee Beans',   category: 'Food',        price: 16.99  },
  { id: 'f2', name: 'Dark Chocolate Bar',     category: 'Food',        price: 8.99   },
  { id: 'f3', name: 'Matcha Green Tea',       category: 'Food',        price: 22.99  },
  { id: 'f4', name: 'Raw Honey Jar',          category: 'Food',        price: 12.99  },
  { id: 'f5', name: 'Mixed Nut Butter',       category: 'Food',        price: 9.99   },
]

// ── Simulated API (random delay + real cancellation via clearTimeout) ──────────

function searchProducts$(query: string): Observable<Product[]> {
  return new Observable<Product[]>(subscriber => {
    const delay = 300 + Math.random() * 400
    const timer = setTimeout(() => {
      const q = query.toLowerCase()
      const results = PRODUCTS.filter(p =>
        p.name.toLowerCase().includes(q) ||
        p.category.toLowerCase().includes(q)
      )
      subscriber.next(results)
      subscriber.complete()
    }, delay)

    // clearTimeout on teardown = what switchMap triggers on cancellation
    return () => {
      clearTimeout(timer)
      if (!subscriber.closed) {
        appendLog('cancelled', 'switchMap:', 'previous request cancelled')
      }
    }
  })
}

// ── Reactive state ────────────────────────────────────────────────────────────

const results      = ref<Product[]>([])
const status       = ref<StatusType>('idle')
const statusText   = ref('Type to search…')
const isSearching  = ref(false)
const showInitial  = ref(true)
const logLines     = ref<LogLine[]>([])
const logCollapsed = ref(false)
const logEl        = ref<HTMLElement | null>(null)

let logCounter = 0

function appendLog(type: LogLine['type'], label: string, value: string) {
  const now  = new Date()
  const time = [
    String(now.getMinutes()).padStart(2, '0'),
    String(now.getSeconds()).padStart(2, '0'),
  ].join(':') + '.' + String(now.getMilliseconds()).padStart(3, '0')

  logLines.value.push({ id: logCounter++, time, type, label, value })
  if (logLines.value.length > 60) logLines.value.shift()

  nextTick(() => {
    if (logEl.value) logEl.value.scrollTop = logEl.value.scrollHeight
  })
}

// ── Stream (set up in onMounted — safe for SSR / VitePress) ──────────────────

const query$ = new Subject<string>()
let subscription: Subscription | null = null

onMounted(() => {
  subscription = query$.pipe(

    // F4: log every raw keystroke
    tap(q => appendLog('input', '[product-search] input:', JSON.stringify(q))),
    tap(() => { status.value = 'debouncing'; statusText.value = 'Debouncing…' }),

    debounceTime(300),
    distinctUntilChanged(),

    tap(q => appendLog('debounced', '[product-search] debounced:', JSON.stringify(q))),

    switchMap(q => {
      if (q.trim().length < 2) {
        status.value  = 'idle'
        statusText.value = 'Type to search…'
        showInitial.value = true
        results.value = []
        return EMPTY
      }

      status.value     = 'searching'
      statusText.value = `Searching for "${q}"…`
      isSearching.value = true
      appendLog('searching', '[product-search] searching:', JSON.stringify(q))

      return searchProducts$(q).pipe(
        tap(products => {
          isSearching.value = false
          appendLog('results', '[product-search] results:', `${products.length} products`)
        }),

        // F1: catchError inside the inner observable — one failure never kills the stream
        catchError(err => {
          isSearching.value = false
          appendLog('error', '[product-search] error:', String(err))
          status.value     = 'error'
          statusText.value = 'Search failed — stream continues'
          return EMPTY
        }),
      )
    }),

  ).subscribe({
    next: products => {
      showInitial.value = false
      results.value = products
      if (products.length === 0) {
        status.value     = 'empty'
        statusText.value = 'No results found'
      } else {
        status.value     = 'results'
        statusText.value = `${products.length} result${products.length !== 1 ? 's' : ''}`
      }
    },
  })
})

// F3: unsubscribe on unmount
onUnmounted(() => {
  subscription?.unsubscribe()
  query$.complete()
})

function onInput(e: Event) {
  query$.next((e.target as HTMLInputElement).value)
}
</script>

<template>
  <div class="ps-root">

    <!-- ── Search box ── -->
    <div class="ps-search-section">
      <div class="ps-search-box">
        <svg class="ps-search-icon" viewBox="0 0 24 24" fill="none"
             stroke="currentColor" stroke-width="2" aria-hidden="true">
          <circle cx="11" cy="11" r="8"/><path d="m21 21-4.35-4.35"/>
        </svg>
        <input
          class="ps-input"
          type="text"
          placeholder="Search products, categories…"
          autocomplete="off"
          spellcheck="false"
          @input="onInput"
        />
        <div v-if="isSearching" class="ps-spinner" aria-label="Searching…" />
      </div>
      <div class="ps-status" :class="status">{{ statusText }}</div>
    </div>

    <!-- ── Results ── -->
    <div class="ps-results">
      <div v-if="showInitial" class="ps-placeholder">
        <span class="ps-big-icon">🔍</span>
        <p>Search 30 products across 6 categories</p>
      </div>
      <div v-else-if="results.length === 0 && status !== 'searching'" class="ps-placeholder">
        <span class="ps-big-icon">🫙</span>
        <p>No products found — try a different search</p>
      </div>
      <div v-else class="ps-grid">
        <div v-for="product in results" :key="product.id" class="ps-card">
          <div class="ps-swatch" :style="{ background: CATEGORY_META[product.category].bg }">
            {{ CATEGORY_META[product.category].emoji }}
          </div>
          <div class="ps-card-body">
            <div class="ps-name">{{ product.name }}</div>
            <div class="ps-price">${{ product.price.toFixed(2) }}</div>
            <span class="ps-badge"
                  :style="{ background: CATEGORY_META[product.category].color }">
              {{ product.category }}
            </span>
          </div>
        </div>
      </div>
    </div>

    <!-- ── Stream log ── -->
    <div class="ps-log-panel">
      <button class="ps-log-header" @click="logCollapsed = !logCollapsed">
        <span>
          Stream Log
          <span class="ps-log-subtitle">— tap() output</span>
        </span>
        <span class="ps-log-count">{{ logLines.length }} events {{ logCollapsed ? '▲' : '▼' }}</span>
      </button>

      <div v-show="!logCollapsed" ref="logEl" class="ps-log-body">
        <p v-if="logLines.length === 0" class="ps-log-empty">
          Start typing to see stream events…
        </p>
        <div
          v-for="line in logLines"
          :key="line.id"
          class="ps-log-line"
          :class="line.type"
        >
          <span class="ps-log-time">{{ line.time }}</span>
          <span class="ps-log-label">{{ line.label }}</span>
          <span class="ps-log-value">{{ line.value }}</span>
        </div>
      </div>
    </div>

  </div>
</template>

<style scoped>
/* Uses VitePress CSS variables where possible so dark mode works automatically */

.ps-root {
  font-family: var(--vp-font-family-base, -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif);
  border: 1px solid var(--vp-c-border, #e2e8f0);
  border-radius: 12px;
  overflow: hidden;
  margin: 24px 0;
}

/* ── Search section ── */

.ps-search-section {
  padding: 20px 20px 12px;
  background: var(--vp-c-bg, #fff);
  border-bottom: 1px solid var(--vp-c-border, #e2e8f0);
}

.ps-search-box {
  position: relative;
  display: flex;
  align-items: center;
}

.ps-search-icon {
  position: absolute;
  left: 14px;
  width: 18px;
  height: 18px;
  color: var(--vp-c-text-3, #94a3b8);
  pointer-events: none;
  flex-shrink: 0;
}

.ps-input {
  width: 100%;
  padding: 11px 44px;
  font-size: 15px;
  border: 2px solid var(--vp-c-border, #e2e8f0);
  border-radius: 10px;
  background: var(--vp-c-bg-soft, #f8fafc);
  color: var(--vp-c-text-1, #1e293b);
  outline: none;
  transition: border-color 0.15s, box-shadow 0.15s;
}

.ps-input::placeholder {
  color: var(--vp-c-text-3, #94a3b8);
}

.ps-input:focus {
  border-color: #3b82f6;
  box-shadow: 0 0 0 3px rgba(59, 130, 246, 0.15);
  background: var(--vp-c-bg, #fff);
}

.ps-spinner {
  position: absolute;
  right: 14px;
  width: 16px;
  height: 16px;
  border: 2px solid var(--vp-c-border, #e2e8f0);
  border-top-color: #3b82f6;
  border-radius: 50%;
  animation: ps-spin 0.6s linear infinite;
}

@keyframes ps-spin { to { transform: rotate(360deg) } }

/* Status bar */
.ps-status {
  margin-top: 8px;
  font-size: 12px;
  display: flex;
  align-items: center;
  gap: 6px;
  min-height: 20px;
}
.ps-status::before {
  content: '';
  width: 6px; height: 6px;
  border-radius: 50%;
  flex-shrink: 0;
}
.ps-status.idle       { color: var(--vp-c-text-3, #94a3b8) }
.ps-status.idle::before       { background: #cbd5e1 }
.ps-status.debouncing { color: #d97706 }
.ps-status.debouncing::before { background: #f59e0b }
.ps-status.searching  { color: #2563eb }
.ps-status.searching::before  { background: #3b82f6 }
.ps-status.results    { color: #059669 }
.ps-status.results::before    { background: #10b981 }
.ps-status.empty      { color: var(--vp-c-text-3, #94a3b8) }
.ps-status.empty::before      { background: #cbd5e1 }
.ps-status.error      { color: #dc2626 }
.ps-status.error::before      { background: #ef4444 }

/* ── Results ── */

.ps-results {
  background: var(--vp-c-bg-soft, #f8fafc);
  min-height: 160px;
  padding: 16px;
}

.ps-placeholder {
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  padding: 40px 20px;
  color: var(--vp-c-text-3, #94a3b8);
  text-align: center;
}
.ps-big-icon { font-size: 36px; margin-bottom: 8px }
.ps-placeholder p { font-size: 14px; margin: 0 }

.ps-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(160px, 1fr));
  gap: 12px;
}

.ps-card {
  background: var(--vp-c-bg, #fff);
  border: 1px solid var(--vp-c-border, #e2e8f0);
  border-radius: 10px;
  overflow: hidden;
  transition: box-shadow 0.15s, transform 0.15s;
  animation: ps-fade-in 0.2s ease;
}
.ps-card:hover {
  box-shadow: 0 4px 16px rgba(0,0,0,0.08);
  transform: translateY(-2px);
}

@keyframes ps-fade-in {
  from { opacity: 0; transform: translateY(6px) }
  to   { opacity: 1; transform: none }
}

.ps-swatch {
  height: 64px;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 28px;
}

.ps-card-body {
  padding: 10px 12px 12px;
}

.ps-name {
  font-size: 13px;
  font-weight: 600;
  color: var(--vp-c-text-1, #1e293b);
  line-height: 1.3;
}

.ps-price {
  font-size: 15px;
  font-weight: 700;
  color: var(--vp-c-text-1, #1e293b);
  margin-top: 4px;
}

.ps-badge {
  display: inline-block;
  margin-top: 6px;
  font-size: 10px;
  font-weight: 600;
  padding: 2px 7px;
  border-radius: 99px;
  color: #fff;
  letter-spacing: 0.02em;
}

/* ── Stream log ── */

.ps-log-panel {
  background: #0f172a;
  border-top: 1px solid #1e293b;
}

.ps-log-header {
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
.ps-log-header:hover { color: #64748b }

.ps-log-subtitle {
  font-weight: 400;
  text-transform: none;
  letter-spacing: 0;
  color: #334155;
}

.ps-log-count {
  font-family: var(--vp-font-family-mono, 'SF Mono', monospace);
  font-size: 10px;
  background: #1e293b;
  color: #64748b;
  padding: 2px 7px;
  border-radius: 4px;
  text-transform: none;
  letter-spacing: 0;
}

.ps-log-body {
  max-height: 140px;
  overflow-y: auto;
  padding: 0 14px 10px;
  font-family: var(--vp-font-family-mono, 'SF Mono', 'Fira Code', monospace);
  font-size: 11px;
}

.ps-log-empty {
  color: #334155;
  font-size: 11px;
  padding: 4px 0;
  margin: 0;
}

.ps-log-line {
  display: flex;
  gap: 10px;
  padding: 2px 0;
  line-height: 1.5;
  animation: ps-slide-in 0.1s ease;
}
@keyframes ps-slide-in { from { opacity: 0 } to { opacity: 1 } }

.ps-log-time  { color: #334155; flex-shrink: 0 }
.ps-log-value { color: #475569; word-break: break-all }

.ps-log-line.input     .ps-log-label { color: #475569 }
.ps-log-line.debounced .ps-log-label { color: #d97706 }
.ps-log-line.searching .ps-log-label { color: #60a5fa }
.ps-log-line.results   .ps-log-label { color: #34d399 }
.ps-log-line.cancelled .ps-log-label { color: #fbbf24 }
.ps-log-line.error     .ps-log-label { color: #f87171 }
</style>
