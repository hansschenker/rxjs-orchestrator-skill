# Example streams

Six complete, typed examples. Each demonstrates a combination of foundational
patterns (F1–F4) and a use-case pattern.

| File | Pattern | Demonstrates |
|---|---|---|
| `live-search.ts` | Pattern 1 — Live Search | `switchMap` + debounce, `catchError` inside inner observable (F1), `takeUntil` teardown (F3), `tap` logging (F4) |
| `product-search.ts` | Pattern 1 — Live Search | Full DOM wiring layer, teardown function returned to caller, typed `Product` interface |
| `ProductSearch.vue` | Pattern 1 — Live Search | VitePress-ready Vue 3 SFC; `Subject` bridges `@input` to RxJS; stream in `onMounted`/`onUnmounted`; scoped styles use VitePress CSS variables for dark mode |
| `product-search.html` | Pattern 1 — Live Search | Standalone HTML demo with RxJS via CDN; live stream log panel showing `tap()` output in real time |
| `parallel-fetch.ts` | Pattern 2b — Parallel Fan-out | `mergeMap` with concurrency cap (F2), per-item `catchError` (F1), null filtering after `toArray` |
| `polling.ts` | Pattern 6 — Polling | `timer` + `switchMap`, `takeWhile` with stop condition, `takeUntil` manual cancel (F3), per-tick `catchError` (F1) |

## What every example applies

All examples apply the four foundational patterns consistently:

- **F1 (Error handling):** `catchError` is always on the *inner* observable. One failure never kills the outer stream.
- **F2 (Concurrency):** `mergeMap` always has an explicit concurrency cap.
- **F3 (Subscription):** streams that must stop use `takeUntil(destroy$)` or return a `cancel()` / teardown function.
- **F4 (Logging):** every observable stage has a `tap` that logs to console. In production, swap `console.log` for your observability tool.

## VitePress usage (ProductSearch.vue)

```ts
// .vitepress/theme/index.ts
import DefaultTheme from 'vitepress/theme'
import ProductSearch from '../components/ProductSearch.vue'

export default {
  ...DefaultTheme,
  enhanceApp({ app }) {
    app.component('ProductSearch', ProductSearch)
  }
}
```

Then in any `.md` page:

```md
<ProductSearch />
```

Requires `rxjs` in your project (`npm install rxjs`). The component is SSR-safe —
all stream setup is inside `onMounted`.
