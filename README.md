# rxjs-orchestrator-skill

A Claude Code **skill** for designing and writing RxJS orchestration code.

Inspired by [Ray Amjad's](https://www.youtube.com/@RAmjad) `claude-code-workflow-creator`,
which applies the same pattern-first design philosophy to Claude's Workflow tool.
This skill applies the same approach to **generic RxJS orchestration**.

## What it does

Drop a description of your async problem — live search, parallel HTTP, polling,
retry, sequential pipeline — and Claude will:

1. Identify the job shape (trigger type, concurrency model, result handling)
2. Pick the right flattening operator (`switchMap` / `mergeMap` / `concatMap` / `exhaustMap`)
3. Select the closest pattern from the library
4. Write typed, composable TypeScript with the four foundational patterns applied

## Install

### As a plugin (recommended)

```bash
claude plugin marketplace add hansschenker/rxjs-orchestrator-skill
claude plugin install rxjs-orchestrator@hansschenker
```

Restart Claude Code. The skill triggers automatically on RxJS orchestration requests, or invoke it explicitly with `/rxjs-orchestrator`.

### Manual copy (alternative)

```bash
mkdir -p ~/.claude/skills
cp -R skills/rxjs-orchestrator ~/.claude/skills/rxjs-orchestrator
```

Restart Claude Code. The skill is available on the next session.

## Development

The skill's TypeScript templates and examples are type-checked with `tsc`:

```bash
npm install
npm run typecheck
```

Run this after editing anything under `skills/rxjs-orchestrator/assets/` — every
shipped `.ts` file must compile clean under `strict`. The `.vue` SFCs and the
code blocks inside `references/patterns.md` are not covered; when you change a
pattern, keep the corresponding template/example in sync (the templates are the
type-checked mirror of the reference patterns).

## What is in this repo

| Path | What it is |
|------|------------|
| `package.json` / `tsconfig.json` | Dev tooling: `npm run typecheck` compiles all templates/examples with `tsc --strict`. |
| `.claude-plugin/plugin.json` | Plugin manifest — name, version, metadata. |
| `.claude-plugin/marketplace.json` | Lets this repo double as a plugin marketplace (`@hansschenker`). |
| `skills/rxjs-orchestrator/SKILL.md` | Skill entry point: the procedure Claude follows. |
| `skills/rxjs-orchestrator/references/api-reference.md` | Every operator you'll reach for, grouped by purpose. |
| `skills/rxjs-orchestrator/references/patterns.md` | **Part A** — four foundational patterns (error, concurrency, subscription, logging). **Part B** — 10 use-case patterns with runnable TypeScript. |
| `skills/rxjs-orchestrator/assets/templates/` | Three starter files: `switchmap`, `pipeline`, `loop`. |
| `skills/rxjs-orchestrator/assets/examples/live-search.ts` | Generic live search factory — `switchMap` + debounce. |
| `skills/rxjs-orchestrator/assets/examples/parallel-fetch.ts` | Parallel fan-out with concurrency cap — `mergeMap` + `toArray`. |
| `skills/rxjs-orchestrator/assets/examples/polling.ts` | Polling with stop condition — `timer` + `switchMap` + `takeWhile`. |
| `skills/rxjs-orchestrator/assets/examples/product-search.ts` | Live search with DOM wiring and teardown function. |
| `skills/rxjs-orchestrator/assets/examples/product-search.html` | Standalone demo with RxJS via CDN and live stream log panel. |
| `skills/rxjs-orchestrator/assets/examples/ProductSearch.vue` | **VitePress-ready Vue 3 SFC** — drop into `.vitepress/components/` and use as `<ProductSearch />` in any `.md` page. |

## The two core questions

These two questions pick the right operator in almost every case:

**1. When a new trigger arrives while previous work is in-flight:**

| Answer | Operator |
|---|---|
| Cancel previous | `switchMap` |
| Queue it | `concatMap` |
| Ignore it | `exhaustMap` |
| Run both | `mergeMap` |

**2. Do you need all results at once, or as they arrive?**

| Answer | Operator |
|---|---|
| All at once | `forkJoin` |
| As they arrive | `mergeMap` |

## The four foundational patterns (apply to every stream)

| # | Pattern | Rule |
|---|---|---|
| F1 | Error handling | `catchError` belongs inside the inner observable |
| F2 | Concurrency | Always cap `mergeMap` — default 5 |
| F3 | Subscription | Every long-lived stream uses `takeUntil(destroy$)` |
| F4 | Logging | All side effects go in `tap`, never inside transform operators |

## The 10 use-case patterns

| Pattern | Use case |
|---|---|
| 1 — Live Search | Search input, typeahead, navigation |
| 2 — Parallel Fan-out | Fire N requests, combine results |
| 3 — Sequential Pipeline | Steps that must run in order |
| 4 — Concurrent Pipeline | Multi-stage, items advance independently |
| 5 — Prevent Double Submit | Guard against duplicate submissions |
| 6 — Polling | Check for updates on a schedule |
| 7 — Accumulate to Target | Collect until N items |
| 8 — Discovery Loop | Keep fetching until nothing new found |
| 9 — Resilient Request | Retry with exponential backoff |
| 10 — Cache + Multicast | Share expensive work across subscribers |
