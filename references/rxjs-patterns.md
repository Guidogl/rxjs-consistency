# RxJS patterns — deep reference

Target: RxJS 7 (written to be v8-clean). Read this when a SKILL.md rule needs
justification, when choosing operators, or when debugging leaks and races.

## 1. Migration map: legacy → modern

| Legacy (do not write) | Modern replacement | Changed |
| --- | --- | --- |
| `import 'rxjs/add/operator/map'` + chaining | `source$.pipe(map(...))` | v6 |
| `Observable.of/from/interval` statics | `of`, `from`, `interval` from `rxjs` | v6 |
| `import { map } from 'rxjs/operators'` | `from 'rxjs'` (v7.2+; operators path still works) | v7.2 |
| `obs$.toPromise()` | `firstValueFrom(obs$)` / `lastValueFrom(obs$)` | deprecated v7, removed v8 |
| `subscribe(next, err, complete)` | `subscribe({ next, error, complete })` | deprecated v6.4 |
| `catchError((e) => Observable.throw(e))` | `throwError(() => e)` (factory form) | v7 |
| `combineLatest(a$, b$)` rest args | `combineLatest([a$, b$])` array form | v6.5 |
| `retryWhen(...)` hand-built backoff | `retry({ count, delay })` config object | v7.4 |
| custom `pluck` chains | `map(x => x.a.b)` (`pluck` deprecated) | v7 |
| `timer(0, 0).pipe(...)` busy hacks | `scheduled`/explicit schedulers, rarely needed | — |

## 2. Subscription lifetime patterns

```ts
// Pattern A — takeUntil (pre-16 Angular, any framework)
private readonly destroy$ = new Subject<void>();
ngOnInit() {
  this.ws.messages$
    .pipe(takeUntil(this.destroy$))
    .subscribe((m) => this.apply(m));
}
ngOnDestroy() {
  this.destroy$.next();
  this.destroy$.complete();
}

// Pattern B — takeUntilDestroyed (Angular 16+, in injection context)
this.ws.messages$.pipe(takeUntilDestroyed()).subscribe((m) => this.apply(m));

// Pattern C — collected subscriptions (non-DI environments)
private readonly subs = new Subscription();
this.subs.add(stream$.subscribe(...));
dispose() { this.subs.unsubscribe(); }   // unsubscribes all children
```

- Self-completing streams (`first()`, `take(1)`, `firstValueFrom`, HTTP-style one-shots)
  don't need teardown — but only if they *actually* complete; verify the source.
- `takeUntil` position: after flatteners and stateful operators, before pure-output ones.
  `…pipe(switchMap(...), takeUntil(d$))` cancels inner work; `…pipe(takeUntil(d$),
  switchMap(...))` can leave an inner subscription running.

## 3. Flattening semantics, precisely

All four take a project function returning an inner observable and manage its subscription:

- **switchMap** — unsubscribes the previous inner on each outer emission. Cancels stale
  work; can starve completion under rapid emissions. Reads/latest-wins.
- **mergeMap** — subscribes all inners concurrently (`concurrent` arg caps it). Unordered
  results: never use when response order maps to UI state keyed by "latest".
- **concatMap** — queues inners, strictly ordered, backpressure builds up if producers
  outpace consumers. Writes that must serialize.
- **exhaustMap** — drops outer emissions while an inner is active. Double-click/submit
  protection.

Race illustration (typeahead): `mergeMap` + slow "ab" response arriving after fast "abc"
response renders stale results. `switchMap` structurally prevents it.

## 4. Combination operators

| Operator | Emits | Use |
| --- | --- | --- |
| `combineLatest([a$, b$])` | on any change, after **all** emitted once | derived view state |
| `withLatestFrom(b$)` | on **source** emissions, snapshotting b$ | event + current state |
| `zip([a$, b$])` | pairwise, index-aligned | lockstep streams (rare) |
| `forkJoin([a$, b$])` | once, last values, when **all complete** | parallel one-shots ("Promise.all") |
| `merge(a$, b$)` | interleaved as they arrive | unifying event sources |
| `concat(a$, b$)` | b$ after a$ completes | sequenced phases |
| `race([a$, b$])` | mirror of first to emit | timeout fallbacks |
| `startWith(x)` | seed value first | priming combineLatest/scan |

`forkJoin` never emits if any input never completes (e.g. a Subject) — the classic
"forkJoin hangs" bug. `combineLatest` never emits until every source has emitted — seed
with `startWith` where needed.

## 5. Subjects and multicasting

| Type | Late subscriber receives | Use |
| --- | --- | --- |
| `Subject` | nothing (events after subscribe) | event buses, signals |
| `BehaviorSubject(initial)` | current value immediately | state containers; `.value` for imperative reads |
| `ReplaySubject(n)` | last n values | reconnect/late-join scenarios |
| `AsyncSubject` | final value at complete | rare |

Service-state house pattern:

```ts
private readonly state$ = new BehaviorSubject<Cart>(emptyCart);
readonly cart$ = this.state$.asObservable();
update(fn: (c: Cart) => Cart) { this.state$.next(fn(this.state$.value)); }
```

### shareReplay semantics

`shareReplay({ bufferSize: 1, refCount: true })`:

- `refCount: true` — source unsubscribed when subscriber count hits 0 (resubscribe
  restarts it). Without it (default!) the source stays hot forever once started.
- Replays the buffer to late subscribers — cache semantics for HTTP:

```ts
readonly config$ = this.http.get<Config>("/api/config").pipe(
  shareReplay({ bufferSize: 1, refCount: false }),  // deliberate: cache for app lifetime
);
```

Choose `refCount` per case and write it explicitly; v7's `share({ resetOnRefCountZero,
resetOnError, resetOnComplete })` exposes the same knobs for non-replay sharing.

## 6. Error handling and retry

```ts
poll$ = interval(5000).pipe(
  switchMap(() =>
    this.api.status().pipe(
      retry({ count: 2, delay: (err, n) => timer(1000 * 2 ** n) }), // backoff
      catchError((err) => {
        this.log.warn(err);
        return of(STATUS_UNKNOWN);          // inner fallback keeps polling alive
      }),
    ),
  ),
);
```

- An uncaught error **terminates** the stream: outer-level `catchError` on a polling/event
  stream means one failure kills it permanently. Contain errors at the inner level.
- `catchError` must return an observable (`of(fallback)`, `EMPTY`, or `throwError(() =>
  e)` to rethrow).
- `retry` resubscribes the *source* — only meaningful on cold observables; retrying a
  Subject does nothing.
- `finalize(fn)` runs on error, complete, or unsubscribe — loading-spinner teardown lives
  here, not in `complete`.
- `timeout({ first: 5000 })` then catch `TimeoutError` for hanging sources.

## 7. Promises ↔ observables

| Direction | Form | Note |
| --- | --- | --- |
| Promise → Observable | `from(promise)` / `defer(() => promise)` | `defer` makes it lazy/retryable; bare `from` of an already-created promise is already running |
| Observable → one value | `await firstValueFrom(obs$)` | rejects `EmptyError` on empty; `{ defaultValue }` opt-out |
| Observable → final value | `await lastValueFrom(obs$)` | waits for complete — never on infinite streams |

`async` functions inside `subscribe(...)` are a smell: move the async work into the stream
(`switchMap(() => from(doAsync()))`) so cancellation and errors stay managed.

## 8. Testing

- Marble tests via `TestScheduler.run(({ cold, hot, expectObservable }) => ...)` for
  time-sensitive operators (debounce, retry backoff).
- For simple streams, `firstValueFrom` + async test is fine.
- Don't add `delay(0)`/`setTimeout` to tests to "make them pass" — control time with the
  scheduler.

## 9. Review checklist

1. `subscribe` inside `subscribe` → flatten with the table's operator.
2. `.toPromise()`, patch imports, method chaining → modernize.
3. Long-lived `.subscribe()` without teardown → takeUntil/takeUntilDestroyed/async pipe.
4. `catchError` only at the outer end of an infinite stream → move inner.
5. `shareReplay(1)` bare → spell out refCount intent.
6. `forkJoin` over non-completing sources; `combineLatest` missing seeds.
7. Multi-callback subscribe; side effects in `map`; `tap` mutating shared state.
8. Wrong flattener for the interaction semantics (latest-wins vs queue vs ignore).
