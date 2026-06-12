# rxjs-consistency

[![skills.sh](https://skills.sh/b/guidogl/rxjs-consistency)](https://skills.sh/guidogl/rxjs-consistency)
[![License](https://img.shields.io/badge/License-Apache%202.0-green.svg)](./LICENSE.txt)
[![Agent Skills Spec](https://img.shields.io/badge/Agent%20Skills-Specification-blue)](https://agentskills.io)
[![RxJS](https://img.shields.io/badge/RxJS-7-B7178C?logo=reactivex&logoColor=white)](https://rxjs.dev)

An agent skill that makes generated rxjs code consistent: one canonical, modern idiom set
instead of a mix of legacy and current APIs.

## What it does

RxJS is stable, but generated code resurrects dead eras (patch imports, `toPromise()`), nests subscribes instead of flattening, and leaks long-lived subscriptions. This skill pins the canonical idioms — pipe-only composition, the switchMap/mergeMap/concatMap/exhaustMap decision table, takeUntil teardown, observer-object subscribe — and catalogs the shareReplay and cold/hot traps.

## Install

**skills.sh**

```bash
npx skills add guidogl/rxjs-consistency
```

**Claude Code plugin marketplace**

```
/plugin marketplace add guidogl/rxjs-consistency
```

## Contents

- `SKILL.md` — the skill instructions: canonical idioms, pitfalls, version notes, workflow.
- `references/rxjs-patterns.md` — deep reference: legacy→modern migration map and
  expanded per-topic patterns, gotchas, and code examples.

## License

Apache-2.0 — see [`LICENSE.txt`](./LICENSE.txt).
