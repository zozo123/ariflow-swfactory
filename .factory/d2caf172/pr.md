# DEMO-1: Add percent_change(old, new) to calc

labels: factory, agent-authored

> **SCRIPTED REPLAY** — agent=scripted, no model calls; fixtures replayed from `demo/scripted`. Not real work: do not merge.

## Intent
Add percent_change(old, new) to calc (file:///home/hatch/workspace/patchreef-remake/demo/issue.md)

## Review — 4 finding(s)
### Major (1)
- `tests/test_percent_change.py:14` **No test for a negative baseline** — Spec R4 allows negative values but every test uses a positive `old`; percent_change(-100, -50) == -0.5 is unproven. Add one assertion with a negative baseline.
### Nit (3, 1 more dropped by the cap of 3)
- `src/calc/core.py:19` **Docstring could show the decrease example** — Stating `percent_change(200, 150) == -0.25` in the docstring makes the sign convention unambiguous for readers.
- `tests/test_percent_change.py:7` **test_exported could also assert callability** — `callable(calc.percent_change)` is a cheap extra assertion; not required.
- `tests/test_percent_change.py:18` **Match the ValueError message** — `pytest.raises(ValueError, match="non-zero")` pins the message the spec names.

## Approvals
| gate | decision | actor | at |
| --- | --- | --- | --- |
| intent | approve | replay:scripted-replay | 2026-12-12T13:59:47+00:00 |
| plan | approve | replay:scripted-replay | 2026-12-12T13:59:48+00:00 |

## Stages
| stage | status | duration s | cost usd | numbers |
| --- | --- | --- | --- | --- |
| intent | ok | 0.1 | 0.0000 |  |
| spec | ok | 0.3 | 0.0000 |  |
| plan | ok | 0.5 | 0.0000 | files=3, requirements=5, untested_requirements=1 |
| build_and_test | ok | 3.1 | 0.0000 | iterations=2, first_pass_ci=0, ratchet_reverts=0, best_iteration=2, tests_passed=1, tests_failed=0, tests_count=7 |
| review | ok | 0.5 | 0.0000 | requirements=5, untested_requirements=1, acceptance_tests=4, missing_acceptance_tests=0, blockers=0, findings=4, dropped_nits=1, fixes=0, reverted_fixes=0, blocker=0, major=1, minor=0, nit=3 |

## Provenance
- run `d2caf172` · agent `scripted` · sandbox `local:work`
- accepted inputs `inputs:c4c82bc51269c1bde605722f2a6d1359f4af08fe9ede41e8a083b52f5d2bf209` (policy `1924e2bea18d`) — every approval above was given for these
- artifact chain: `docs/factory/DEMO-1/` (intent, PRODUCT, TECH, split-spec binding, plan, review, approvals, metrics, agent/)
- commits authored by `swfactory-bot` with Factory-Run / Factory-Stage / Agent trailers
- adherence audit: `adherent` (`docs/factory/DEMO-1/adherence.json`, record-only)
