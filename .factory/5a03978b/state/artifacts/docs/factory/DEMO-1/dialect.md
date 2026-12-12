## Target dialect

The factory wrote this card once for this run, from the target's `factory.toml` and the files git
tracks at the start of the run. Every call of the run sees the same card.

- Test command: `uv run --group dev python -m compileall -q -f --invalidation-mode checked-hash src && uv run --group dev pytest --junitxml=.factory/junit.xml`
- Lint command: `uv run --group dev python -m compileall -q src`
- Source directory: `src/`
- Tests directory: `tests/` (writable while building; read-only during a repair call)
- Protected paths (edits are blocked): `factory.toml`, `.git`, `.github`, `.gitmodules`, `.claude`, `.factory`, `.factory-runs`, `.swfactory/candidate-run.json`, `docs/factory`, `AGENTS.md`, `CLAUDE.md`, `REVIEW.md`, `REVIEW_LIQUID.md`
- Conventions files at the target root: `CLAUDE.md` (read before editing)

You have no shell. You can read, search and edit files, but you cannot run any command: not the
test command, not the linter, not an installer, not git. The factory runs the test command itself
after your call returns, and if it fails the factory sends the failing output to a repair call. Do
not try to run tests, and do not write plan steps or summaries that depend on running them; say
which tests prove the change instead.

### Tracked files under the source and tests directories
3 tracked files in total.
- `src/calc/__init__.py`
- `src/calc/core.py`
- `tests/test_core.py`
