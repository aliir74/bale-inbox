# Repository checks

Install uv. It fetches Python 3.12 if needed. Run `bash .github/check.sh` from the repository root. The same command runs on pull requests and pushes to main. The tests use invented accounts and local fake servers, never Bale or Telegram.

| Check | Scope | Must be |
| --- | --- | --- |
| Ruff lint and format | all Python files | clean |
| Ruff annotation rules | function arguments and returns in `src` | complete |
| ty | `src`, with warnings as errors | clean |
| pytest with coverage | every file in `src`, imported or not | 100% of statements and branches |
| `uv build` | wheel, not published | builds |

No source file is excluded from coverage. The annotation rules do not flag an explicit `Any`, and ty has no measure of inferred type coverage. Tests are linted but not type checked.
