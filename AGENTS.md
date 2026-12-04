# Agent instructions

## Scope and context

- Apply each rule proportionally to the request, affected files, and risk; perform steps and create artifacts only when they add value.
- Start from `README.md` and follow links relevant to the task; run environment setup only when the task needs that environment.
- Write all code, comments, documentation, task descriptions, and commits in English.
- Continue authorized work through implementation and verification. Resolve routine choices independently; ask only when missing information changes scope or outcome.

## Development

- Keep changes focused on the request and preserve unrelated user changes.
- Prefer simple solutions and one implementation per behavior; remove dead code, imports, files, and obsolete paths. Complete replacements across callers and docs; add abstractions only when concrete uses justify them.
- Value performance gains even when small; measure when evidence is needed.
- Keep inline comments short (constraints, intent, non-obvious behavior); put extended guides in `docs/`.

## Workflow and verification

- Match checks to risk: start with the narrowest useful check and broaden as integration impact warrants. Batch related edits before running checks; rerun only when new edits, failures, or open concerns require it.
- **Text changes:** verify accuracy, structure, links, and any documentation tooling or generated outputs.
- **Behavior changes:** exercise affected paths; add regression tests that fail on the original defect when useful; use mutation checks or benchmarks when evidence is needed.
- **Experiments:** evaluate alternatives with the smallest working demo, then apply production verification on integration.
- Wait on observable state, output, or signals with timeouts bounding failure (never fixed sleeps).
- Isolate checks from user settings, accounts, files, or running services using disposable environments and synthetic fixtures. Clean up temporary processes, sessions, sockets, and files even after failure.

## Tooling and scripts

- Keep `mise` as the entry point for project commands and pinned tools; install tools only when required and missing; reuse existing tasks.
- Put task implementations in `scripts/` (shebang, single responsibility, idempotent). Declare tasks in `mise.toml` (description, deps, env, args, inputs, outputs), composing existing tasks/scripts. Share one implementation across mise, hooks, and other callers.

## Documentation

- **Document the present state only.** Git holds history. Never write decision logs, changelogs, migration narratives ("previously X, now Y"), removed features/components, or past version notes into docs. When behavior changes, rewrite the section to state how the system works now and delete obsolete text, gaps, and images.
- Write for someone using the project, one question at a time: short concrete sentences, verified facts, and real command output. Mark placeholders and distinguish observed behavior, measurements, and inference.
- Update documentation alongside the behavior it describes, follow existing page names, and keep links, anchors, and images valid.

### Structure

| Path | Role and scope (present state only) |
| --- | --- |
| `README.md` | Front door: purpose, released install, first steps, concepts, interface, requirements, license, links to `docs/`, `docs/known-limitations.md`, and `docs/contributing.md`. |
| `docs/README.md` | Reading-order map: one-line question per page and a short recommended path. |
| `docs/concepts.md` | Core domain glossary: cell, lease, epoch, segment, and related terms. |
| `docs/how-to-*.md` | One practical question per page; start with `**The question:**` and state if standalone; prereqs, numbered steps with expected results, troubleshooting, and links to existing/next guides. |
| `docs/contributing.md` | Running from source, dev/build workflow, `mise` checks, CI jobs, benchmarks, and doc sync rules. |
| `docs/design.md` | Current system overview for contributors: model, components, protocols, constraints, and current measurements (stable numbered section IDs). State how it works now—never a history of past decisions. |
| `docs/known-limitations.md` | Current known limitations and open defects, with workarounds and evidence. Delete entries once resolved. |
| `docs/segment-format.md` | Replicated LTX segment format, page-hash sidecar, AEAD encryption envelope, N / N-1 format versioning, and Litestream compatibility. |
| `docs/storage-compatibility.md` | Object store requirements and observed conditional-write compatibility test results. |
| `docs/telemetry.md` | Catalog of `:telemetry` events, measurements, metadata, and native stats. |
| `docs/cost-of-a-cell.md` | Measured per-cell CPU, memory, store requests, bucket usage, presets, and node resource budgets. |

**Verification:** verify relative links and anchors with `mise run check:links` (`scripts/link-check`) and `README.md` release-please markers with `mise run check:readme` (`scripts/readme-check`). Keep `<!-- x-release-please-version -->` and `# x-release-please-version` lines in `README.md` intact.

## Delivery, commits, and pull requests

- Report what changed, verification results, material limitations, and any check not completed at the end of the work; do not report or pause commit by commit.
- Inspect the working tree and staged diff, group commits by intent, and stage specific paths/hunks non-interactively while preserving unrelated work.
- Use Conventional Commits: `type(scope): subject` (English imperative, ≤50 chars, lowercase after `:`, no trailing period; `!` + `BREAKING CHANGE:` footer). Explain non-obvious reasons in the body.
- Keep authorship strictly human: zero AI/agent attribution anywhere in commits or PR titles/descriptions (no trailers, signatures, badges, credits, generated-by links, `Co-Authored-By` naming agents/models, or `Generated with`).
- Agents may run `git push` whenever authorized by the human (either for a specific push or as standing authorization for the current work), without pausing to report each commit or push. Never infer permission for another remote, force-push, tags, or deployment—each requires explicit authorization.
