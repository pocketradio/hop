# Hop Agent Instructions

Hop is a resume-grade distributed web crawler built in Go. The canonical implementation plan is [docs/PLAN.md](docs/PLAN.md). Read that plan before changing the project, follow its phase order, and keep implementation work within the currently approved phase.

## Working rules

- Do not start a later phase because it seems convenient. Confirm the current phase and its acceptance criteria first.
- Keep the code minimal, readable, and idiomatic Go. Prefer the standard library and small focused dependencies.
- Keep responsibilities narrow. Packages and types must have one clear reason to change.
- Do not add wrappers, interfaces, configuration fields, or abstractions without a current caller, a clear boundary, and tests that justify them.
- Propagate `context.Context` through network, storage, messaging, and Redis operations.
- Bound concurrency, queues, response sizes, retries, and timeouts. Every overflow path must be explicit.
- Treat external input as hostile. Validate URLs, enforce SSRF protection, honor robots.txt, and identify the crawler.
- Prefer at-least-once delivery with idempotent operations. Never claim exactly-once behavior without evidence.
- Add focused tests with each behavior. Run formatting, vet, unit tests, race tests, and relevant integration tests before reporting completion.
- Do not invent benchmark or resume metrics. Record the workload, environment, commit, and measured result.
- Avoid unrelated refactors and generated bloat. Preserve existing user changes.
- Treat `README.md` as user-owned. Do not create, edit, reformat, or update it unless the user explicitly asks for a README change.
- Match the user's established coding style: concise, idiomatic, readable, and practical. Avoid generic generated boilerplate, excessive comments, decorative abstractions, and wording that does not sound like the surrounding code.

## Phase and commit protocol

- Work on one approved phase at a time. Do not begin a later phase in the same implementation pass.
- Before implementation, state the phase, acceptance criteria, and expected file boundaries.
- After implementation, run the phase-specific verification and report the results, limitations, and next dependency.
- Wait for explicit user authorization before starting the next phase.
- Never create a commit unless the user explicitly asks for one.
- When asked to commit, stage only the intended changes and inspect the staged diff before committing.
- Keep commits small and cohesive: each commit should cover one small feature, behavior, fix, or closely related file change.
- Split unrelated files or independent changes into separate commits. Do not create broad block commits when the work can be cleanly divided.
- Every commit message must be lowercase, concise, professional, and use a conventional prefix such as `feat:`, `fix:`, `chore:`, `docs:`, `test:`, `refactor:`, `perf:`, `build:`, or `ci:`.
- Use precise, varied action wording that describes the actual change; do not begin successive commit messages with the same generic verb such as `add`.
- Never include a coauthor line, `Co-authored-by` trailer, or any other coauthor attribution in a commit message.
- Do not push, create pull requests, or rewrite history unless the user explicitly asks.

## Required handoff for each phase

Every phase handoff must state:

1. What was implemented.
2. What remains out of scope.
3. Which commands or tests were run.
4. The observed results and any limitations.
5. The next phase dependency, without starting it automatically.

## Source of truth

When the conversation and the plan disagree, stop and ask which decision applies. Update `docs/PLAN.md` after an approved planning change before implementing against it. Keep `AGENTS.md` focused on durable engineering rules; keep detailed phase requirements and decisions in the plan.
