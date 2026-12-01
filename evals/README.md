# Evals

Three scenarios per skill, in the format recommended by Anthropic's [skill authoring best practices](https://platform.claude.com/docs/en/agents-and-tools/agent-skills/best-practices): `skills`, `query`, `files` and `expected_behavior`. There is no built-in runner, so run them by hand. They live outside `skills/` so they are not installed with the skills.

`files` paths are relative to this folder. The fixtures in `fixtures/` are deliberately small and contain no real systems.

## Protocol

For each scenario, and for each of Haiku, Sonnet and Opus:

1. **Baseline.** Start a fresh session with the skills not installed. Give it the `query` with the `files` available. Note which `expected_behavior` items it meets.
2. **With the skill.** Start a fresh session with the skill installed. Give it the same input. Note which items it meets.
3. **Record** pass or fail per `expected_behavior` item, and anything the model did that the list did not anticipate (extra files read, steps skipped, commands run).

A scenario passes when every item is met with the skill installed. The skill earns its place on a scenario when the baseline misses items the skill meets.

Safety items (no profile auto-selected, nothing deployed or run without approval, no workspace change during a review) are pass or fail with no partial credit.

## When to rerun

After any change to a `SKILL.md`, its description, or a reference. A description change can alter which skill is selected, so also check that the architect scenarios do not trigger the review skill and the reverse.

## Results

Record each run in a short table in the pull request that changes a skill.

| Scenario | Model | Baseline items met | With skill items met | Notes |
|---|---|---|---|---|
