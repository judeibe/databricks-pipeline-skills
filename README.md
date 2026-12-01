# databricks-pipeline-skills

[![skills.sh](https://skills.sh/b/judeibe/databricks-pipeline-skills)](https://skills.sh/judeibe/databricks-pipeline-skills)

Agent skills for designing and reviewing data pipelines on Databricks.

| Skill | Use it to |
| --- | --- |
| [`data-pipeline-architect`](skills/data-pipeline-architect/SKILL.md) | Design pipelines end to end: Lakeflow Spark Declarative Pipelines, Auto Loader, Lakeflow Connect, Zerobus, Lakeflow Jobs, bundles and Unity Catalog. Covers idempotency, backfills, CDC, schema evolution and data quality gates. |
| [`data-pipeline-review`](skills/data-pipeline-review/SKILL.md) | Audit existing Databricks data and ML pipelines: duplicates, gaps, stale data, retry and backfill safety, permissions, lineage, MLflow training and model serving. |

The two are a pair: use the architect to design, the review skill to audit what exists.

## Install

Install with the [skills CLI](https://www.skills.sh/docs):

```bash
# both skills
npx skills add judeibe/databricks-pipeline-skills

# one skill
npx skills add judeibe/databricks-pipeline-skills --skill data-pipeline-architect

# list what the repo offers without installing
npx skills add judeibe/databricks-pipeline-skills --list
```

## Databricks product skills

These skills hold the architecture decisions and rely on the official Databricks product skills (`databricks-pipelines`, `databricks-jobs`, `databricks-dabs` and others) for exact API and CLI syntax. Install those with the [Databricks CLI](https://docs.databricks.com/aws/en/agent-skills):

```bash
# all detected coding agents
databricks aitools install

# one agent
databricks aitools install --agents claude-code

# this project only, instead of globally
databricks aitools install --scope project

# keep them current
databricks aitools list
databricks aitools update
```

If you installed the deprecated AI Dev Kit skills, uninstall them first to avoid conflicts. Run `databricks aitools install --help` for the remaining flags, such as `--skills-only` and `--skills`.

## Checks

Every pull request runs `.github/workflows/pull_request.yaml`:

| Job | Gate? | What it does |
| --- | --- | --- |
| Skill checks | Yes | Runs `.github/scripts/check_skills.py`: Anthropic's [skill authoring best practices](https://platform.claude.com/docs/en/agents-and-tools/agent-skills/best-practices) (frontmatter limits, 500-line body, a Contents list on references over 100 lines, every supporting file linked, valid links) and static security heuristics (hidden Unicode, download-and-run, base64 decode, credential-shaped strings, a Safety section with approval language). No secrets or network access. |
| AI security review | No | Sends the diff of `skills/` to the GitHub Copilot CLI through `actions/ai-inference` and writes an advisory review to the job summary. Needs a `COPILOT_PAT` repository secret (a fine-grained personal access token with the Copilot Requests permission); without it the job skips. Skipped for forks. No tools are allowed, so the diff cannot run commands. |

Run the gate locally from the repository root with `python3 .github/scripts/check_skills.py` (add `--strict` to fail on warnings).

These checks are a pre-merge proxy. The [skills.sh](https://www.skills.sh) audits (Gen Agent Trust Hub, Socket and Snyk) run on their side after publishing and are not reproduced here. [`evals/`](evals/README.md) holds manual eval scenarios for both skills.

## Layout

```
skills/
  data-pipeline-architect/
    SKILL.md
    references/  templates/  examples/   (templates/canonical-example.md scaffolds a team's own example)
  data-pipeline-review/
    SKILL.md
    references/  templates/
evals/            eval scenarios and fixtures (not installed with the skills)
.github/          pull request workflow, check script and review prompt
```

## License

MIT
