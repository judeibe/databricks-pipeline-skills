# Canonical Pipeline Example: <pipeline-name>

> Copy this into your own repo (for example `docs/pipelines/<name>.md`) and describe one real, representative pipeline. Agents that find it use it in place of the generic worked example. Keep it short and true; update it when the pipeline changes. Link code instead of pasting it.

## 1. What it is
- **Purpose and consumers:**
- **Owner and on-call:**
- **Freshness SLA and volume:**
- **Code and config:** <paths to pipeline source, job definitions and deployment config>

## 2. Layers and naming
| Layer (your name) | Purpose | Catalog.schema or path | Format and layout |
|---|---|---|---|
| | | | |

## 3. Grain and keys
| Dataset | One row per ... | Business key | Ordering column for changes |
|---|---|---|---|
| | | | |

## 4. How each write stays safe on retry
| Write | Mechanism (checkpoint / Auto CDC / MERGE / REPLACE WHERE / overwrite) | Why re-running it changes nothing |
|---|---|---|
| | | |

## 5. Backfill and recovery
- **How to backfill a date range or slice (the exact parameters):**
- **Refresh policy and who may run a full refresh:**
- **Rollback (table versions, repair runs):**

## 6. Quality gates
| Boundary | Check | Action on failure (warn / drop / fail / quarantine) |
|---|---|---|
| | | |

## 7. Orchestration and compute
- **Orchestrator and triggers:**
- **Compute and why (serverless, classic, GPU):**
- **Retries, timeouts, concurrency, alerts:**

## 8. Deliberate deviations from the skill's stack defaults
- <choice> because <reason>. (These are not defects; an agent reviewing this repo should honour them unless they break an invariant.)

## 9. Known gaps
-
