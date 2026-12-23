# Deployment & Rollback Guide

How code moves through DEV → UAT → PROD, where the deployment record lives,
how to roll back safely, and the end-to-end readiness checklist for the
E-Commerce Data Generation Platform (Phases 1-10).

Companion documents: `execution_guide.md` (how to *run* generation),
`security_guide.md` (credentials), `architecture.md` (design),
`troubleshooting.md` (failure triage).

---

## 1. The deployment model in one sentence

**A deployment updates job *definitions* in the Databricks workspace — it
never starts a run and never writes data.** Data generation is always a
separate, human action (section 4).

The unit of deployment is a **Declarative Automation Bundle** (`databricks.yml`
+ `resources/ecommerce_pipeline_job.yml`) with three targets:

| Environment | Branch | Deploy workflow | Trigger | Approval |
| --- | --- | --- | --- | --- |
| DEV | `develop` | `deploy-dev.yml` | push to `develop` | none |
| UAT | `uat` | `deploy-uat.yml` | push to `uat` | GitHub Environment `uat` |
| PROD | `main` | `deploy-prod.yml` | push to `main` | GitHub Environment `prod` (required reviewers) |

Promotion is PR-only, so the commit on `main` is by construction the exact
commit that passed UAT:

```
feature/* ──PR──► develop ──PR──► uat ──PR──► main
```

Each deploy workflow first re-runs the offline quality gates (ruff, syntax,
config validation), then a credential guard, then `databricks bundle deploy
-t <env>`, and finishes with a post-deploy verification that the job
definition exists and points at the right tasks.

---

## 2. Deploying (normal path)

1. **Merge the PR** into `develop` (or `uat`/`main` after validation).
2. **Watch two checks** on the GitHub *Actions* tab:
   * **CI** (lint, syntax, config validation, 66 offline tests) must be green
     on the merge commit.
   * **Deploy &lt;ENV&gt;** must be green end-to-end. It runs the offline gates
     again, deploys the bundle, and verifies the job definition.
3. **Record where the trace lives** (nothing to do — it is written
   automatically): every deploy writes a **GitHub Step Summary** with the
   commit SHA, deployer, UTC timestamp, workflow-run link, what was deployed,
   and an explicit "generation: NOT started" marker. Find it on the workflow
   run's Summary page. This is the deployment audit record.

The deployed artifact is the job `ecommerce-data-generation-<env>` in the
Databricks Jobs UI (created by the first deploy of each target; subsequent
deploys update it in place). The legacy manually-created job
`Ecommerce Data Generation - Finite Pipeline (Sequential)` remains for
comparison and is never touched by CD — retiring it is a deliberate human
decision.

### Deploying a specific commit manually

Use **Actions → Deploy DEV/UAT/PROD → Run workflow** (workflow_dispatch) on
the ref you want. This is the standard way to *re*-deploy a known-good commit
during rollback (section 5).

---

## 3. Traceability map

| Question | Where to look |
| --- | --- |
| What is deployed in DEV/UAT/PROD right now? | GitHub Step Summary of the latest successful Deploy workflow per branch |
| Which commit produced this job definition? | Same Step Summary ("Commit: <sha>"); the deployed commit always equals the branch head at deploy time |
| Did a deploy ever start a generation run? | No — every workflow's verification step asserts the definition only; the prod summary records "generation: NOT started" |
| What generation actually ran, when, and how much? | `data_generation_audit` table in the matching `ecommerce_audit*` schema (notebook 09 rolls it up) |
| What discrepancies were injected? | `generation_discrepancy_log` (notebook 10 rolls it up) |

---

## 4. Running generation (deliberately, never from CD)

| Environment | How to start |
| --- | --- |
| DEV | Jobs UI → `ecommerce-data-generation-dev` → Run now (or notebook 01+ dropdown; or the legacy manual job) |
| UAT | Jobs UI → `ecommerce-data-generation-uat`, **or** Actions → Deploy UAT → Run workflow with `run_validation_job=true` (the only CD-initiated run, opt-in, waits for SUCCESS) |
| PROD | **Jobs UI only**, started by a responsible human. No workflow, no parameter, no notebook path auto-starts it; the config PROD write-guard additionally requires the explicit `environment=prod` |

---

## 5. Rollback

### 5a. Definition rollback (the common case — a bad commit deployed)

Deployments are git-driven, so rollback is git-driven. Never force-push,
never edit the workspace job by hand — hand edits are silently overwritten by
the next deploy.

1. **Identify the last good commit** from the Deploy workflow's Step
   Summaries (latest green run before the incident).
2. **Revert the offending commit** on the affected branch:

   ```bash
   git checkout develop          # or uat / main
   git pull
   git revert <bad-commit-sha>
   git push                      # CD redeploys the restored definition
   ```

   A revert (not a reset) keeps history honest and the audit trail intact on
   protected branches. If the bad change is still mid-PR, just close the PR.
3. **Confirm** the Deploy workflow goes green and the Step Summary shows the
   reverted commit.

Alternative for speed: **Actions → Deploy &lt;ENV&gt; → Run workflow** on the
last good ref to re-deploy it immediately, then still do the revert so the
branch and the workspace agree.

### 5b. Configuration rollback

Config lives in git (`config/config.yaml` + `config/dev|uat|prod.yaml`), so a
bad config change rolls back the same way — it is just a commit. Before
pushing the revert, validate it offline exactly like CI does:

```bash
python scripts/validate_configs.py     # 8 checks: legacy, layering, guards
python -m pytest tests -q               # 66 offline tests
```

The PROD write-guard means a config mistake can never silently redirect
another environment's writes to prod storage: `*_prod` names require an
explicit `environment="prod"` load, and selected environments require their
matching schema suffixes.

### 5c. Data rollback — **there is none, by design**

Generation writes are append-oriented and checkpointed; **the platform never
deletes or repairs generated data automatically, and rollback procedures in
this document never touch data.** If a generation run produced bad data:

1. Check `data_generation_audit` (notebook 09) for the batch's status and
   `generation_discrepancy_log` (notebook 10) for what was actually injected —
   much "bad" data is the platform's documented, intentional discrepancy
   behaviour.
2. Decide deliberately, as the data owner, whether to re-run the affected
   datasets (resume/checkpoints skip completed ones) or to drop/recreate the
   affected `*_dev`/`*_uat` schema. This is a human decision precisely because
   data destruction must never be automated. **PROD data is never dropped
   without an explicit, recorded decision.**

### 5d. Emergency: a bad definition is live in PROD

1. The approval gate means a human accepted the deploy — that reviewer is the
   first responder.
2. Revert on `main` (5a). The prod deploy re-runs automatically after approval.
3. If the bundle itself is broken and deploys fail, `databricks bundle deploy
   -t prod` from a clean checkout of the last good commit is the manual
   equivalent (requires the same DATABRICKS_HOST/TOKEN credentials locally —
   never commit them).

---

## 6. End-to-end readiness checklist

Walk this list after any significant change, and once before relying on the
platform. Items marked **[repo]** are verified by the repository's own gates;
items marked **[you]** need action in GitHub/Databricks UIs.

### Source control & environments
* [ ] **[repo]** `develop`, `uat`, `main` exist; promotion is PR-only; no
      direct pushes to `uat`/`main` (enable branch protection to enforce).
* [ ] **[repo]** `config/dev|uat|prod.yaml` overlays: dev 10% / uat 25% /
      prod 100% volumes, `*_dev/_uat/_prod` storage names
      (`python scripts/validate_configs.py` → 8/8).
* [ ] **[repo]** PROD write-guard active (also asserted by pytest + CI).

### Quality gates
* [ ] **[repo]** CI green on all three branches: ruff, syntax check, config
      validation, 66 offline tests (`pytest tests` passes with no workspace).
* [ ] **[repo]** `pytest tests` passes locally after your latest change.

### Deployment
* [ ] **[you]** `DATABRICKS_HOST` + `DATABRICKS_TOKEN` secrets added
      (Environment-scoped preferred — see `security_guide.md`).
* [ ] **[you]** Required reviewers configured on the `prod` GitHub Environment.
* [ ] **[you]** First **Deploy DEV** run after adding secrets is green
      end-to-end (validates the full credential → deploy → verify round trip).
* [ ] **[repo]** `databricks bundle validate` succeeds for all three targets
      (CI/CD re-checks on every deploy; run locally with
      `databricks bundle validate -t dev|uat|prod`).
* [ ] **[repo]** Deploy DEV/PROD workflows never start runs; the only
      CD-initiated run anywhere is UAT's opt-in `run_validation_job=true`
      validation (manual dispatch only). PROD deploys are definition-only
      (asserted by tests + workflow review).

### Data
* [ ] **[you]** A DEV generation run completed at expected volumes (see
      `execution_guide.md`; audit table shows COMPLETED, notebooks 09/10 roll
      up cleanly).
* [ ] **[you]** UAT validated (25% run via Jobs UI or the opt-in validation
      workflow) before the first promotion to `main`.
* [ ] **[you]** PROD generation started manually, only when full-scale data is
      actually wanted (3,602,000 records at 100%).

### Security
* [ ] **[repo]** Secret scan clean:
      `git grep -nE 'dapi[0-9a-zA-Z]{16,}|dbc-[0-9a-f-]+\.cloud'` → no hits.
* [ ] **[you]** PAT rotation reminder set (~30 days) and stale tokens revoked
      (`security_guide.md` section 6).

---

## 7. Self-serve verification commands

```bash
# Offline quality gates (no workspace, no secrets)
ruff check .
python -m compileall -q common batch cdc api kafka_streaming notebooks
python scripts/validate_configs.py
python -m pytest tests

# Bundle (needs DATABRICKS_HOST/TOKEN in the environment)
databricks bundle validate -t dev
databricks bundle validate -t uat
databricks bundle validate -t prod

# Secret scan

git grep -nE 'dapi[0-9a-zA-Z]{16,}|dbc-[0-9a-f-]+\.cloud'
```

All of these run in seconds; make them a habit before every promotion PR.
