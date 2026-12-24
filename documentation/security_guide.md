# Security Guide

Authentication, credential storage, least privilege, and incident handling for
the E-Commerce Data Generation Platform's CI/CD pipelines (Phases 6-8).

> **Scope note:** this platform generates *synthetic* e-commerce data. There is
> no real customer data anywhere in the system, so the primary assets to protect
> are (1) the Databricks workspace itself, reached through a Personal Access
> Token, and (2) the repository's integrity. If the generated schemas ever hold
> anything sensitive, revisit this guide first.

---

## 1. Authentication model (Databricks Free Edition)

GitHub Actions needs a machine identity to talk to the Databricks workspace when
the CD workflows (Phase 7) run `databricks bundle validate` / `databricks bundle
deploy` and verify deployed job definitions.

On Databricks Free Edition there is exactly one option:

| Method | Available on Free Edition | Used here |
| --- | --- | --- |
| Personal Access Token (PAT) | Yes | **Yes** |
| OAuth machine-to-machine (service principal) | No (service principals are not provisionable) | No |

A PAT is **user-scoped**: it authenticates GitHub Actions as *you*, with every
permission your account has. That has two consequences:

1. **Least privilege starts with your account.** The token can only be as
   narrow as the account that owns it (see section 5).
2. **The token value is a password.** Treat it exactly like one: never paste it
   into a file, a notebook, a commit message, a log, or a chat.

---

## 2. Creating the Personal Access Token

1. In the Databricks workspace, open **Settings** (bottom-left) →
   **Developer** → **Access tokens** → **Manage** → **Generate new token**.
2. Give it a recognizable comment, e.g. `github-actions-cd-E-Commerce-Amazon`.
3. Set the shortest practical lifetime (30 days is a good default on Free
   Edition; rotation is covered in section 7).
4. Copy the generated `dapi...` value **immediately** - it is shown once.
5. Store it as described next. Never write it to disk.

---

## 3. Storing the credentials (GitHub Secrets)

The CD workflows read exactly two secrets:

| Secret | Value | Example shape |
| --- | --- | --- |
| `DATABRICKS_HOST` | Workspace URL | `https://dbc-xxxxxxxx-yyyy.cloud.databricks.com` |
| `DATABRICKS_TOKEN` | The PAT from section 2 | `dapi...` (secret) |

`DATABRICKS_HOST` is not strictly secret (it is in browser URLs), but keeping
both in Secrets gives one consistent mechanism and avoids leaking the exact
workspace instance.

### Repository secrets vs Environment secrets

The deploy workflows run inside GitHub **Environments** (`dev`, `uat`, `prod`), so
you have two placement options:

* **Repository secrets** (Settings → Secrets and variables → Actions → New
  repository secret): visible to *every* workflow in the repo, including the
  dev deploy. Simplest setup.
* **Environment secrets** (Settings → Environments → `dev`/`uat`/`prod` →
  Environment secrets): scoped to workflows that use that environment. This is
  the **recommended** placement - a token intended for deploys then cannot be
  read by a PR-triggered job that does not run in the environment.

Either way, the secret values are write-only in GitHub's UI: nobody can read
them back after saving - they can only be updated or deleted.

### Applying them (one-time setup)

1. Create the token (section 2).
2. Add `DATABRICKS_HOST` and `DATABRICKS_TOKEN` - repository-level, or to each
   of the three environments if you chose Environment secrets.
3. Push any commit to `develop` (or re-run the **Deploy DEV** workflow). The
   workflow's first action after the offline checks is a **credential guard**
   step: it fails fast with setup instructions if either secret is missing, so
   a misconfigured secret can never produce a confusing failure deep inside a
   deploy step.

---

## 4. What the repository already enforces

The platform was built so that security is structural, not procedural:

* **CI needs zero secrets.** `.github/workflows/ci.yml` runs ruff, syntax checks,
  offline config validation, and the 66-test pytest suite with no workspace
  access and no credentials of any kind.
* **CD needs exactly the two secrets above**, referenced only through
  `${{ secrets.* }}` expressions - never interpolated into commands that could
  echo them.
* **Fail-fast credential guard** in every deploy workflow (section 3).
* **Configuration contains no credentials by design** - `config/config.yaml`
  carries only operational settings; `common/config_loader.py` documents this
  contract, and nothing in the loader or overlays adds credentials.
* **PROD write-guard** (`config_loader._enforce_environment_isolation`): no code
  path can reach `*_prod` storage unless `environment="prod"` is passed
  explicitly - CI/CD cannot accidentally target production data even with a
  valid token.
* **Production deploys are definition-only.** `deploy-prod.yml` updates the job
  definition under a manual GitHub Environment approval and never starts a run;
  production data generation is always a human action.
* **Tests are offline and storage-free** - the Phase 8 suite touches no real
  tables, so a test run can never leak or mutate workspace data.

### House rules (for anyone adding to this repo)

1. Never commit credentials, tokens, hosts, or connection strings - not even
   "temporarily", not even in tests or notebooks.
2. Never `print()`/`echo`/log a secret; if you must debug auth, log only the
   host and the HTTP status.
3. New workflow steps that need workspace access must read the two secrets via
   `${{ secrets.* }}` in an `env:` block - not inline in `run:`.
4. Never widen the PROD write-guard or disable the credential guard to "make a
   deploy work"; fix the underlying problem instead.

---

## 5. Least privilege

Because a PAT inherits its owner's permissions, keep the owning account's
footprint as small as practical:

* **Preferred:** a dedicated CI Databricks account (separate login) that is
  granted only what deploys need - CAN USE on the workspace plus
  read/write on the project's schemas/volumes. Its PAT then cannot do more
  than deploy jobs.
* **Acceptable (single-owner Free Edition):** your personal PAT, with these
  mitigations:
  * Short lifetime + scheduled rotation (section 7).
  * Keep the number of tokens to exactly one per purpose; delete stale ones
    in Settings → Developer → Access tokens.
  * Be aware anything the deploy can do, anyone who steals the token can do -
    including writing to `ecommerce_source_*` schemas the account can reach.
    The PROD write-guard limits *programmatic* prod writes, but the token's
    owner permissions still apply to manual use.

---

## 6. Rotating and revoking credentials

**Rotate (recommended every ~30 days, or when anyone leaves the team):**

1. Generate a new PAT (section 2) - the old one keeps working meanwhile.
2. Update the `DATABRICKS_TOKEN` secret(s) in GitHub with the new value.
3. Re-run the **Deploy DEV** workflow to confirm the new credential works
   (it validates, deploys, and verifies the job definition - a full auth round
   trip without touching data).
4. Revoke the old token in Databricks (next paragraph). Done.

**Revoke:** Settings → Developer → Access tokens → **Revoke** next to the
stale token. Revocation is immediate; GitHub does not need to be told, but
delete the corresponding secret too so the guard step fails cleanly instead
of deploying with a dead credential.

---

## 7. If a token leaks

1. **Revoke immediately** in Databricks (section 6). A revoked token stops
   working at once - this is the single most important step.
2. Delete/rotate the GitHub secret value.
3. Check for damage: the token only authenticates to the workspace, so review
   the workspace job list, the `ecommerce_*` schemas, and the audit tables
   (`ecommerce_audit*`) for runs or writes you did not start.
4. Investigate the leak path (screenshot, CI log, forked repo?) and close it
   before issuing a replacement token.
5. Generate a fresh token and update the secret (section 6, rotation).

Because deploys are definition-only and CI is credential-free, the blast
radius of a leaked PAT is limited to what the token's owner can do - which is
why least privilege (section 5) matters.

---

## 8. Quick checklist

* [ ] PAT created with a clear comment and a short lifetime
* [ ] `DATABRICKS_HOST` + `DATABRICKS_TOKEN` stored as GitHub Secrets
      (Environment-scoped preferred)
* [ ] Credential guard passes on the next push to `develop` (first Deploy DEV
      run goes green end-to-end)
* [ ] Required reviewers configured on the `prod` GitHub Environment
* [ ] No credentials anywhere in the repo (scan: `git grep -nE 'dapi[0-9a-zA-Z]{16,}|dbc-[0-9a-f-]+\.cloud'`
      should return nothing)
* [ ] Rotation reminder set (calendar) for ~30 days
