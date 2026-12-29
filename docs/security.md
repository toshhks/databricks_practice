# Security and governance

This module grants read access on `gold` to the `innowise` group and then revokes `SELECT`.

## Identities

| Object | Name |
| --- | --- |
| User | `innowise@innowise.com` |
| Group | `innowise` |

The notebook tries to create both identities with the workspace SDK. Databricks Free Edition has no account console, so the UI fallback is:

1. Click the username in the top bar → **Settings**.
2. Open **Identity and access**.
3. Next to **Users**, click **Manage** → **Add user** → **Add new**.
4. Enter `innowise@innowise.com` and add the user.
5. Next to **Groups**, click **Manage** → **Add Group** → **Add new**.
6. Create group `innowise` and add the user to it.

If the mailbox cannot confirm the invite, keep the group and continue with `GRANT` / `REVOKE` on `innowise`.

## Privileges

Read access:

```sql
GRANT USE CATALOG ON CATALOG lakehouse TO `innowise`;
GRANT USE SCHEMA ON SCHEMA lakehouse.gold TO `innowise`;
GRANT SELECT ON SCHEMA lakehouse.gold TO `innowise`;
```

Privilege removal:

```sql
REVOKE SELECT ON SCHEMA lakehouse.gold FROM `innowise`;
```

`USE CATALOG` and `USE SCHEMA` stay in place so the demo removes one specific privilege.

The notebook writes `SHOW GRANTS` snapshots to:

```text
/Volumes/lakehouse/raw_files/landing/reports/security_grants.json
```

## Run

1. In the Git folder, switch to `feat/security-governance` or to `dev` after the security pull request is merged.
2. Pull the latest commit.
3. If needed, create the user and group in workspace settings.
4. Open `notebooks/08_security_governance.py`.
5. Attach serverless compute.
6. Run all cells.

## Verify

```sql
SHOW GRANTS ON SCHEMA lakehouse.gold;
SHOW GRANTS ON CATALOG lakehouse;
```

Expected result:

- group `innowise` appears in the grant history of the notebook
- after `GRANT`, `innowise` has `SELECT` on `lakehouse.gold`
- after `REVOKE`, `SELECT` is gone
- `USE SCHEMA` can remain

## Next module

Generate a JSON workflow report with row counts and step results. See [docs/report.md](report.md).
