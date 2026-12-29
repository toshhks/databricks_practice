# GitFlow for this repository

## Branches

| Branch | Purpose |
| --- | --- |
| `main` | Stable line. No direct commits. Receives only pull requests from `dev`. |
| `dev` | Integration line. All feature work merges here first. |
| `feat/*`, `fix/*`, `chore/*`, `test/*`, `docs/*`, `refactor/*` | Short-lived branches cut from `dev` and merged back into `dev` by pull request. |

Default branch on GitHub is `main`.

## Why the first commit must land on `main`

If `dev` (or a feature branch) is created and pushed before `main` has a commit:

- Git has no real `main` ref, so a pull request into `main` cannot be opened.
- The first pushed branch becomes the GitHub default branch, which can leave `dev` as default instead of `main`.
- Creating `main` later with an orphan history forces unrelated-histories merges and a broken review flow.

Correct bootstrap order:

1. First commit on `main` (`README.md`, `.gitignore`).
2. Push `main` and set it as the repository default branch.
3. Create `dev` from `main`, add GitFlow documentation, open `dev` → `main`, merge.
4. Cut feature branches from `dev` only after that.

## Day-to-day flow

```text
main
  ^
  |  release PR (dev → main)
  |
  dev
  ^
  |  feature PR (feat/... → dev)
  |
  feat/my-change
```

1. `git checkout dev && git pull`
2. `git checkout -b feat/short-name`
3. Commit with Conventional Commits in English.
4. Push and open a pull request into `dev`.
5. Review and merge the pull request yourself.
6. After merge into `dev`, open a release pull request `dev` → `main` when the block is ready to publish.

The mentor reviews the finished program later. Mentor is not required as a repository collaborator or as a reviewer on every pull request during development.

## Conventional Commits

Format: `type: short description`

| Type | Meaning |
| --- | --- |
| `feat` | New feature |
| `fix` | Bug fix |
| `docs` | Documentation |
| `chore` | Maintenance |
| `test` | Tests |
| `refactor` | Refactor without behaviour change |

Examples:

```text
chore: initialize repository
docs: describe development workflow
feat: add unity catalog setup notebook
fix: restore bronze.drivers without phone column
```

## Language

All repository text is English: commits, README, docs, comments, SQL comments, and pull request titles and bodies.
