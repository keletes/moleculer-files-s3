# @keletes/moleculer-files-s3

`@keletes/moleculer-files-s3`: S3 storage driver for [`@keletes/moleculer-files`](https://github.com/keletes/moleculer-files), on the MinIO JS client (v8, works with any S3-compatible endpoint). Design and usage are in `README.md`.

## Shape of this repo (like `@keletes/moleculer-db-adapter-mongo`)

- **Published to GitHub Packages** as `@keletes/moleculer-files-s3` (registry `https://npm.pkg.github.com`, `.npmrc` maps the `@keletes` scope). Consumers: `"@keletes/moleculer-files-s3": "^X.Y.Z"` plus a token with `read:packages`. CI installs authenticate with the org secret `PACKAGES_READ_TOKEN`.
- **`dist/` is not tracked.** The release builds it (`@semantic-release/exec` runs `yarn build`) and publishes it in the package; `package.json` `version` stays `0.0.0-development`. Do NOT commit `dist/`.
- `yarn.lock` is committed (CI installs with `--frozen-lockfile`).
- `moleculer` and `@keletes/moleculer-files` are peer dependencies; `@keletes/moleculer-files` is also a devDependency (`^0.3.0`, from GitHub Packages), bump it when the base releases something the driver needs.
- **DRY:** reuse or extend an existing helper, component or pattern of this repo before writing a new block; extract a shared one rather than copying a block a second time; when deduplicating a delicate path, write tests that pin its current behaviour first. Every behaviour change ships with tests that would fail without it.

## Commands

```
yarn verify   # typecheck + lint
yarn test     # jest against an in-process fake S3 (test/fake-s3.ts); no containers, no network
yarn build    # tsc -> dist/
```

CI (`verify.yml`): `verify` (typecheck, lint, build, audit) and `test` are the required checks on `main`.

## Gotchas

- **Tests use `test/fake-s3.ts`**, a small HTTP server speaking just the S3 calls the MinIO client makes (bucket exists/create/location, object put/get/head/delete, multi-object delete, listing v1/v2 with pagination, multipart upload incl. list/abort). It checks the access key in the SigV4 `Authorization` header but not the signature. If a MinIO client upgrade starts calling something else, extend the fake rather than mocking the client.
- Moleculer copies the adapter instance when it merges the service schema: in tests use `service.adapter`, not the instance you passed in.
- `require("@keletes/moleculer-files-s3")` returns the class itself (`export =`), as before the TypeScript rewrite: consumers that load it with `require` get the class.
- `save` goes through `stream.pipeline` into the upload because the MinIO client ignores errors of the source stream (the upload would hang); on failure the incomplete multipart upload is removed.
- `removeMany` hands the keys to the client's `removeObjects`, which already splits them into `DeleteObjects` requests of 1000 (S3's limit) and returns only the `<Error>` entries (quiet mode) as `{ Code, Message, Key }`, although its typings say `{ Error }`. `NoSuchKey` entries are ignored; the rest reject, listing the keys. The fake pages listings (`pageSize`) and fails keys on demand (`deleteErrors`).
- Structured user metadata: `save` stores object/array values as ASCII-only JSON (non-ASCII as `\uXXXX`) and lists their lowercase keys in the reserved `json-keys` entry; `stat` decodes only the listed keys, so a string that merely looks like JSON stays a string (a prefix on the value would be ambiguous with real strings). Over S3's 2 KB metadata limit the largest JSON values are dropped with a logger warning, never failing the upload. The fake stores the headers as sent, so tests read them from `fake.buckets`.
- The bucket is the service's `collection`. Objects are addressed by key (`meta.id`, else `meta.filename`, else a UUID); there is no versioning.

## Releases: trunk-based, Conventional Commits

**Every PR title must follow [Conventional Commits](https://www.conventionalcommits.org/)** (`.github/workflows/pr-title.yml`). Squash-merge uses the PR title as the `main` commit message, which `tag.yml` feeds to `semantic-release`:

| Prefix | Effect |
|---|---|
| `fix:` | patch |
| `feat:` | minor |
| `feat!:` or `BREAKING CHANGE:` footer | major |
| `chore:`, `docs:`, `style:`, `refactor:`, `perf:`, `test:`, `ci:`, `build:` | no release |

On a release, semantic-release builds `dist/`, tags `vX.Y.Z`, publishes a GitHub Release and publishes the package to GitHub Packages. No release commit is pushed back. **Never bump the version or push a `v*` tag by hand.**

`tag.yml` creates the tag/release with the GitHub App token (org secrets `DEPLOY_APP_ID`, `DEPLOY_APP_PRIVATE_KEY`) and publishes with the workflow `GITHUB_TOKEN` (`packages: write`). Node 22 is required for `yarn install`.

Dependabot is security-only (`open-pull-requests-limit: 0`), grouped into one PR per ecosystem (minor+patch; majors separate), titles `fix(deps)`/`chore(deps)` (`.github/dependabot.yml`).

## Branching: check merge status first

*Always* check whether the current branch has already been merged into `main` before starting work: `git fetch origin`, `git branch -r --merged origin/main`, `git cherry origin/main`, and (squash merges) `gh pr list --head <branch> --state merged`. If merged, branch from an up-to-date `origin/main`. Every change goes through a feature branch and PR; `main` is protected. After a PR merges, check `main` out and fast-forward it before starting anything else.
