# Releasing reflow-ts

A version tag publishes the package from CI through npm trusted publishing. No npm
token exists, and nothing is installable until a maintainer approves it with 2FA.

## Before tagging

1. Set `version` in `package.json` and give it a `## X.Y.Z — YYYY-MM-DD` section in
   `CHANGELOG.md`.
2. Merge that to `main` through a pull request titled `release: X.Y.Z`, and wait
   for CI on `main` to pass.

## Tag

On the merge commit on `main`:

```sh
git tag vX.Y.Z
git push origin vX.Y.Z
```

`.github/workflows/release.yml` then:

- `build` checks the tag matches `package.json` and is on `main`, runs the checks,
  and packs the tarball;
- `publish` stages that tarball on npm with provenance, and runs nothing else;
- `github-release` creates the GitHub release with generated notes.

A prerelease version (`1.2.0-beta.0`) goes to the `next` dist-tag, never `latest`.

## Approve the staged version

```sh
npm stage list reflow-ts
npm stage download <id>    # inspect what will ship
npm stage approve <id>     # asks for 2FA
```

The **Staged Packages** tab on npmjs.com does the same.

## Check the release

```sh
npm view reflow-ts dist-tags versions --json
npm install reflow-ts@X.Y.Z && npm audit signatures    # in an empty project
```

Releases are immutable: once published, the tag and its files cannot change. Fix a
bad release with a new patch version.
