# Contributing

Thank you for wanting to help.

## The Contributor License Agreement

Repoplane is licensed under [Apache-2.0](LICENSE), and contributions are accepted under the
[Contributor License Agreement](CLA.md). On your first pull request the CLA Assistant bot asks you
to sign it: one click with your GitHub account, and it covers every later contribution. A pull
request is merged only once every author of its commits has signed.

You keep the copyright in your work. The agreement gives the maintainer the rights to keep the
project's licensing coherent, including offering Repoplane under other terms later, the way
Temporal does with its own CLA. If your employer has rights to what you write, make sure it allows
you to contribute (section 4).

## Before you open a pull request

- `make lint unit` passes. A change that touches a forge or a run also passes `make e2e`; the
  [Development](README.md#development) section explains the suites.
- Secrets are named, never written: no token in code, tests or fixtures.

## Releasing

A maintainer bumps `version` in `[workspace.package]` (`Cargo.toml`) in a pull request, merges it,
then tags that commit and pushes the tag:

```sh
git tag v0.2.0 && git push origin v0.2.0
```

The [Release](.github/workflows/release.yml) workflow refuses a tag that is not the workspace
version, builds the archives for Linux and macOS, pushes the images to ghcr.io and publishes the
GitHub release with `SHA256SUMS` and the quickstart `compose.yaml`. A tag with a `-`
(`v0.2.0-rc.1`) makes a pre-release and leaves the images' `latest` alone. Run by hand from the
Actions tab, or on a pull request that changes the release files, it builds everything and
publishes nothing.
