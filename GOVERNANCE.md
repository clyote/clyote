# Governance

Clyote is a personal open-source project. It has no company behind it, no foundation and no contributor licence agreement. The copyright is held personally by the author named in [NOTICE](NOTICE), and the code is under the [Apache License 2.0](LICENSE).

## Maintainers

The project has one maintainer: the author named in [NOTICE](NOTICE), who owns the `clyote` organisation and its repository. The maintainer reviews and merges every pull request, cuts every release and answers security reports ([SECURITY.md](SECURITY.md)). The role of a maintainer is the Maintain or Admin permission on the repository; GitHub shows who holds it.

## How decisions are made

- **Day to day:** the maintainer decides, in the open, on the issue or the pull request. A decision that changes a contract (the manifest format, the output columns and stored names, diagnostic codes, the command-line interface) is written down in the pull request and in the [changelog](CHANGELOG.md), and follows the compatibility rules in [CONTRIBUTING.md](CONTRIBUTING.md#pull-requests).
- **Larger decisions:** a design that is hard to reverse is recorded as a dated page under [docs/decisions](docs/decisions/) or [docs/architecture](docs/architecture/) after discussion in an issue.
- **Disagreement:** argue with evidence (a failing case, a measurement, a reference to the documentation). The maintainer has the last word, and says why.
- **Releases and `main`:** `main` changes only by pull request with squash merge, after the required hosted checks. A release is a version tag cut from `main` ([Release](docs/operations/release.md)).
- **Conduct:** the [Code of Conduct](CODE_OF_CONDUCT.md) applies, and the maintainer enforces it.

## How to become a maintainer

There is no fixed quota or timeline. A contributor who has sent several accepted changes, has reviewed other people's work well and shows they understand the contracts above may be invited to become a maintainer. Say in an issue that you would like to help with review; the maintainer decides and grants the permission. A maintainer who becomes inactive may be moved back to contributor by the maintainer, and may return at any time.

The Apache-2.0 licence lets anyone fork the project and continue it, if the maintainer can no longer run it.

## History

The first release under the name Clyote is `v0.2.0`. Earlier versions had another name and a separate repository, kept only as history. Clyote does not read data they wrote; [Upgrading](docs/operations/upgrading.md) says what happens when it meets some.

The history of this repository begins at the 0.1.3 release. Earlier history was kept private because it included internal planning notes and imported third-party connector manifests whose licences do not all allow redistribution. I directed and reviewed extensive work by AI coding agents and checked the results with the test suites, emulator runs and database runs listed in the [changelog](CHANGELOG.md).
