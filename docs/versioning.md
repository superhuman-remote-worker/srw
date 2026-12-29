---
title: Versioning and upgrades
description: What an SRW version number tells an operator, how to pin a release, how to upgrade safely, and how maintainers cut a release.
---

# Versioning and upgrades

SRW ships as one Helm chart. The chart version, its `appVersion`, the git tag,
the GitHub Release and the `vX.Y.Z` tag on every component image all carry the
same number. This page explains what that number tells you before you
upgrade.

## What the version tells you

- **`v0.0.x`** is the alpha history: internal deploy cuts, with no release
  notes.
- **`v0.1.0`** is the first public release. From 0.1 until 1.0, SRW is in
  public beta. The release title and the README badge say so. The version
  string never does: it carries no `-beta` or `-rc` suffix, because Helm,
  Fleet and Renovate hide pre-release versions by default.

Before 1.0, the version follows two rules:

| Change | Example | What you do |
|---|---|---|
| **MINOR** (`0.1.4` → `0.2.0`) | The release contains at least one change that needs operator action: a values key renamed or removed, a new required Secret key, a database migration that cannot run during a rolling update, an API removed, or a visible default changed. | Read the release notes' **Operator action required** section and do what it says before you upgrade. |
| **PATCH** (`0.1.3` → `0.1.4`) | Everything else, **features included**. | Run `helm upgrade` with your existing values. |

Every merge to `main` is a release, so releases are frequent and most of them
are patches.

### Release names

From 0.6.0 on, the title of a release also carries a name of two words, such
as `v0.6.1 “staid Damales”`. Both words are drawn at random from a full
English dictionary: an adjective for each release, and a noun that is drawn
once for a minor line (`0.6`, `0.7`, later `1.0`, `1.1`) and stays for its
patch releases. A noun is used only once within a major version; a later
major version may draw it again. Before 1.0 a new noun therefore means "read
the notes first", and the same noun with a new adjective is a drop-in
upgrade.

Nobody chooses the words and nothing is filtered, so a name can be odd,
obscure or rude. It says nothing about the release. The name is only in the
title: the version, the tag, the chart and the images never carry it, and
nothing reads it.

## Pinning a version

The chart is `oci://ghcr.io/superhuman-remote-worker/charts/superhuman-remote-worker`.
`helm install` or `helm upgrade` without `--version` installs the newest
release. Always pass a version:

- **Exact pin**: `--version 0.1.3`. Recommended for production. You upgrade
  when you decide to.
- **Patch range**: `--version "~0.1.0"` means `>= 0.1.0, < 0.2.0`. You get
  every drop-in release of the 0.1 line, and never one that needs operator
  action. Helm resolves the range against the registry itself, and a Fleet
  `helm.version` accepts the same constraint.

The release chart pins every component image to the release commit's
`sha-<commit>` tag, so a given chart version always runs the same images.
The images' `latest` tags move with every release. Do not deploy them in
production.

A chart installed from a git checkout (`helm install srw ./helm`) is not a
release. It carries the placeholder version `0.0.0-local`, and its image
defaults are the moving `latest` tags. Pin `image.*.tag` and
`vmController.defaultVmImage` yourself, or install the published chart.

## Two charts: release and dev

| Chart | Published | Version | Use it for |
|---|---|---|---|
| `charts/superhuman-remote-worker` | on every merge to `main` | `X.Y.Z` under the rules on this page, with a GitHub Release and notes | Production and evaluation |
| `charts/srw-dev` | on pushes to `develop` | `0.0.<CI run number>`, with the commit SHA as `appVersion` | The maintainers' dev cluster |

`srw-dev` is **not for production**. Its `0.0.N` numbers are CI run numbers.
They are not comparable with release versions and come with no upgrade
promise. Do not move an installation between the two charts: database
migrations only run forward, and a dev chart is usually ahead of the newest
release.

## Before you upgrade

1. Read the GitHub Release of **every** version between yours and the
   target. Each one lists only its own changes, so an operator action can
   hide in a release you are skipping. Check its **Operator action required**
   section first.
2. Back up the databases before a MINOR upgrade. There are no down
   migrations, so you cannot roll back past a release that changed the
   schema. Fix forward instead.
3. Upgrade through each minor line in turn (`0.1.x` → `0.2.x` → `0.3.x`). You
   can skip patch releases within a line. Nothing tests a skip across minor
   lines yet.
4. Upgrade:

   ```bash
   helm upgrade srw oci://ghcr.io/superhuman-remote-worker/charts/superhuman-remote-worker \
     --version <new-version> -n srw -f my-values.yaml
   ```

   The [chart guide](../helm/README.md#upgrade) covers upgrade details and
   one-time cutovers.

## The srw command-line client

[`srw`](cli.md) is released with the platform, under the same version. Use
the `srw` of your installation's MINOR line: `srw version` shows both
versions and warns when they differ.

Before 1.0 the client makes the same promise as the platform and no more. A
command or flag that is removed or renamed counts as a change that needs
operator action, so it makes the release a MINOR and appears in the release
notes. Scripts may rely on the exit codes, on `-o json` and `-o name`, and on
the shape of an error. Tables and other text output are for people and can
change in any release.

## What 1.0 will mean

Version 1.0 will come with a written stability promise, which does not exist
yet:

- The values schema stays compatible across all 1.x releases.
- A deprecated value or API keeps working for at least one minor release
  before it is removed.
- CI tests the upgrade from the previous release to the new one for every
  release.
- A stated support window for older minor lines.

From 1.0 on, SRW uses ordinary SemVer: operator action bumps the MAJOR
version, a new feature the MINOR, and anything else the PATCH.

## For maintainers

### How a release is cut

Merging `develop` into `main` is a release. `main.yml` runs every gate and
then:

1. computes the version with `scripts/release/next_version.py`,
2. renders the release notes with `scripts/release/release_notes.py`,
3. builds and pushes the component images (`sha-<commit>`, `latest`, `vX.Y.Z`),
4. verifies those images and packages the chart once,
5. builds and tests both [trial images](#trial-image-publication) and publishes
   the variants enabled for distribution,
6. publishes that same chart,
7. pushes the annotated tag `vX.Y.Z` with the message `Release vX.Y.Z`, and
8. creates the GitHub Release, marked as latest.

The script takes the last release to be the highest `vX.Y.Z` tag the
workflow wrote. It ignores pre-release tags such as `v0.2.0-rc.1`. If the
commits since that release include an operator-action commit, the release is
a MINOR. Otherwise it is a PATCH. On the `develop` → `main` pull request, the
**Release preview** job shows the version and notes that the merge would
release. A notes or version problem fails that job before the merge.

To choose the version yourself, give a plain `X.Y.Z` greater than the last
release, in one of two ways:

- **In the pull request**: add a commit whose message ends with a
  `Release-As: 0.2.0` footer line. The newest such footer in the range wins.
  This takes a single pipeline run, and the notes cover everything since the
  last release.
- **After the fact, or in an emergency**: open Actions → `main` → Run
  workflow, choose the `main` branch, and set `release_as`. This runs the
  full pipeline on the current `main` head and takes precedence over any
  footer. A dispatch on any other branch is a validation run and releases
  nothing.

The release run draws the release's name (`--draw-name` of
`scripts/release/next_version.py`). The dice are commit hashes: the adjective
comes from the commit that is released, and the noun from the commit of the
line's first release. A line that draws a noun which an earlier line of the
same major version holds draws again; the earlier lines' nouns are drawn again
from their tags each time, in order. A re-run therefore gives the same name,
and nothing is stored. The preview on the pull request shows no name, because
the commit that will be released does not exist before the merge. There is no
way to choose a name or to refuse one. The dictionary is Moby Part-of-Speech
II (public domain), kept as published in `scripts/release/mobypos.txt.gz`:
50,187 adjectives and 111,302 nouns, with only the entries that contain a
space left out. If the dictionary cannot be read, the release goes out without
a name and the run logs a warning.

Never push a `v*` tag by hand. A hand-pushed tag has no chart and no GitHub
Release, and counting from it would skip a version, so the next release run
refuses to start until you delete it with `git push --delete origin vX.Y.Z`.

If a run fails after the tag push, re-run the failed jobs. `github-release` is
a separate job, and it leaves an existing GitHub Release alone.

### Trial image publication

On a release run, two fresh Linux amd64 runners build the
[Docker trial](trial.md) from the same verified Helm package. Neither
runner has registry write access. Both tests must pass before the workflow
can publish any trial image, the chart or the git tag. Component images
already exist at this point because the trial needs to pull them.

Pushes to `develop` that change trial packaging, the small profile, the
test fixture or the CI setup exercise both variants with the stamped
`srw-dev` package. These checks publish no trial images. A change to the
trial scripts alone packages the chart for testing without pushing it to
the registry. Pull requests run repository checks without privileged
trial containers.

Each test checks the embedded chart, signs in through Chromium, chats with
a deterministic model endpoint and verifies two concurrent jobs through Git.
It checks the login, chat, files, secrets and persistent volumes again after
a restart and container replacement. The offline test uses an internal
Docker network with no external route and checks every preloaded workload.

Publication is independent for each variant. The connected image carries the
notices and the source archives of its K3s base. The offline image also
redistributes complete workload images, whose notices and sources need their
own review before it is published. Review the
[bundled software](../THIRD_PARTY_LICENSES.md#trial-image) and the corresponding
`trial-inventory-connected` or `trial-inventory-offline` Actions artifact.
Set the appropriate [repository Actions variable](https://docs.github.com/en/actions/how-tos/write-workflows/choose-what-workflows-do/use-variables#creating-configuration-variables-for-a-repository)
to `true` for approved variants before starting the release. In GitHub,
open **Settings → Secrets and variables → Actions → Variables**.

| Variable | Published tag under `ghcr.io/superhuman-remote-worker/srw-trial` |
|---|---|
| `PUBLISH_TRIAL_IMAGE` | `vX.Y.Z` |
| `PUBLISH_TRIAL_OFFLINE_IMAGE` | `offline-vX.Y.Z` |

With a variable unset, CI still builds and tests that variant. Only its
inventory is uploaded. To suspend publication while reviewing changes to
bundled software, remove the corresponding variable before the next run.
If a test fails, [reproduce it with the chart from that run](development.md#docker-trial).

A separate publisher checks the archive checksums, Docker image IDs and
chart checksum before pushing. It verifies the registry digests. The
GitHub Release lists only the published variants under **Docker trial**,
each with a full `tag@sha256:…` reference. If neither variant was published,
the section is omitted.

For a failed upload, rerun failed jobs while the image artifacts are available
(three days). If they expire before tagging, rerun the full workflow.

#### Verify the first publication

The publisher warns if it cannot read the manifest anonymously. This
warning does not fail the release. GHCR
[defaults new packages to private](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry#pushing-container-images).
On first publication, [set the package visibility](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility)
of `srw-trial` to public for anonymous pulls. Both tags share the same
package visibility. On a machine without GHCR credentials, run
`docker pull` with each full reference from the release notes. Follow the
[startup](trial.md#start-the-trial) or
[offline transfer](trial.md#preload-images-for-offline-use) instructions
to try the published image.

### Marking operator-action commits

Mark every commit that needs operator action on upgrade. Put `!` after the
type or scope:

```text
feat(helm)!: rename vmController.defaultVmImage to vm.image
```

Or add a `BREAKING CHANGE:` footer, written as the instruction to the
operator. The footer text is copied into the release notes:

```text
fix(db): make migration 0400 non-rolling

BREAKING CHANGE: stop the orchestrator before upgrading; the chart guide
lists the steps.
```

If you are not sure whether a change needs operator action, mark it. A
needless MINOR costs much less than a broken upgrade.

The notes list operator actions first. Then come **Features** (`feat`) and
**Fixes** (`fix`, `perf`, `revert`). Commits of type `test`, `style`,
`chore`, `ci`, `docs`, `refactor` and `build`, unprefixed commits and merges
are counted and linked through the full changelog, not listed.

### Highlights

Hand-written highlights for a release go in `docs/release-notes/vX.Y.Z.md`
on `develop`, before the merge. Like every page under `docs/`, the file
starts with `title` and `description` frontmatter and one `#` title. The
notes script drops both and puts the rest at the top of the GitHub Release
as written. That text is published outside the docs site, so use absolute
links.
