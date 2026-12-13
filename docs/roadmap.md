---
title: Roadmap
description: Where the work on SRW is heading - what comes next, what comes later and what is only an idea. It gives directions, not dates.
---

# Roadmap

SRW is in public beta and releases often: every merge to `main` is a release
(see [Versioning and upgrades](versioning.md)). This page says where the work
is heading. It gives no dates, and the order can change. What has already
shipped is in the
[release notes](https://github.com/superhuman-remote-worker/srw/releases).

## Next

The work that comes first. Some of it is still being designed.

- **A small install profile.** SRW starts on one modest machine, and the
  documentation states measured resource figures for it.
- **One chat model is enough to start.** Today SRW needs a chat model, an
  embedding model and a rerank model before it does any work. The embedding
  and rerank models become optional, with memory and knowledge search off
  until they are set, so a single chat model is enough for a first reply.
- **A trial image.** One `docker run` starts SRW for two or three agents, to
  try it without setting up a cluster first.
- **PDFs in the Canvas.** An agent can show a PDF in the Canvas, and a session
  can fetch a PDF that a job produced.
- **Idle release of workspaces.** Since v0.6 an idle container workspace can be
  saved to object storage, released and restored on demand
  ([chart guide](../helm/README.md#idle-release-for-container-workspaces-preview)).
  It is a preview and off by default. It is being tested on real
  installations before it is recommended.

## Later

Work that is wanted and not started.

- **A systematic literature review expert.** One long job carries out a review
  from an agreed protocol and records every search, record and extracted
  value, so the review can be checked afterwards.
- **Resume from the job-end snapshot.** Resuming a failed or cancelled job
  restores the workspace the job ended with, in place of a new one from Git.
- **arm64 images.** So that SRW runs on Apple Silicon laptops and arm64
  servers. The `srw` command-line client already ships for arm64.
- **Hardening the separation between users and projects.** SRW is
  single-tenant today, and the separation between users and projects on one
  deployment is not yet a hardened security boundary (see the
  [security model](security-model.md)).

## Ideas

Not decided. They are listed so that you can say whether they matter to you.

- **Cloud folders on the user's own account.** Project folders and outboxes
  live in each user's own cloud space. That would also let other cloud
  storage providers fit.
- **More than one API key per provider.** For example a key per model, or a
  second key to fall back on.

## Have a say

Open an [issue](https://github.com/superhuman-remote-worker/srw/issues) for a
concrete proposal. Say what you are trying to do; that helps more than the
name of a feature.
