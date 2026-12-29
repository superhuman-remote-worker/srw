---
title: Try SRW in one Docker container
description: Start a local SRW trial with K3s, HTTPS, a generated administrator and persistent storage, including a preloaded option.
---

# Try SRW in one Docker container

Use a **trusted Linux amd64 machine with rootful Docker** and a free port
8443. The container runs a real K3s node and the SRW Helm chart. It needs
privileged access to mount filesystems, start pods and enforce network
policies. Treat it as having control of the host. Use a disposable machine,
test data and trusted workloads. Keep the port bound to loopback.

## Host sizing

Both the connected and preloaded trials ran a chat and one light job on
**2 vCPU and 4 GiB RAM**. We recommend **2 vCPU and 6 GiB RAM** for more
headroom. The preloaded trial ran two light jobs at once on that size.
Reserve **25 GiB of free disk space** for either trial. Keep model
inference on another machine or budget for it separately.

| Trial on a dedicated Linux VM | Idle RAM | Peak RAM during jobs |
| --- | ---: | ---: |
| Connected, 2 vCPU, 4 GiB, one job | 2.90 GiB | 3.57 GiB |
| Preloaded, 2 vCPU, 4 GiB, one job | 3.03 GiB | 3.58 GiB |
| Preloaded, 2 vCPU, 6 GiB, two concurrent jobs | 3.04 GiB | 4.28 GiB |

All runs kept a chat workspace open after two messages. Each job wrote
a small file, read it back and delivered it through Git. A test endpoint
supplied the model responses. We sampled total memory minus Linux
`MemAvailable` every two seconds, including the OS, Docker and K3s.
The 4 GiB VMs had only about 250 MiB available at the busiest point.
Large repositories, builds and additional sessions can need much more.

Check free space on Docker's storage filesystem. After the jobs,
disk use including the OS was about
16 GiB for the connected trial and 18 GiB for the preloaded trial.
Leave additional space for the downloaded archive, growing workspaces
and data.

## Start the trial

Open the **Docker trial** section of the
[GitHub Release](https://github.com/superhuman-remote-worker/srw/releases).
For a connected host, replace `vX.Y.Z` with the release tag. To run the
exact image tested for that release, replace the entire image name with
the **Connected** reference, including its `@sha256:…` digest.
For an offline host, [transfer the preloaded image](#preload-images-for-offline-use).
If your variant is missing, [build it from the chart](#build-the-image)
on releases that include the small profile.

```bash
docker run -d --name srw --privileged --stop-timeout 60 \
  -p 127.0.0.1:8443:30443 \
  -v srw-data:/var/lib/rancher/k3s \
  ghcr.io/superhuman-remote-worker/srw-trial:vX.Y.Z
```

The first start downloads several gigabytes and initializes the databases,
identity service, Git and object storage. The connected image fetches the
minimal workspace and its network check in the background during setup.
If a download fails, Kubernetes retries when the workspace starts.
K3s can evict pods when free disk space drops below 3 GiB.

## First login

For either image, wait until Docker reports **healthy**.

```bash
docker ps --filter name=srw
docker logs srw 2>&1 | grep 'SRW trial'
```

Then read the generated password.

```bash
docker exec srw srw-password
```

Open <https://localhost:8443>, accept the self-signed certificate for this
address and sign in as **srwadmin** with that password. The hostname and
port are part of the identity provider's redirect URLs. The command reads the
original value even after you change it in Keycloak. Protect the volume
and access to Docker like administrator credentials.

## Connect a model

Choose one of these paths. A single tool-capable model can serve both
**chat** and **auxiliary**.

- In **Settings → Administration → Subscriptions**, connect a supported
  account and import a model. Check both defaults under **Models**.
- Under **Models**, add a provider key such as OpenRouter, or register an
  OpenAI-compatible endpoint, add a model to the catalog and check the
  defaults. See [Add models](getting-started.md#1-add-models).
- To seed OpenRouter during the initial installation, put only the key
  in a private file, then add this option before the image name in
  `docker run`. The directory and file must already exist.

  ```bash
  --mount type=bind,src="$HOME/.config/srw/openrouter",dst=/run/secrets/openrouter,readonly
  ```

  The installer copies the key into a dedicated Kubernetes Secret and
  seeds GPT-5.4 mini for both roles. The key stays in the volume. Editing
  the file later does not rotate it. Manage provider changes in Cockpit.
  Use an appropriate SELinux label on enforcing hosts.

To start, type in **New chat** and send a message. The first request
can take longer while the workspace starts. Hosted inference may incur
charges. [Models](models.md) covers optional vector search, memory and
experts that require memory.

The [small profile](../helm/profiles/small.yaml) keeps one chat executor,
starts without warm agent pods and allows up to three agents. Idle agents
can remain after work. The default workspace is the minimal container.
The trial includes Git and S3-compatible storage, with no external cloud
folder or VM setup. The [Helm guide](../helm/README.md) also explains how
to use this profile on a K3s cluster you manage.

## Stop, upgrade or reset

```bash
docker stop srw
docker start srw
```

The named volume contains the cluster database, credentials, node identity,
persistent volumes and workspaces. For an upgrade, stop the container,
back up the **entire stopped volume** and retain the old image. Remove the
stopped container with `docker rm -v srw` and repeat the run command with
the new image and **the same named volume**. The `-v` flag here removes
Docker's anonymous volumes and preserves `srw-data`. Only one instance can
use the volume at a time. If a migration fails, restore the pre-upgrade
backup to a fresh volume and use the old image. Reinstalling over partially
migrated data can lose work.

For a new trial, stop and remove the container and give the next run a
different volume name. Delete the old volume with `docker volume rm srw-data`
only when you intend to permanently erase everything in it.

## Build the image

Use a versioned chart package that includes `profiles/small.yaml` and
the corresponding SRW component images. The development chart in a fresh
clone uses placeholder tags. The builder rejects those. The build host
needs Python 3.11+, PyYAML, Helm and Docker (or `--engine podman` to build).
Use the matching source checkout for these commands.

```bash
version=X.Y.Z
helm pull oci://ghcr.io/superhuman-remote-worker/charts/superhuman-remote-worker \
  --version "$version"
python3 scripts/build-trial.py "superhuman-remote-worker-$version.tgz" \
  --tag "srw-trial:v$version"
```

Use that local tag in the run command. The builder uses a temporary
directory for the chart, scripts, notices and image inventory. See
[trial publication](versioning.md#trial-image-publication) for how
maintainers test and publish the two variants.

For a development build, set `version` to the chart version from the
`develop` workflow. If the run only packaged the chart for testing,
[download the chart artifact](development.md#docker-trial) and skip
`helm pull`.

```bash
helm pull oci://ghcr.io/superhuman-remote-worker/charts/srw-dev --version "$version"
python3 scripts/build-trial.py "srw-dev-$version.tgz" --tag "srw-trial:dev-$version"
```

## Preload images for offline use

On a connected Linux amd64 machine, choose **one** of these sources.
If the release lists an **Offline** image, pull it and give it a local tag.
Set `version` without the leading `v`. To pin the download, replace the
value of `image` with the full **Offline** reference from the release,
including its digest.

```bash
version=X.Y.Z
image="ghcr.io/superhuman-remote-worker/srw-trial:offline-v$version"
docker pull "$image" &&
  id=$(docker image inspect --format '{{.Id}}' "$image") &&
  docker tag "$id" "srw-trial:offline-$version"
```

Alternatively, start with the [matching release package](#build-the-image)
and build the bundle with `skopeo` and `curl`. Allow several GiB in the
temporary directory or point `TMPDIR` at a larger disk.

```bash
python3 scripts/build-trial.py "superhuman-remote-worker-$version.tgz" \
  --preloaded --tag "srw-trial:offline-$version"
```

Save the local tag and compute a checksum on the connected machine.

```bash
docker save -o srw-trial.tar "srw-trial:offline-$version" &&
  sha256sum srw-trial.tar > srw-trial.tar.sha256
```

Transfer both files to the offline host. Set the same version there,
verify the archive and start the trial using only the local image.

```bash
version=X.Y.Z
sha256sum -c srw-trial.tar.sha256 &&
  docker load -i srw-trial.tar &&
  docker run -d --name srw --pull=never --privileged --stop-timeout 60 \
    -p 127.0.0.1:8443:30443 \
    -v srw-data:/var/lib/rancher/k3s \
    "srw-trial:offline-$version"
```

Continue with [first login](#first-login). The preloaded image imports
the matching K3s air-gap bundle, chart workloads and default on-demand
images before starting pods. The runtime image list is available via
`docker exec srw cat /opt/srw/images.txt`.
For the K3s base, air-gap checksum and bundled manifest digests, run
`docker exec srw cat /opt/srw/distribution/inventory.txt`. The licence
notices and the source archives of the K3s base are in
`/opt/srw/distribution/k3s/`.
The bundled registry configuration disables external fallback. Custom
images and other workspace templates require separate preparation.

No model weights are bundled. On an isolated network, configure a local
endpoint reachable **from the pods**. An endpoint at `localhost` inside
a pod points back at that pod. Subscriptions, hosted models, web searches
and external connectors still need their respective services. Keep the
bundle local and review [third-party notices](../THIRD_PARTY_LICENSES.md)
before redistribution.

## Troubleshooting

```bash
docker exec srw kubectl get pods -A
docker exec srw kubectl -n kube-system logs job/helm-install-srw
docker exec srw kubectl -n srw get events --sort-by=.lastTimestamp
docker exec srw kubectl describe node srw-trial
```

Allow several minutes for identity setup, including after restarts.
Check disk and memory pressure, registry reachability for the thin image
and the status of the Helm install job. A failed install stops the rollout
to protect the existing data. The health check covers HTTPS, Cockpit,
the API and the login realm. Model readiness is reported separately in
Cockpit after login.

## Verify a local build

The repository includes a disposable test for Linux with rootful Docker,
Python 3 and the Cockpit Playwright dependencies. It runs the supplied image
with privileged access, starts a local deterministic provider, signs in with
Chromium, checks two chat turns, and reads two concurrent job deliveries
from Gitea by commit. It also checks identity and content after a restart
and container replacement. The test removes its own container and volume.

Run from the root of a trusted checkout. The connected test needs a free
port 8443. The offline test uses an internal Docker bridge without an
external route. Chromium reaches the node directly on the bridge.

CI uses the hosted runner's Google Chrome with the same Playwright client.
To use an existing Chrome installation locally, set
`TRIAL_BROWSER_CHANNEL=chrome` and skip `npx playwright install chromium`.

```bash
(cd cockpit && npm ci && npx playwright install chromium)
tests/e2e/trial/smoke.sh "srw-trial:v$version"
tests/e2e/trial/smoke.sh "srw-trial:offline-$version" --offline
```
