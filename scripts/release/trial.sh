#!/usr/bin/env bash
# Called from the repository root. Only "test" runs the privileged workload.
set -euo pipefail

command=${1:?expected test, export, load or push}
variant=${2:?expected connected or offline}
image=${3:?expected versioned trial image}
chart=${4:?expected stamped chart package}
out=${5:?expected artifact directory}
case "$variant" in
    connected) options=() ;;
    offline) options=(--offline) ;;
    *) echo "Unknown trial variant: $variant" >&2; exit 2 ;;
esac
image_id() {
    docker image inspect --format '{{.Id}}' "$image"
}
verify_tested_image() {
    local expected actual
    expected=$(cat "$out/image.id")
    actual=$(image_id)
    if [[ -z $actual || $actual != "$expected" ]]; then
        echo "Image ID differs from the tested $variant image" >&2
        exit 1
    fi
    if [[ $(sha256sum < "$chart") != "$(cat "$out/chart.sha256")" ]]; then
        echo "Chart differs from the tested $variant chart" >&2
        exit 1
    fi
}
case "$command" in
    test)
        mkdir -p "$out"
        rm -f "$out/image.id"
        test "$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$image")" = linux/amd64
        tested=$(image_id)
        sha256sum < "$chart" > "$out/chart.sha256"
        docker run --pull=never --rm --entrypoint /bin/sh "$image" -ec '
            test -x /bin/srw-password
            test -s /opt/srw/distribution/NOTICE
            test -s /opt/srw/distribution/k3s/NOTICES.txt
            # The GPL and LGPL ask for the source next to the binaries.
            cd /opt/srw/distribution/k3s/sources
            while read -r sum name _; do
                case "$sum" in "#"*) ;; *) echo "$sum  $name" ;; esac
            done < ../sources.txt | sha256sum -c - >&2
            if test "$1" = offline; then
                test -s /opt/srw/images/k3s-airgap-images-amd64.tar.zst
            else
                test ! -e /opt/srw/images/k3s-airgap-images-amd64.tar.zst
            fi
            cat /opt/srw/chart.tgz
        ' sh "$variant" | cmp - "$chart"
        docker run --pull=never --rm --entrypoint /bin/cat "$image" \
            /opt/srw/distribution/inventory.txt | tee "$out/inventory.txt"
        tests/e2e/trial/smoke.sh "$image" "${options[@]}"
        echo "$tested" > "$out/image.id"
        verify_tested_image
        ;;
    export)
        verify_tested_image
        docker save "$image" | zstd -q -T2 -1 -o "$out/image.tar.zst"
        (cd "$out" && sha256sum image.tar.zst > checksum)
        ;;
    load)
        (cd "$out" && sha256sum --check --strict checksum)
        zstd -dc "$out/image.tar.zst" | docker load
        verify_tested_image
        ;;
    push)
        verify_tested_image
        docker push "$image"
        digest=$(docker buildx imagetools inspect "$image" --format '{{.Manifest.Digest}}')
        [[ $digest =~ ^sha256:[a-f0-9]{64}$ ]]
        pin="${image%:*}@$digest"
        if ! docker image inspect --format '{{range .RepoDigests}}{{println .}}{{end}}' "$image" | grep -Fx "$pin"; then
            echo "Registry digest differs from the pushed $variant image" >&2
            exit 1
        fi
        # A first push can create a private package. Changing its visibility
        # belongs to the package owner, and affects both trial variants.
        anonymous=$(mktemp -d)
        trap 'rm -rf -- "$anonymous"' EXIT
        if ! docker --config "$anonymous" buildx imagetools inspect "$pin" --raw >/dev/null; then
            echo "::warning::Anonymous access to $pin failed. Check srw-trial package visibility."
        fi
        echo "pin=$image@$digest" >> "$GITHUB_OUTPUT"
        # shellcheck disable=SC2016 # Literal Markdown code spans.
        printf -- '- %s: `%s` (digest `%s`)\n' "$variant" "$image" "$digest" >> "$GITHUB_STEP_SUMMARY"
        ;;
    *) echo "Unknown trial operation: $command" >&2; exit 2 ;;
esac
