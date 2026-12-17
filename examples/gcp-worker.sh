#!/bin/bash
# For a reviewed worker image. Preserve the unique local spool across reboots.
set -euo pipefail
metadata() {
    /usr/bin/curl --noproxy '*' --fail --silent --show-error --max-time 5 \
        -H 'Metadata-Flavor: Google' "http://metadata.google.internal/computeMetadata/v1/instance/$1"
}
node=$(metadata name)
instance=$(metadata id)
[[ $node =~ ^[a-z][a-z0-9-]*$ && $instance =~ ^[1-9][0-9]*$ ]]
# Site-owned checks must verify the expected mount, free space and devices.
# Edit the SSH alias to match the image's verified, private coordinator route.
exec "$HOME/.local/bin/ccq" worker "$node" --coordinator coordinator --instance-id "$instance" \
    --spool "$HOME/.local/state/cloudcluster/workers/$node" --systemd-scope
