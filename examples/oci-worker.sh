#!/bin/bash
# Install on a reviewed private Linux image with a fresh spool per instance.
set -euo pipefail
metadata() {
    /usr/bin/curl --noproxy '*' --fail --silent --show-error --max-time 5 \
        -H 'Authorization: Bearer Oracle' "http://169.254.169.254/opc/v2/instance/$1"
}
node=$(metadata displayName)
instance=$(metadata id)
[[ $node =~ ^[a-z][a-z0-9-]{0,56}[a-z0-9]$ ]]
[[ $instance =~ ^ocid1\.instance\.oc[a-z0-9]+\.[a-z0-9-]+\.[a-z0-9]+$ ]]
# Verify site-specific mounts, devices and SSH host keys before starting.
exec "$HOME/.local/bin/ccq" worker "$node" --coordinator coordinator --instance-id "$instance" \
    --spool "$HOME/.local/state/cloudcluster/workers/$node" --systemd-scope
