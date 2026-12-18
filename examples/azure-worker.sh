#!/bin/bash
# Install under the worker account on a reviewed private Linux image.
set -euo pipefail
metadata() {
    /usr/bin/curl --noproxy '*' --fail --silent --show-error --max-time 5 \
        -H 'Metadata:true' "http://169.254.169.254/metadata/instance/compute/$1?api-version=2025-04-07&format=text"
}
node=$(metadata name)
instance=$(metadata vmId)
instance=${instance,,}
[[ $node =~ ^[a-z][a-z0-9-]*$ && $instance =~ ^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$ ]]
# Site checks should verify storage and devices before starting this service.
# Configure the SSH alias with a pinned host key and per-worker credentials.
exec "$HOME/.local/bin/ccq" worker "$node" --coordinator coordinator --instance-id "$instance" \
    --spool "$HOME/.local/state/cloudcluster/workers/$node" --systemd-scope
