#!/bin/bash
# Install on a reviewed private AMI. Each instance needs its own persistent spool.
set -euo pipefail
base=http://169.254.169.254/latest
fetch() {
    /usr/bin/curl -q --noproxy '*' --fail --silent --show-error --max-time 5 "$@"
}
token=$(fetch -X PUT -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' "$base/api/token")
metadata() {
    printf 'X-aws-ec2-metadata-token: %s\n' "$token" | fetch -H @- "$base/meta-data/$1"
}
node=$(metadata tags/instance/Name)
instance=$(metadata instance-id)
unset token
[[ $node =~ ^[a-z][a-z0-9-]{0,56}[a-z0-9]$ && $instance =~ ^i-([0-9a-f]{8}|[0-9a-f]{17})$ ]]
# Configure the private SSH alias and site-specific readiness checks in the AMI.
exec "$HOME/.local/bin/ccq" worker "$node" --coordinator coordinator --instance-id "$instance" \
    --spool "$HOME/.local/state/cloudcluster/workers/$node" --systemd-scope
