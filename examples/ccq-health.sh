#!/bin/bash
# Read-only Debian or Ubuntu example. The administrator must supply the site check.
set -euo pipefail
if [[ $# -ne 0 || ${CCQ_MAINTENANCE_ACTION:-} != health || ! ${CCQ_MAINTENANCE_TICKET:-} =~ ^[1-9][0-9]*$ ]]; then
    printf 'Expected a CloudCluster health request and a positive ticket ID.\n' >&2
    exit 64
fi

# Set an absolute mount point here if the host requires a separate volume.
expected_mount=''
site_check=/usr/local/libexec/ccq-site-health

if [[ -e /run/reboot-required || -L /run/reboot-required ]]; then
    printf 'A reboot is still required.\n' >&2
    exit 1
fi
audit=$(/usr/bin/dpkg --audit 2>&1) || exit 1
if [[ -n $audit ]]; then
    printf 'The package audit reported unresolved issues.\n' >&2
    exit 1
fi
if [[ -n $expected_mount ]]; then
    [[ $expected_mount == /* ]] || exit 1
    /usr/bin/mountpoint -q -- "$expected_mount" || exit 1
fi
if [[ ! -f $site_check || ! -x $site_check || -L $site_check ]]; then
    printf 'An administrator must install an executable site health check.\n' >&2
    exit 1
fi
exec "$site_check"
