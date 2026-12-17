#!/bin/bash
# Optional operator-installed hook for a dedicated Debian or Ubuntu node.
# Review package policy, other workloads and noninteractive sudo permissions first.
set -euo pipefail
if [[ $# -ne 0 || ! ${CCQ_MAINTENANCE_TICKET:-} =~ ^[1-9][0-9]*$ ]]; then
    printf 'Expected an explicit CloudCluster maintenance ticket.\n' >&2
    exit 64
fi

request_reboot() {
    sudo -n /usr/bin/systemctl reboot
}

action=${CCQ_MAINTENANCE_ACTION:-}
case "$action" in
    update)
        # Reserve exit 10 for a verified update with a pending reboot.
        trap 'if [[ $? == 10 ]]; then exit 1; fi' EXIT
        ;;
    update-reboot) ;;
    reboot) request_reboot; exit 0 ;;
    *) printf 'Unknown maintenance action.\n' >&2; exit 64 ;;
esac

sudo -n /usr/bin/apt-get -o APT::Update::Error-Mode=any update
sudo -n DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=l /usr/bin/apt-get \
    -y --no-remove --with-new-pkgs -o Dpkg::Options::=--force-confold upgrade
sudo -n /usr/bin/apt-get check
# dpkg can report an inconsistent package without returning a nonzero status.
audit=$(sudo -n /usr/bin/dpkg --audit 2>&1) || {
    code=$?
    printf '%s\n' "$audit" >&2
    exit "$code"
}
if [[ -n $audit ]]; then
    printf '%s\n' "$audit" >&2
    exit 1
fi
if [[ $action == update ]]; then
    trap - EXIT
    if [[ -e /run/reboot-required ]]; then
        exit 10
    fi
    exit 0
fi
request_reboot
