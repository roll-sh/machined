#!/bin/sh
# keepalived's notify for an egress gateway pair (installed as
# /usr/local/lib/machined/gateway-failover; `machined gateway config` points keepalived at it):
# `gateway-failover primary|backup|fault <conntrackd.conf>`. It follows conntrackd's own
# primary-backup.sh: the new primary puts the connections its peer synced into its kernel before
# traffic arrives, so NATed connections carry on with the same public address and port.
set -u
role=${1:?primary, backup or fault}
conf=${2:-/etc/conntrackd/conntrackd.conf}

ctd() {
  conntrackd -C "$conf" "$@" || logger -t gateway-failover "conntrackd $* failed" 2>/dev/null || :
}

case $role in
  primary)
    ctd -c # commit the external cache (the peer's connections) into the kernel
    ctd -f # flush the internal and external caches
    ctd -R # resync the internal cache with the kernel
    ctd -B # send a bulk update to the peer
    ;;
  backup)
    ctd -t # shorten the kernel's timers: what this one held is the primary's now
    ctd -n # ask the primary for a resync
    ;;
  fault)
    ctd -t
    ;;
  *)
    echo "gateway-failover: unknown role $role" >&2
    exit 2
    ;;
esac
exit 0
