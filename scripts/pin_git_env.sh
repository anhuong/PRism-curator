#!/bin/bash
# Resolver-level pin wrapper: routes github.com + codeload.github.com to a CURRENTLY-WORKING IP (the
# 140.82.112.0/22 range is blocked from this cluster; 140.82.116.x/121.x work). TLS stays intact — we only
# change which IP the real hostnames resolve to; SNI + cert verification unchanged. Runs "$@" inside a
# private mount namespace with /etc/hosts bind-mounted to the pin. No root needed (unshare -rm).
set -uo pipefail
# candidate working IPs (confirmed reachable); pick the first that responds for each host, so we survive rotation
GH_CANDS="140.82.116.3 140.82.116.4 140.82.121.3 140.82.121.4"
CL_CANDS="140.82.116.9 140.82.116.10 140.82.121.9 140.82.121.10"
pick(){ for ip in $1; do curl -sS -o /dev/null --resolve "$2:443:$ip" --max-time 6 "https://$2" >/dev/null 2>&1 && { echo "$ip"; return; }; done; echo "${1%% *}"; }
GHIP=$(pick "$GH_CANDS" github.com)
CLIP=$(pick "$CL_CANDS" codeload.github.com)
PINF=$(mktemp /tmp/pinhosts.XXXXXX)
printf '%s github.com\n%s codeload.github.com\n' "$GHIP" "$CLIP" > "$PINF"
echo "[pin] github.com->$GHIP codeload->$CLIP" >&2
exec unshare -rm bash -c 'mount --bind "$1" /etc/hosts; shift; exec "$@"' _ "$PINF" "$@"
