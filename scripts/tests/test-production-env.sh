#!/usr/bin/env bash
set -eu

checker="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/check-production-env.sh"
fixture="$(mktemp)"
trap 'rm -f "$fixture"' EXIT

curl() {
    if [ "$ip_available" = true ]; then
        printf '%s' "8.8.8.8"
    else
        return 1
    fi
}
export -f curl

for scenario in valid missing-ip wrong-ip no-network ipv4-disabled live-disabled; do
    ip_available=true
    case "$scenario" in
        missing-ip) expected="" ;;
        wrong-ip) expected="1.1.1.1" ;;
        *) expected="8.8.8.8" ;;
    esac
    ipv4=true
    live=true
    if [ "$scenario" = no-network ]; then ip_available=false; fi
    if [ "$scenario" = ipv4-disabled ]; then ipv4=false; fi
    if [ "$scenario" = live-disabled ]; then live=false; fi
    export ip_available
    printf 'LIVE_TRADE_ENABLED=%s\nLIVE_STATIC_IP=%s\nFORCE_OUTBOUND_IPV4=%s\n' \
        "$live" "$expected" "$ipv4" > "$fixture"
    if "$BASH" "$checker" "$fixture"; then
        case "$scenario" in
            valid|live-disabled) ;;
            *) echo "FAIL: $scenario was accepted"; exit 1 ;;
        esac
    else
        case "$scenario" in
            valid|live-disabled) echo "FAIL: $scenario was rejected"; exit 1 ;;
            *) ;;
        esac
    fi
    echo "PASS: $scenario"
done
echo "6 production environment tests passed; outbound IP requests are mocked."
