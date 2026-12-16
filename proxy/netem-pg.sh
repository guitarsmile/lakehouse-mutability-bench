#!/bin/sh
set -eu

# Aplica ou remove latência FIFO (sem reordenação TCP) na interface do PostgreSQL
# para ensaios de sensibilidade de latência do catálogo SQL (compute <-> postgres).
IFACE="$(ip -o -4 addr show | awk '$4 ~ /^172\.29\.10\./ {print $2; exit}')"
if [ -z "$IFACE" ]; then
    echo "ERRO: interface compute-net (172.29.10.*) não encontrada." >&2
    exit 1
fi

cmd="${1:-status}"
case "$cmd" in
    on)
        delay="${2:-3ms}"
        tc qdisc replace dev "$IFACE" root netem delay "$delay" limit 100000
        echo "pg-netem ATIVO em ${IFACE}: delay=${delay} limit=100000 (FIFO)"
        ;;
    off)
        tc qdisc del dev "$IFACE" root 2>/dev/null || true
        echo "pg-netem DESATIVADO em ${IFACE}"
        ;;
    status)
        echo "interface=${IFACE}"
        tc qdisc show dev "$IFACE"
        ;;
    *)
        echo "Uso: netem-pg.sh [on [delay]|off|status]" >&2
        exit 1
        ;;
esac
