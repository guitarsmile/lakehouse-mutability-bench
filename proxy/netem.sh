#!/bin/sh
set -eu

# Encontra a interface ligada à storage-net (172.29.20.0/24) para injetar latência
# exclusivamente no tráfego entre proxy e RustFS, sem afetar compute <-> PostgreSQL.
STORAGE_PREFIX="${STORAGE_SUBNET_PREFIX:-172.29.20.}"
IFACE="$(ip -o -4 addr show | awk -v p="$STORAGE_PREFIX" '$4 ~ "^" p {print $2; exit}')"

if [ -z "$IFACE" ]; then
    echo "ERRO: interface da storage-net (${STORAGE_PREFIX}*) não encontrada." >&2
    ip -o -4 addr show >&2
    exit 1
fi

cmd="${1:-status}"
case "$cmd" in
    on)
        delay="${2:-25ms}"
        # Delay de propagação constante (sem jitter que reordene TCP) e limit=100000 pacotes
        # para evitar tail-drop artificial em transferências Parquet de 32-64 MB.
        tc qdisc replace dev "$IFACE" root netem delay "$delay" limit 100000
        echo "netem ATIVO em ${IFACE}: delay=${delay} limit=100000 (FIFO, zero reordering)"
        ;;
    off)
        tc qdisc del dev "$IFACE" root 2>/dev/null || true
        echo "netem DESATIVADO em ${IFACE}"
        ;;
    status)
        echo "interface=${IFACE}"
        tc qdisc show dev "$IFACE"
        ;;
    *)
        echo "Uso: netem.sh [on [delay] [jitter]|off|status]" >&2
        exit 1
        ;;
esac
