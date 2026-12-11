#!/usr/bin/env bash
# Kernel / limits tuning for a load-test box (run as root on BOTH the gateway host and the load-generator host).
# Without it the numbers measure Linux defaults, not the gateway.
set -euo pipefail

cat > /etc/sysctl.d/99-relaygate-bench.conf <<'EOF'
# more ephemeral ports for outgoing connections (loadgen -> gateway, gateway -> upstream)
net.ipv4.ip_local_port_range = 1024 65535
# reuse TIME_WAIT sockets for new outgoing connections
net.ipv4.tcp_tw_reuse = 1
# accept queue / SYN backlog for bursts of new connections
net.core.somaxconn = 65535
net.ipv4.tcp_max_syn_backlog = 65535
net.core.netdev_max_backlog = 65535
# system-wide file handle limit
fs.file-max = 2097152
fs.nr_open = 2097152
EOF
sysctl --system >/dev/null

cat > /etc/security/limits.d/99-relaygate-bench.conf <<'EOF'
*    soft nofile 1048576
*    hard nofile 1048576
root soft nofile 1048576
root hard nofile 1048576
EOF

echo "done. log out and back in (or 'ulimit -n 1048576' in the current shell) before starting java."
