#!/bin/sh
# Run a command in a fresh network namespace with only loopback up (Linux).
# Proves the test suite needs no network.   usage: scripts/offline.sh python3 -m pytest
exec unshare -rn sh -c '
  ip link set lo up 2>/dev/null || python3 -c "import socket,fcntl,struct; s=socket.socket(); fcntl.ioctl(s, 0x8914, struct.pack(\"16sh\", b\"lo\", 0x41))"
  exec "$@"' sh "$@"
