#!/bin/bash
# Entrypoint: fix hostname resolution before starting the pipeline.
#
# Docker containers running with --network=none have no network interfaces
# except loopback. Java's InetAddress.getLocalHost() attempts an IPv6 lookup
# of the container hostname which fails because no nameserver is reachable,
# causing the JVM (and therefore PySpark) to crash before it can start.
#
# We add the container hostname to /etc/hosts mapped to 127.0.0.1.
# Docker bind-mounts /etc/hosts with write permission even when the rest of
# the container filesystem is read-only (--read-only flag), so this write
# succeeds without requiring any Linux capabilities.

HOSTNAME_VAL=$(hostname 2>/dev/null || echo "pipeline-host")
echo "127.0.0.1 ${HOSTNAME_VAL}" >> /etc/hosts

exec "$@"
