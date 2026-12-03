# UDP socket buffers

A TupleSky node's QUIC sockets, the api plane's and the peer plane's, ask
the kernel for a 4 MiB receive buffer and a 4 MiB send buffer each before
QUIC takes them (`coord_transport::SOCKET_BUFFER_BYTES`).

## Why

A socket that asks for nothing gets the kernel's default receive buffer.
On many Linux hosts that is 208 KiB (`net.core.rmem_default` 212992). The
lanes' flow-control windows let a peer send far more than that in one
burst. A datagram that arrives at a full buffer is dropped without a
trace on the wire, QUIC counts it as loss, and the sender backs off.

The Jepsen runs measured this. On one runner whose default was 208 KiB,
four of five voters dropped datagrams at a full buffer (UDP
`RcvbufErrors`, 1 to 346 a voter, reported by `scripts/ci/jepsen_udp.sh`).
On the runners whose default was 1 MiB, none did. Every run stayed valid,
because QUIC resends what was lost, but each loss costs a round trip.

## What an operator sets

The kernel grants at most its limit, whatever a socket asks for. On Linux
that is `net.core.rmem_max` for receiving and `net.core.wmem_max` for
sending. Raise both to at least 4 MiB on every host that runs `coordd`:

```sh
sysctl -w net.core.rmem_max=4194304 net.core.wmem_max=4194304
```

To keep the setting across reboots, put the same two lines in a file
under `/etc/sysctl.d/`. Containers share the host's limits, so set them
on the host.

## What coordd reports

At startup, after its `listening` lines, `coordd` prints what the kernel
granted for each QUIC socket:

```text
udp buffers api_quic asked=4194304 recv=8388608 send=8388608
udp buffers peer_quic asked=4194304 recv=8388608 send=8388608
```

Linux reports twice the size it sets aside, because it counts its own
bookkeeping, so a granted ask reads as twice the asked size. When the
kernel reports less than was asked in either direction, `coordd` warns
on its standard error and names the two limits to raise. It still starts:
the buffers are a throughput matter, not a correctness one.

The Jepsen workflow raises the runner's two limits to 4 MiB before the
nodes start. Each run's summary shows the limits each node had, and the
datagrams each node dropped at a full buffer.

## Not tuned yet

Further kernel tuning waits until after the alpha. That includes the
default buffer sizes, busy polling, NIC queue settings, and the offload
settings beyond the segmentation offload (GSO and GRO) that quinn turns
on where the kernel supports it.
