# Notes

Team: Sayat Serikkali (solo; includes Part 6).

## How to run my image

The image is published as
`ghcr.io/callhorse/cdc-lab2:<full-commit-sha>`.
Replace `<full-commit-sha>` with the full SHA of the submitted commit
after its GitHub Actions publish job succeeds.

Example for node-a in a Docker network where node-b and node-c are reachable:

```bash
docker run --rm --name node-a --network lab2-net \
  -p 8000:8000 \
  -e NODE_ID=node-a \
  -e PEERS=node-b:8000,node-c:8000 \
  ghcr.io/callhorse/cdc-lab2:<full-commit-sha>
```

Create the network with `docker network create lab2-net`.
Run node-b and node-c in the same network with their respective
NODE_ID values and the other two nodes in PEERS; use different host
ports, or omit port publishing for those nodes.
To build and test the source locally, run `./test.sh`.

## One design decision and why

I use a separate outgoing queue and background worker for each peer.
An unreachable peer therefore does not block delivery to another peer,
and client requests do not wait for replication. Failed deliveries are
retried. Chat messages are deduplicated by ID; store replicas are merged
using version vectors. Bank transfers and snapshot markers additionally
use per-channel sequence numbers to preserve FIFO application and avoid
applying retries twice. Shared state changes are protected by a lock,
while network requests run outside the lock.

## One bug I had, how I found it, and a link to the commit that fixed it

The initial starter server returned HTTP 404 for POST /say,
so all three Part 1 tests failed. I reproduced this with
`./test.sh -k part1`. Commit f09f3e8 implemented the missing chat
handlers, Lamport clock updates, background delivery and deduplication;
the three tests then passed. This was missing functionality in the
starter, rather than a regression introduced during development.

Commit: https://github.com/callhorse/cdc-lab2/commit/f09f3e8
