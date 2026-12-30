# Notes

Team: Amirkhan Issakulov (solo)

**How to run my image:**

The tag is the full SHA of the commit. This starts all three nodes on ports 8001, 8002 and 8003:

```bash
export IMAGE=ghcr.io/issakamir/cdc-lab2:$(git rev-parse HEAD)
docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8003/log
docker compose down
```

GitHub builds the image for amd64. On an Apple Silicon Mac, run `export DOCKER_DEFAULT_PLATFORM=linux/amd64` first.

**One design decision and why:**

Nodes send everything (chat, store writes, money, snapshot markers) through one reliable FIFO channel per peer: an outbox,
a background thread that retries with a 1 second timeout, and a sequence number per message. The receiver skips numbers it
has already handled, so a retry after a lost acknowledgement does not create a duplicate. Clients never wait for the
network. The snapshot needs this order: money sent before a marker must also arrive before it. The price is that one slow
message delays the ones behind it, and because everything is in memory, a restarted node cannot rejoin.

**One bug I had, how I found it, and a link to the commit that fixed it:**

`PUT /kv/<key>` stored any `context` without checking it. All the given tests passed, but reviewing the code raised the
question of what a broken clock does, so I sent `{"node-b": "oops"}` to a running cluster. It was accepted and replicated.
After that, comparing it with a new version failed: node-a answered 400 to correct writes, and the nodes kept different
values forever. Now the context is checked before anything is stored, and `tests/test_extra_bad_context.py` covers it.
Fix: https://github.com/issakamir/cdc-lab2/commit/ae4659c7be048b261e31e3228d2bad0fa895b35f
