# Notes

Team: Amirkhan Issakulov (solo)

**How to run my image:**

I tag my image with the full SHA of the commit. This is how I start all three nodes on ports 8001, 8002 and 8003:

```bash
export IMAGE=ghcr.io/issakamir/cdc-lab2:$(git rev-parse HEAD)
docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8003/log
docker compose down
```

My image is built for amd64. On my Apple Silicon Mac I run `export DOCKER_DEFAULT_PLATFORM=linux/amd64` first.

**One design decision and why:**

In my solution, nodes send everything (chat, store writes, money, snapshot markers) through one reliable FIFO channel per
peer: an outbox, a background thread that retries with a 1 second timeout, and a sequence number per message. My receiver
skips numbers it has already handled, so a retry after a lost acknowledgement does not create a duplicate. My clients never
wait for the network. I need this order for the snapshot: money sent before a marker must also arrive before it. The price
I pay is that one slow message delays the ones behind it, and because I keep everything in memory, a restarted node cannot
rejoin.

**One bug I had, how I found it, and a link to the commit that fixed it:**

My `PUT /kv/<key>` stored any `context` without checking it. All the given tests passed, so they did not show the problem.
I worked on this lab with Claude Code, and its review of my code raised the question of what a broken clock does. Sending
`{"node-b": "oops"}` to a running cluster confirmed the bug: node-a accepted and replicated it, then answered 400 to correct
writes, and my nodes kept different values forever. Now my server checks the context before it stores anything, and
`tests/test_extra_bad_context.py` covers it.
Fix: https://github.com/issakamir/cdc-lab2/commit/ae4659c7be048b261e31e3228d2bad0fa895b35f
