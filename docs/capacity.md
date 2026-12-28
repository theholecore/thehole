# Split-IP capacity measurements

On 29 December 2026 two isolated Linux services on separate hosts handled 1,000 concurrent Xray accounts through SSH bridges. The load generator opened one persistent connection per identity in batches of at most 35. Each service had an 85% single-core CPU quota and 450 MiB memory limit. The echo target and credentials were disposable. The panel and agents ran on the generator.

| Run | Accounts | Exchange | Round p95 |
|---|---:|---|---|
| Baseline stopped at latency guard | 750 | 2 × 256 B | 3.77–5.02 s |
| Queued writer and revised buffers, exceeded guard | 1,000 | 2 × 256 B | 3.38–5.72 s |
| Fresh connections | 1,000 | 5 × 256 B | 1.74–4.52 s |
| Longer repeat | 1,000 | 10 × 512 B | 1.64–3.32 s |

The two repeats returned all 15,000 payloads. Per-account bytes matched in each direction on the upload owner with zero pending usage and no duplicate download billing. The queued writer reduced observed peak core threads on the upload host from 502 to 5 compared with the earlier group writer. Service memory includes the worker and bridge. An intermediate run tripped the memory guard and another lost an SSH connection.

These measurements cover small TCP messages. They do not establish sustainable video throughput, mobile carrier reliability, simultaneous handshakes or a production user limit. Repeat with representative payloads on an isolated pair before sizing a deployment. Check p95 on every round, byte equality, usage on both nodes, pending reservations, process thread counts and service memory. Stop if resource pressure threatens other services.
