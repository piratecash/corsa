# Full route sender under queue pressure

The original sender can repeat the same prefix of a large routing snapshot after a refused queue offer. A controlled test on commit `87528c0974497234235fa62df666cc8cc04cdeb5` characterizes this mechanism; it does not establish the cause of any saved O1a failure.

The test seeds the original routing table with 10,000 transit identities, obtains the original sorted snapshot, and calls the original full-v3 sender with its capacity-64 session queue. The snapshot produces 100 chunks. Every admitted frame is decoded with the original decoder and compared with the exact ordered source entries.

| Queue-consumer schedule | Attempts | Distinct identities admitted across attempts |
| --- | ---: | ---: |
| Pause until the sender returns, then drain the whole queue before retry | 3 | 6,400 |
| Consume the preceding queue item before the next original offer | 3 | 10,000 |

The paused attempts repeat the same ordered prefix; they do not progress into the remaining 3,600 identities. The positive control shows that 10,000 routes are possible when queue consumption interleaves with production. It does not run a socket writer: admission, decoding and identity coverage in the queue are not wire writes or remote delivery.

The characterization passed: one outer test and two subtests. A separately tagged test deliberately asserts a proposed three-retry convergence property and fails at 6,400/10,000. The best-effort API makes no such three-retry guarantee. This expected RED is neither a newly imposed D1 acceptance gate nor a failed existing API contract. The original command exits `0, 0, 1` and all 7,037 bytes of RAW are retained. The 2,111-file base and 2,113-file private test source maps remain unchanged; no production file was overlaid.

The pinned production source makes the mechanism relevant to initialization: `publishAndServeCMSession` calls `sendOutboundFullTableSync` before entering `servePeerSession`, which is the only consumer of that session's upper queue. This is a concrete finite consumer-pause boundary. It does not prove that queue saturation caused the saved periodic `observer_full_send_finish_sender_false` / 31/95 result; that cause remains **UNKNOWN**. Merely replacing nonblocking admission with a wait could stall this pre-consumer caller, so an implementation must address lifecycle and cancellation rather than infer a repair from the counts alone.

These results establish no convergence fix, successful 10,000-route socket delivery, B/s value, resource budget, O1a useful-work PASS, complete D1, G2 or public activation. Any sender change and its actual transport tests remain separate work. The strict O1a oracle is unchanged.

[Portable evidence](evidence/d1-route-full-queue-pressure-2026-11-20/README.md) retains the two private tests, eleven pinned original source references, original runner and closure logic, full RAW, maps, result and independent review. No full Git archive, cache or ELF is duplicated.
