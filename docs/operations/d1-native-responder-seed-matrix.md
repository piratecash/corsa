# Native Responder preserves the original single-seeder workload

The closed NativeR entry now accepts the original workload matrix: the dialer starts with 10,000 synthetic routes and the listener starts with zero. Previously it required 10,000 for either role, so the unmodified listener plan was refused. Zero skips the existing seeding helper; the helper itself still refuses zero. The receiver is not preseeded.

This changes one tagged factory, its constructor tests and four exact source-hash pins. Ordinary factories remain Off. Ready ownership, original F1/session/source binding, role checks, capabilities and the original dial-slot counts are preserved. Negative constructor tests start from a valid private-peer configuration and reject wrong role/count combinations, including dialer0 and listener10000.

The semantic RED confirmed the old listener0 refusal while dialer10000 passed. The final clean commit-plus-six-post snapshot passed Node 11 outer / 43 child tests, findnode 5 / 2, and Native race 7 / 22. All four commands exited zero with complete output and known closure. The four Root/clean before/after source maps contain the same 2,110 entries and bytes. The earlier working-tree run passed Node tests, then an unchanged source guard encountered ignored historical checkouts and malformed dependency testdata. That failure is retained; the clean snapshot excludes unrelated files without weakening the guard.

The [portable evidence](evidence/d1-native-responder-seed-matrix-2026-11-20/README.md) retains the exact six posts and preimages, three controllers, full RAW, source maps, expected RED, first failed guard run, final clean result and independent reviews. The source subject is commit `2bc7d8486b77e44865d0d873704994f67d4c79f2` plus those six posts; the full commit archive is identified by hash and is not duplicated.

NativeR application/runtime execution and resource measurements have not started. This corrects entry fidelity; it does not establish public activation, priority-class authority, O1a/D1 acceptance or the cause of earlier stock-Off periodic sender failures. Those rates and underlying failures remain unresolved.
