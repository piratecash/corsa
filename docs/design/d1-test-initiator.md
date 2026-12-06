# D1 test and 13b initiator driver

D1 has no public lookup API (18a §5.9). This driver is compiled only into the
Node test executable. Its workload supplies a finite set of target identities
before running. The original bounded reader owner supplies received bytes;
the driver creates no reader, per-request goroutine, routing table operation,
negative wire response, capability advertisement or construction Ready path.
This is executable functional test Source, not a completed T5 process launcher,
13b load measurement or resource acceptance.

Enumeration uses the real peerSendableConnectionsLocked ordering for
CapOverlayResponderV1 and then checks each original ProvenSession, original
common, published findnode Session, handshake capability and exact writer.
It chooses one connection per relay identity, at most three. Declared identity
metadata cannot replace proof. Before sending it rechecks the retained exact
common/core/session after Node waits, context and the original timeout.

Each lookup retains one fresh random challenge, ID, target, context, start time
and up to three exact originals. Pending storage has sixteen slots. The finite
workload target set owns three start timestamps per target, enforcing at most
three lookup starts in thirty seconds. Cancellation and local send failure do
not refund an already charged lookup or ID. IDs never wrap into reuse. Poll
releases cancelled or twelve-second-expired original attempts; a late reply
cannot complete the released attempt again. Time is the workload's monotonic
elapsed clock, distinct from product admission/owned-clock authority.

The closed outcomes are Found, NoOverlayNeighbours, Timeout, InvalidAnswer and
Limited. Cancellation is a context error, with no invented network status.
An answer must arrive on a retained exact original, have the saved envelope ID,
strict target/key relation and valid target signature over the retained
challenge. An unrelated ID is ignored. One invalid relay leaves another
original relay's response eligible. Only local state reports a negative result.

Seven behavioral roots cover original proof/capability enumeration and the
three-relay bound, declared identity rebind and End, a real protected-stream
Found exchange, no-neighbor/timeout-equality/cancel, malformed/wrong-key-target/
signature/challenge/foreign-original/stray-ID cases, invalid-then-valid parallel
relays, sixteen pending slots and the three-per-thirty-second window. The
existing TLS fixture accepts optional test capabilities BEFORE the authenticated
handshake; existing callers retain their old capability set.

The Found fixture uses genuine original writers and bounded readers. Its
remote target signs in the test owner outside Node locks; C3f/C3g own the
separately reviewed production self-target and relay paths. Directed invalid
and parallel-response tests feed strict bytes to the retained reader endpoint
contract and do not claim those injections crossed a live socket.

Remaining release work includes T5 process/transport/isolation integration,
final 13b-D1 measurements and thresholds under separate authorization, PR5
accounting and observability, full construction/inverse closure, final QA and
release decisions. No previous native result transfers to this Source.

## Single lookup for the D1 pilot

For a local PR-6 check, start two regular full `corsa-node` processes with `CORSA_D1_ROLE=responder`, separate data directories and loopback listeners. Configure R to connect to T. Run the client below against R using T's identity as the target. An unset role or `CORSA_D1_ROLE=off` selects the ordinary handshake without the D1 capabilities.

The stand client connects to R over TLSv2, checks its pinned identity and advertised capabilities, sends one FIND_NODE with a fresh challenge, and verifies T’s signature on the same connection. R and T must be distinct nodes with an established direct session. Take both identities from the pilot configuration. For an approved pilot, build the test binary and run it independently of the daemons.

With all three flags omitted the binary runs its built-in loopback scenario. Supplying any pilot flag selects the pilot path and requires all three values.

```sh
go test -c -o ./d1-pilot.test ./internal/core/node
./d1-pilot.test -test.run='^TestD1PilotSignedLookup$' -test.v \
  -d1.relay="${RELAY_IP_PORT:?}" -d1.relay-id="${RELAY_ID:?}" -d1.target-id="${TARGET_ID:?}"
```

For the delivery check in an approved pilot, use two test Desktop clients. Connect one to R and the other to the Off control. Verify that R and Off have a live session and that the clients have no alternative path for this check. Send a direct message with a unique marker and confirm its text and sender on the receiving client. A `pending` response only acknowledges queueing. The regular headless node forwards messages and returns 503 for its `sendDm` RPC because the app starts without a DMRouter. The message is addressed to the receiving client, so the relays can keep their default DM acceptance settings. [Send command](../rpc/message.md)

## Network pilot handoff

The owner approved G2 on 2026-12-06. Off is the default. Prepare the following record for the owner's separate decision on network activation.

| Item | Record for approval |
| --- | --- |
| Build | Source commit, platform and SHA-256 of both `corsa-node` and `d1-pilot.test`. Verify the files on the hosts before use. |
| Participants | Operator and host for R, T and the Off control, R's address for A, the pinned identities of R and T from trusted configuration, and two Desktop clients. |
| Window | UTC start and end, rollback operator, original startup settings and identity directories for R and T. |
| Candidate evidence | Attach O-1a traffic accounting for Off/Responder and reconnection, applicable 13b-D1 checks and S6 observations covering a common UTC interval with a Desktop behind NAT and a v2.5.71 control. |

After approval, set `CORSA_D1_ROLE=responder` on R and T only. Confirm a direct R–T session. Record the UTC time and output of the one-shot client with all three pilot flags supplied. Match both identities in its verification message to the pins. Check ordinary delivery along Desktop → R → Off → Desktop as described above. Record receipt time for the marker and each outcome. The client timeout bounds the observation attempt. P0 carries no six-second delivery guarantee.

On an identity or signature mismatch, a timeout or failed ordinary delivery, stop the check and record the outcome. At the end of the window or on an early stop, set `CORSA_D1_ROLE=off` on R and T and restart both with their original data directories. On fresh TLSv2 sessions, check the original identities and the absence of both `overlay_find_node_v1` and `overlay_responder_v1`. Keep the control node Off throughout.
