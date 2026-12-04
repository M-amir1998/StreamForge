# Next steps

1. Milestone 6: consumer runtime over `broker.GroupConsumer` — bounded per-partition queues, worker
   pool, pause/resume on a full queue, contiguous-prefix commit tracking, revocation-safe dispatch
   (records polled before a revoke are dropped and refetched from the committed offset), drain with a
   bound in `OnRevoked`, graceful shutdown; `serve processor` with the Kafka transport; tests on the
   memory broker (deterministic) and real Kafka (integration tag).

Resume commands:

```bash
source scripts/env.sh
git status && git log --oneline -5
scripts/check.sh --quick
scripts/test/integration.sh          # needs Docker; Kafka image apache/kafka:4.4.0
```
