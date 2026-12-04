# Next steps

1. Milestone 5: Apache Kafka 4.4 KRaft single-node compose profile, franz-go producer/consumer adapter
   implementing internal/broker, idempotent topic provisioning (kadm), real-ack integration tests,
   cross-check of murmur2 partitioning against the real broker.

Resume commands:

```bash
source scripts/env.sh
git status && git log --oneline -5
scripts/check.sh --quick
```
