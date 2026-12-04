# Next steps

1. Milestone 7: backpressure and reliability. Covers:
   - handler error classification (retryable vs terminal) in the processor;
   - DLQ records with attempt counts;
   - bounded retry budgets before DLQ for terminal-classified infrastructure errors;
   - ingest-side backpressure when the producer buffer is full (429 with Retry-After);
   - consumer lag exposure on the admin endpoint;
   - failure tests with the memory broker's fault injection: produce errors, lost acks, commit errors.

Resume commands:

```bash
source scripts/env.sh
git status && git log --oneline -5
scripts/check.sh --quick
scripts/test/integration.sh          # needs Docker; Kafka image apache/kafka:4.4.0
```
