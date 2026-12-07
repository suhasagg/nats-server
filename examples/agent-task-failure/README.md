# Terminal task delivery evidence for agent operators

Subscribe with authorized credentials to the configured JetStream consumer terminal-delivery subjects:
- $JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.<stream>.<consumer>
- $JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED.<stream>.<consumer>

Pass subject and payload to Parse with the expected stream and consumer. The adapter bounds and validates UTF-8/JSON, accepts only the two terminal delivery event types, checks subject/body identity, requires event ID, stream sequence and delivery count, and emits a compact normalized record. It omits free-form reason and task payload. The event ID can be used by the caller's durable deduplication store, scoped by trusted account/domain identity.

Advisory delivery is not a durable dead-letter queue; capture into a suitably authorized durable stream if required, monitor capture gaps, and reconcile against JetStream state. A sequence can refer to a removed message or recreated stream. Do not automatically fetch or replay messages or act on reason text. Subject/body matching does not authenticate publishers; enforce account, subject and domain authorization independently. This reference only parses evidence.

Test: go test ./examples/agent-task-failure. Live advisory capture integration remains a separate validation step.
