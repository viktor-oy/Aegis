# aegis-sink

The Go Kafka consumer that handles the final delivery of incident reports to File systems and Email.
Each one sits behind a narrow `Sink` interface, so adding Slack or a webhook later is a new adapter, not a rewrite.

It reads `aegis.report.generated` and hands each report to every enabled sink, trying each one up
to 3 times. Then it publishes one aggregated result, a bare JSON object rather than the usual
envelope (see [kafka.md](../../docs/api/kafka.md#aegisreportdeliverystatus)):

- at least one sink delivered → `aegis.report.delivery.status`, `status: "delivered"`
- every sink failed → `aegis.report.delivery.dlq`, `status: "dlq"` with the last error

A pod remembers (in memory) which incident IDs it has handled and answers a repeat with
`duplicate_skipped`. If delivery or publishing the result errors, it tries the whole report again
every 5s.

## Configuration

- `AEGIS_KAFKA_BROKERS` (default `localhost:9092`), `AEGIS_KAFKA_GROUP_ID` (default `aegis-sink-workers`).
- **File Sink Config**: `AEGIS_FILE_SINK_ENABLED`, `AEGIS_FILE_SINK_PATH` (default `/tmp/aegis-reports`).
- **Email Sink Config**: `AEGIS_EMAIL_SINK_ENABLED`, `AEGIS_SMTP_HOST`, `AEGIS_SMTP_PORT`, `AEGIS_SMTP_USER`, `AEGIS_SMTP_PASS`, `AEGIS_SMTP_TO`, `AEGIS_SMTP_FROM`.
- `AEGIS_DEBUG` (`true` for debug logs). It also starts a debug HTTP server on `AEGIS_HTTP_PORT` (default `8081`): `/docs`, `/openapi.yaml` and `POST /test-delivery`, which pushes a report straight through the sinks. There's no health endpoint, so no probes either.

Locally both sinks are on and the email goes to Mailpit (web UI on `localhost:38025`).

## Testing

`make test-sink`; the integration test (`sink_integration_test.go`) runs against the test
cluster's Kafka, see [docs/guides/testing.md](../../docs/guides/testing.md).
