# Consumer progress and ownership

A JetStream consumer retains delivery and acknowledgment progress. Its delivery
policy selects the starting point when the consumer is created. Reusing the
consumer resumes that progress. Deleting and recreating it applies the initial
policy again. Stream retention and limits determine which messages remain.

## Bind an existing durable

Provision a durable pull consumer with explicit acknowledgments before starting
Broker. `NewConsumer` binds the configured stream, consumer and subject filters locally.
It acquires no subscription and creates no remote topology.

`Run` validates the remote configuration, then attaches an owned local pull
subscription with `nats.Bind`. It releases that subscription after admitted work,
renewal and shutdown observation join. The remote durable and its progress
remain. The connection stays open until its application owner closes it.

The [adapter guide](../README.md#bind-a-source) describes supported filters and
policies. Broker does not reconcile remote configuration. Inspect `ConsumerInfo`
when the initial policy matters and keep topology stable during an active run.

## Receive a copy in each instance

Create a separate named ephemeral pull consumer for each instance. Set native
`Name`, leave `Durable` empty and use explicit acknowledgments. Each consumer
retains its own progress. The stream's retention policy must allow overlapping
consumers, such as `LimitsPolicy`. A shared consumer distributes work between
instances instead of delivering a copy to each one.

Choose `DeliverNewPolicy` when only events published after consumer creation are
needed. Set `InactiveThreshold` to the intended cleanup interval. Broker releases
the local subscription when `Run` joins and leaves consumer deletion to the
application or the server's inactivity policy.

Once topology exists, bind the consumer and apply the ordinary origin middleware:

```go
package messaging

import (
	"context"

	"github.com/nats-io/nats.go"

	"github.com/velmie/broker"
	"github.com/velmie/broker/natsjs/v4"
)

func ListenInstance(ctx context.Context, conn *nats.Conn,
	stream, consumerName, subject, instanceID string, handler broker.Handler,
) error {
	// This binding keeps the provisioned consumer's lifetime and delivery policy.
	consumer, err := natsjs.NewPullConsumer(conn, natsjs.ConsumerConfig{
		Stream:   stream,
		Consumer: consumerName,
		Subjects: []string{subject},
	})
	if err != nil {
		return err
	}
	// Own events complete normally without invoking the business callback.
	return consumer.RunService(ctx, handler.WithMiddleware(broker.SkipOwnMessages(instanceID)))
}
```

Wrap the corresponding publisher with `broker.StampInstanceID(instanceID)`.
Instance IDs implement loop prevention, not authentication. The connection stays
owned by the application. `Source()` remains `stream/consumerName` for both
durable and ephemeral deliveries.

`NewPullConsumer` has the same filter, requirement, shutdown and operation
contracts as `NewConsumer`. It accepts either lifetime. `NewConsumer` continues
to reject ephemeral consumers. Neither constructor acquires a subscription.

## Select backlog behavior

Set the native delivery policy when provisioning a new consumer:

- `DeliverAll` starts with retained matching messages.
- `DeliverNew` skips messages that precede consumer creation.

Reconnecting to a retained consumer does not reset that boundary. New messages
can remain available while the application is disconnected, subject to retention
and limits. Pending deliveries can become available again under the server's
redelivery rules. Successful acknowledgment does not make business effects
exactly once.

## Filter by the received subject

A wildcard or a set of filters can receive messages on several subjects. Read the actual
subject through `natsjs.SubjectReader`. `Source()` keeps the stream/consumer
identity used by idempotency keys and tracing.

This middleware completes one selected subject before the typed decoder runs:

```go
package messaging

import (
	"context"
	"errors"

	"github.com/velmie/broker"
	"github.com/velmie/broker/natsjs/v4"
)

func SkipSubject(subject string) broker.HandlerMiddleware {
	return broker.HandlerMiddleware{Wrap: func(next broker.HandlerFunc) broker.HandlerFunc {
		return func(ctx context.Context, delivery broker.Delivery) (broker.Disposition, error) {
			// The adapter supplies received metadata without settlement methods.
			reader, ok := delivery.(natsjs.SubjectReader)
			if !ok {
				return nil, errors.New("received subject unavailable")
			}
			if reader.Subject() == subject {
				return broker.Handled{}, nil
			}
			return next(ctx, delivery)
		}
	}}
}
```

Attach it with `handler.WithMiddleware(SkipSubject(ownSubject))`. The consumer
acknowledges skipped messages using the same settlement rules as other handled
messages. Read `Subject()` during the callback. Its returned string and the
`MetadataReader.Metadata()` snapshot may be retained after the callback returns.

## Recover pull receives

`Run` retries recognized pull receive interruptions using the same local
subscription. The application owns connection reconnect settings and connection
lifetime. While the connection is reconnecting, `Run` waits without sending
requests. After any interruption or reconnect, it looks up the bound consumer
once before the next pull, because some servers leave a pull for a deleted
consumer unanswered. A missing stream or consumer stops `Run` with the lookup
error. Each failed attempt selected for retry, including a temporary lookup
failure, is reported as a fetch observation with `OutcomeInterrupted` and its
original error.

Connection reconnect limits do not bound an outage of JetStream while the NATS
connection remains connected. If the management service is unavailable, `Run`
cannot conclusively distinguish unavailable topology from deleted topology.

Push consumers use the native synchronous subscription's reconnect behavior.
Pull receive recovery does not add a push recovery policy.

## Recover settlement and renewal

A missing response leaves the outcome of an ACK, NAK, TERM or InProgress
request unknown. The server may already have applied the request. The adapter
records `OutcomeUnknown` with the original error. It never repeats the request,
sends an opposite command or replays the callback. Handlers must tolerate
redelivery by JetStream.

After a timeout, missing responder or recoverable connection interruption,
`Run` and `RunService` can admit **one more delivery** on the same subscription.
They pause briefly, wait for the connection and look up the bound consumer.
The lookup checks that the consumer still exists. Neither a successful lookup
nor a reconnect confirms a settlement.

The next delivery can be a new message or a redelivery. A confirmed ACK, NAK
or TERM clears the previous failure. A successful InProgress only extends
processing time. If the next delivery also fails, the run returns both errors.
A terminal receive or lookup failure also retains the previous error. A closed
or draining connection, missing stream or missing consumer ends the run.

This rule bounds additional callbacks. There is no deadline for a new delivery.
An idle consumer or a prolonged management outage may leave the first failure
visible only through the observer. Monitor `OutcomeUnknown` by operation.
The server can report a publish permission violation asynchronously while the
request itself times out. Handle asynchronous errors on the connection. A
shared connection's last error cannot reliably identify the failed request.

### Pull batches and delivery attempts

An interrupted settlement or renewal ends processing of the current pull batch.
Another worker may already have received and settled part of it. With unlimited
attempts, unprocessed messages remain subject to server redelivery. They can
occupy `MaxAckPending` slots until `AckWait` expires and can arrive after newer
messages. The next pull requests one message at a time until a settlement is
confirmed, then the configured batch size applies again.

With finite `MaxDeliver`, each pull requests one message from the start. This
avoids spending the last attempt on an unprocessed batch member. It can
increase the number of pull requests for applications using larger batches.
Push delivery remains subject to the server's pending limit.

### Renewal and shutdown

A failed renewal cancels the delivery context and suppresses settlement.
An interrupted renewal on the final attempt ends the run because the server
cannot redeliver the unfinished work. An interrupted settlement after completed
processing still allows one more delivery, even on the final attempt.

Recovery requires that the renewal caused the cancellation. A handler can
return `nil`, the exact `ctx.Err()` or the renewal error from `context.Cause(ctx)`.
For a non-nil result, the cancellation must already be visible when the
handler returns. The adapter accepts one `StageHandle` wrapper from
`broker.NewTypedHandler`. Other wrappers, joined errors and independent
cancellation remain failures.

A failure during shutdown remains an error. If the parent stops while the
consumer is already waiting to resume, the usual
[shutdown results](../README.md#shutdown-results) apply.

## Replace a failed local run

`broker.WithConsumerRecovery` can invoke the factory again for application-selected
failures that escape `Run`, after the failed run has joined. A replacement
validates and attaches a new local subscription to the same durable. It does not reset progress or replay a callback directly.

The [orders classifier](../cmd/orders/recovery.go) accepts only startup timeouts
and inspects every independent cause. Processing, renewal, settlement
and cleanup failures returned by `Run` remain terminal under that policy. SDK connection recovery
is configured separately on the connection.

The example deletes its temporary stream after completion because it owns that
topology. Ordinary consumer shutdown leaves application-owned topology intact.
