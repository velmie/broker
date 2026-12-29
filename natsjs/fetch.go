package natsjs

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	fetchRetryInterval      = 250 * time.Millisecond
	serverShutdownErrorText = "nats: Server Shutdown"
	maxWaitingErrorText     = "nats: Exceeded MaxWaiting"
)

type receiveRecovery struct {
	recovering bool
	reconnects uint64
}

// resumeReceive verifies the consumer after an interruption before receiving again.
func (c *Consumer) resumeReceive(
	parent context.Context, run *consumerRun, js nats.JetStreamContext, state *receiveRecovery,
) (error, bool) {
	// Push subscriptions follow SDK reconnects unless a reply was interrupted.
	if c.push && !state.recovering {
		return nil, false
	}
	for {
		switch c.conn.Status() {
		case nats.CLOSED:
			return nats.ErrConnectionClosed, false
		case nats.DRAINING_SUBS, nats.DRAINING_PUBS:
			return nats.ErrConnectionDraining, false
		case nats.CONNECTED:
		default:
			state.recovering = true
			if err := waitForFetchRetry(parent); err != nil {
				return err, true
			}
			continue
		}
		current := c.conn.Stats().Reconnects
		if current != state.reconnects {
			state.recovering = true
		}
		if !state.recovering {
			return nil, false
		}
		err, stopped := c.probeConsumer(parent, js)
		if err == nil {
			state.recovering = false
			state.reconnects = current
			return nil, false
		}
		// A forced reconnect ends active requests with this error.
		reconnected := errors.Is(err, nats.ErrConnectionClosed) && c.connectionError() == nil
		if parent.Err() != nil || (!reconnected && !retryableLookupError(err)) {
			return err, stopped
		}
		run.record(parent, Observation{
			Operation: OperationFetch,
			Outcome:   OutcomeInterrupted,
			Err:       c.failure(OperationFetch, err),
		})
		if err := waitForFetchRetry(parent); err != nil {
			return err, true
		}
	}
}

// probeConsumer looks up the bound consumer with a bounded operation time.
func (c *Consumer) probeConsumer(parent context.Context, js nats.JetStreamContext) (error, bool) {
	deadline := errors.New("recovery lookup deadline")
	ctx, cancel := context.WithTimeoutCause(parent, c.config.OperationTimeout, deadline)
	defer cancel()
	_, err := js.ConsumerInfo(c.config.Stream, c.config.Consumer, nats.Context(ctx))
	return err, stoppedOperation(parent, ctx, err, deadline)
}

// retryableLookupError identifies temporary consumer lookup failures.
func retryableLookupError(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, nats.ErrTimeout) ||
		errors.Is(err, nats.ErrJetStreamNotEnabled) || errors.Is(err, nats.ErrReconnectBufExceeded) ||
		// A cluster reports this while it elects a leader.
		errors.Is(err, &nats.APIError{ErrorCode: nats.JSErrCodeJetStreamNotAvailable})
}

// retryableFetchError identifies interrupted pulls that can be retried.
func retryableFetchError(err error) bool {
	return errors.Is(err, nats.ErrFetchDisconnected) ||
		errors.Is(err, nats.ErrConsumerLeadershipChanged) ||
		errors.Is(err, nats.ErrNoResponders) ||
		errors.Is(err, nats.ErrReconnectBufExceeded) ||
		err.Error() == serverShutdownErrorText ||
		err.Error() == maxWaitingErrorText
}

// Only the request's own error describes its outcome. Asynchronous permission
// errors belong to the owner of the shared connection.
func (c *Consumer) interruptedReply(err error) bool {
	return (errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, nats.ErrTimeout) ||
		errors.Is(err, nats.ErrNoResponders) ||
		errors.Is(err, nats.ErrReconnectBufExceeded) ||
		errors.Is(err, nats.ErrConnectionClosed)) && c.connectionError() == nil
}

// waitForFetchRetry delays a retry unless the caller cancels.
func waitForFetchRetry(ctx context.Context) error {
	timer := time.NewTimer(fetchRetryInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
