package natsjs

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	fetchRetryInterval      = 250 * time.Millisecond
	serverShutdownErrorText = "nats: Server Shutdown"
	maxWaitingErrorText     = "nats: Exceeded MaxWaiting"
)

// maxUnsettledRounds bounds consecutive failures to settle or renew deliveries
// while the connection and the consumer lookup keep working.
const maxUnsettledRounds = 4

type receiveRecovery struct {
	recovering bool
	reconnects uint64
	// failure is the last failed settlement or renewal that no confirmed
	// settlement or lookup has followed yet.
	failure   error
	unsettled int
}

// resumeReceive verifies the consumer after an interruption before receiving again.
func (c *Consumer) resumeReceive(
	parent context.Context, run *consumerRun, js nats.JetStreamContext, state *receiveRecovery,
) (error, bool) {
	if state.failure != nil {
		if err := waitForFetchRetry(parent); err != nil {
			return err, true
		}
	}
	outage := false
	for {
		switch c.conn.Status() {
		case nats.CLOSED:
			return nats.ErrConnectionClosed, false
		case nats.DRAINING_SUBS, nats.DRAINING_PUBS:
			return nats.ErrConnectionDraining, false
		case nats.CONNECTED:
		default:
			state.recovering, outage = true, true
			if err := waitForFetchRetry(parent); err != nil {
				return err, true
			}
			continue
		}
		current := c.conn.Stats().Reconnects
		if current != state.reconnects {
			state.recovering, outage = true, true
		}
		if !state.recovering {
			return nil, false
		}
		err, stopped := c.probeConsumer(parent, js)
		if err == nil {
			state.recovered(current, outage)
			return nil, false
		}
		// A forced reconnect ends active requests with this error.
		reconnected := errors.Is(err, nats.ErrConnectionClosed) && c.connectionError() == nil
		if parent.Err() != nil || (!reconnected && !retryableLookupError(err)) {
			return err, stopped
		}
		outage = true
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

// recovered records a successful lookup. A failed settlement or renewal counts
// toward the limit only when no outage explains it. At the limit it is kept as
// the result of the run.
func (s *receiveRecovery) recovered(reconnects uint64, outage bool) {
	if outage {
		s.unsettled = 0
	} else if s.failure != nil {
		s.unsettled++
	}
	if s.unsettled < maxUnsettledRounds {
		s.failure = nil
	}
	s.recovering = false
	s.reconnects = reconnects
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

// replyFailure adds a reported permission violation to a failed acknowledgment
// or renewal and reports whether redelivery can recover from the failure.
func (c *Consumer) replyFailure(message *nats.Msg, err error) (error, bool) {
	if err == nil {
		return nil, false
	}
	// The server reports a denied publication on the connection. The request
	// itself only times out.
	if denied := c.conn.LastError(); errors.Is(denied, nats.ErrPermissionViolation) &&
		strings.Contains(denied.Error(), strconv.Quote(message.Reply)) {
		return errors.Join(err, denied), false
	}
	return err, c.connectionError() == nil && temporaryReplyError(err)
}

// temporaryReplyError identifies failed acknowledgment requests that do not
// describe a permanent condition. Missing responders may also mean a deleted
// consumer, which the lookup before the next receive detects.
func temporaryReplyError(err error) bool {
	var network net.Error
	return errors.As(err, &network) || // Includes context.DeadlineExceeded.
		errors.Is(err, nats.ErrNoResponders) ||
		errors.Is(err, nats.ErrReconnectBufExceeded) ||
		// A forced reconnect ends active requests with this error.
		errors.Is(err, nats.ErrConnectionClosed)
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
