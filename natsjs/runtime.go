package natsjs

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/velmie/broker"
)

// ErrGracePeriodExceeded is retained when graceful shutdown escalates to
// cooperative cancellation. It does not mean the callback has terminated.
var ErrGracePeriodExceeded = errors.New("shutdown grace period expired")

type consumerRun struct {
	consumer  *Consumer
	parent    context.Context
	service   bool
	work      context.Context
	cancel    context.CancelCauseFunc
	done      chan struct{}
	watchDone chan struct{}
	// mu serializes callback/terminal admission with forced shutdown. It is
	// never held during user code, observations, renewal or terminal I/O.
	mu                sync.Mutex
	stopped           bool
	stopAt            time.Time
	shutdown          *shutdownCause
	graceExpired      bool
	observationMu     sync.Mutex
	observationErrors []error
}

// shutdownCause identifies cancellation initiated by this run, including when
// an observer's derived context could have been canceled independently.
type shutdownCause struct {
	cause error
}

func (e *shutdownCause) Error() string { return "consumer shutdown: " + e.cause.Error() }
func (e *shutdownCause) Unwrap() error { return e.cause }

type renewal struct {
	mu       sync.Mutex
	stopping bool
	stop     chan struct{}
	done     chan struct{}
	err      error
	// interrupted marks err as recoverable by redelivery.
	interrupted bool
}

func newConsumerRun(consumer *Consumer, parent context.Context, service bool) *consumerRun {
	work, cancel := context.WithCancelCause(context.WithoutCancel(parent))
	run := &consumerRun{
		consumer:  consumer,
		parent:    parent,
		service:   service,
		work:      work,
		cancel:    cancel,
		done:      make(chan struct{}),
		watchDone: make(chan struct{}),
	}
	go run.watch()
	return run
}

func (r *consumerRun) watch() {
	defer close(r.watchDone)
	select {
	case <-r.done:
		if !r.service || r.parent.Err() == nil {
			return
		}
	case <-r.parent.Done():
	}
	r.mu.Lock()
	r.syncStopLocked()
	stopAt := r.stopAt
	r.mu.Unlock()
	r.record(r.parent, Observation{Operation: OperationStop, Outcome: OutcomeStarted, Cause: context.Cause(r.parent)})
	policy := r.consumer.config.Shutdown
	if policy.Mode == broker.ShutdownCancel || policy.GracePeriod == 0 {
		return
	}
	timer := time.NewTimer(time.Until(stopAt.Add(policy.GracePeriod)))
	defer timer.Stop()
	select {
	case <-r.done:
		return
	case <-timer.C:
		r.mu.Lock()
		r.cancelWorkLocked(ErrGracePeriodExceeded, true)
		r.mu.Unlock()
		r.record(r.work, Observation{Operation: OperationStop, Outcome: OutcomeCanceled, Cause: ErrGracePeriodExceeded})
	}
}

func (r *consumerRun) syncStopLocked() {
	if r.parent.Err() == nil {
		return
	}
	if !r.stopped {
		r.stopped = true
		r.stopAt = time.Now()
	}
	policy := r.consumer.config.Shutdown
	if policy.Mode == broker.ShutdownCancel {
		r.cancelWorkLocked(context.Cause(r.parent), false)
	}
	if policy.GracePeriod > 0 && time.Since(r.stopAt) >= policy.GracePeriod {
		r.cancelWorkLocked(ErrGracePeriodExceeded, true)
	}
}

func (r *consumerRun) cancelWorkLocked(cause error, graceExpired bool) {
	if r.service {
		if r.shutdown == nil {
			r.shutdown = &shutdownCause{
				cause: cause,
			}
			r.graceExpired = graceExpired
			r.cancel(r.shutdown)
		}
		return
	}
	r.cancel(cause)
}

func (r *consumerRun) allowCallback() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.syncStopLocked()
	return !r.stopped
}

func (r *consumerRun) finish(result error) error {
	close(r.done)
	<-r.watchDone
	if r.service {
		r.mu.Lock()
		if r.graceExpired {
			result = errors.Join(result, r.consumer.failure("stop", ErrGracePeriodExceeded))
		}
		r.mu.Unlock()
	} else {
		result = errors.Join(result, r.consumer.failure("stop", context.Cause(r.parent)))
		if cause := context.Cause(r.work); cause != nil && !errors.Is(result, cause) {
			result = errors.Join(result, r.consumer.failure("stop", cause))
		}
	}
	r.cancel(context.Canceled)
	r.record(context.WithoutCancel(r.parent), Observation{Operation: OperationRun, Outcome: outcome(result), Err: result})
	r.observationMu.Lock()
	defer r.observationMu.Unlock()
	return errors.Join(append([]error{result}, r.observationErrors...)...)
}

// process reports whether redelivery can recover from the returned error.
func (r *consumerRun) process(
	message *nats.Msg, maxDeliver int, required requirements, handler broker.Handler,
) (err error, interrupted bool) {
	delivery, err := detach(message, r.consumer.source())
	if err != nil {
		err = r.consumer.failure("metadata", err)
		r.record(r.work, Observation{Operation: OperationProcess, Outcome: OutcomeFailed, Err: err})
		return err, false
	}
	base, cancel := context.WithCancelCause(r.work)
	defer cancel(context.Canceled)
	ctx := r.begin(base, DeliveryInfo{Source: delivery.source, Metadata: delivery.metadata})
	var renew *renewal
	if required.keepAlive != 0 {
		renew = r.startRenewal(ctx, cancel, message, delivery, required.keepAlive)
	}
	r.record(ctx, Observation{Metadata: delivery.metadata, Operation: OperationProcess, Outcome: OutcomeStarted})
	started := time.Now()
	result, handlerErr := handler.Handle(ctx, delivery)
	callbackContextErr := ctx.Err()
	// Renewal can cancel the delivery just after Err reports a live context.
	var callbackContextCause error
	if callbackContextErr != nil {
		callbackContextCause = context.Cause(ctx)
	}
	duration := time.Since(started)
	if renew != nil {
		renew.stopScheduling()
	}
	cooperative := false
	if r.service && handlerErr != nil && handlerErr == callbackContextErr {
		r.mu.Lock()
		cooperative = r.shutdown != nil && callbackContextCause == r.shutdown
		r.mu.Unlock()
	}
	callbackErr := r.consumer.failure(OperationProcess, handlerErr)
	cause := dispositionCause(result)
	r.record(ctx, Observation{Metadata: delivery.metadata, Operation: OperationProcess, Outcome: outcome(callbackErr),
		Duration: duration, Disposition: result, Cause: cause, Err: callbackErr})
	var renewalErr error
	if renew != nil {
		<-renew.done
		renewalErr = renew.err
	}
	processingErr, suppressed := r.processingResult(ctx, callbackErr, renewalErr, cooperative)
	if suppressed {
		r.record(
			ctx,
			Observation{
				Metadata:    delivery.metadata,
				Operation:   terminalName(result),
				Outcome:     OutcomeSuppressed,
				Disposition: result,
				Cause:       cause,
				Err:         context.Cause(ctx),
			},
		)
		return nil, false
	}
	if processingErr != nil {
		r.record(ctx, Observation{Metadata: delivery.metadata, Operation: terminalName(result), Outcome: OutcomeSuppressed,
			Disposition: result, Cause: cause, Err: processingErr})
		return r.consumer.failure("delivery", processingErr),
			renew.recoverable(handlerErr, callbackContextCause, delivery.metadata.NumDelivered, maxDeliver)
	}
	operation, err := r.validateResult(result, delivery, maxDeliver, required)
	if err != nil {
		err = r.consumer.failure(OperationDisposition, err)
		r.record(ctx, Observation{Metadata: delivery.metadata, Operation: operation, Outcome: OutcomeSuppressed,
			Disposition: result, Cause: cause, Err: err})
		return err, false
	}
	// Admission is the linearization point. Forced shutdown after this lock is
	// released cannot cancel or reverse the admitted bounded operation.
	r.mu.Lock()
	r.syncStopLocked()
	err = context.Cause(ctx)
	stopped := r.service && r.shutdown != nil && err == r.shutdown
	r.mu.Unlock()
	if err != nil {
		r.record(ctx, Observation{Metadata: delivery.metadata, Operation: operation, Outcome: OutcomeSuppressed,
			Disposition: result, Cause: cause, Err: err})
		if stopped {
			return nil, false
		}
		return r.consumer.failure("terminal admission", err), false
	}
	return r.settle(ctx, message, delivery, result, operation)
}

// recoverable reports whether redelivery can repeat the processing that a
// failed renewal canceled. contextCause is the cancellation cause of the delivery
// context when the callback returned. The server does not redeliver after the last attempt.
func (w *renewal) recoverable(callbackErr, contextCause error, delivered uint64, maxDeliver int) bool {
	if w == nil || !w.interrupted || (maxDeliver > 0 && delivered >= uint64(maxDeliver)) {
		return false
	}
	return callbackErr == nil || (contextCause == w.err && isRenewalCancellation(callbackErr, w.err))
}

// NewTypedHandler adds one StageHandle wrapper. Other wrappers and joins
// can carry independent failures and must end the run.
func isRenewalCancellation(err, renewalErr error) bool {
	if stage, ok := err.(*broker.StageError); ok && stage.Stage == broker.StageHandle {
		err = stage.Cause
	}
	return err == context.Canceled || err == renewalErr
}

func (r *consumerRun) processingResult(ctx context.Context, callbackErr, renewalErr error, cooperative bool) (error, bool) {
	if !r.service {
		return errors.Join(callbackErr, renewalErr, context.Cause(ctx)), false
	}
	if cooperative {
		callbackErr = nil
	}
	r.mu.Lock()
	stopped := r.shutdown != nil && context.Cause(ctx) == r.shutdown
	r.mu.Unlock()
	if stopped {
		err := errors.Join(callbackErr, renewalErr)
		return err, err == nil
	}
	return errors.Join(callbackErr, renewalErr, context.Cause(ctx)), false
}

func (r *consumerRun) startRenewal(
	ctx context.Context, cancel context.CancelCauseFunc, message *nats.Msg, delivery *delivery, interval time.Duration,
) *renewal {
	worker := &renewal{stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(worker.done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-worker.stop:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			worker.mu.Lock()
			if worker.stopping || ctx.Err() != nil {
				worker.mu.Unlock()
				return
			}
			operation, finish := context.WithTimeout(ctx, r.consumer.config.OperationTimeout)
			worker.mu.Unlock()
			r.record(ctx, Observation{Metadata: delivery.metadata, Operation: OperationRenew, Outcome: OutcomeStarted})
			started := time.Now()
			err := message.InProgress(nats.Context(operation))
			finish()
			status := OutcomeConfirmed
			forced := err == context.Canceled && ctx.Err() == context.Canceled && context.Cause(r.work) != nil
			if err != nil {
				status = OutcomeUnknown
			}
			if forced {
				status = OutcomeCanceled
				err = context.Cause(r.work)
			}
			err = r.consumer.failure(OperationRenew, err)
			r.record(ctx, Observation{Metadata: delivery.metadata, Operation: OperationRenew, Outcome: status,
				Duration: time.Since(started), Err: err})
			if forced {
				return
			}
			if err != nil {
				cancel(err)
				worker.err = err
				// A derived delivery context can have its own earlier cancellation.
				worker.interrupted = context.Cause(ctx) == err && r.consumer.interruptedReply(err)
				return
			}
		}
	}()
	return worker
}

func (w *renewal) stopScheduling() {
	w.mu.Lock()
	w.stopping = true
	close(w.stop)
	w.mu.Unlock()
}

func (r *consumerRun) validateResult(
	result broker.Disposition, delivery *delivery, maxDeliver int, required requirements,
) (string, error) {
	switch value := result.(type) {
	case broker.Handled:
		return OperationAck, nil
	case broker.RetryAfter:
		if !required.redelivery {
			return OperationNak, fieldFailure("RedeliveryRequirement", "undeclared", errors.New("RedeliveryRequirement: undeclared"))
		}
		if value.Delay < 0 {
			return OperationNak, fieldFailure("RetryAfter.Delay", "must_not_be_negative", errors.New("RetryAfter.Delay: negative"))
		}
		// The server stores pending timestamps in signed Unix nanoseconds. Leave
		// the finite request budget before that representation's upper boundary.
		if value.Delay > 0 && value.Delay > time.Until(time.Unix(0, math.MaxInt64))-r.consumer.config.OperationTimeout {
			return OperationNak, fieldFailure("RetryAfter.Delay", "exceeds_timestamp_range",
				errors.New("RetryAfter.Delay: exceeds server timestamp range"),
			)
		}
		if maxDeliver > 0 && delivery.metadata.NumDelivered >= uint64(maxDeliver) {
			return OperationNak, fieldFailure("Consumer.MaxDeliver", "exhausted", errors.New("RetryAfter: Consumer.MaxDeliver exhausted"))
		}
		return OperationNak, nil
	case Terminate:
		if !required.termination {
			return OperationTerm, fieldFailure("TerminationRequirement", "undeclared", errors.New("TerminationRequirement: undeclared"))
		}
		return OperationTerm, nil
	case broker.Reject:
		if !required.rejection {
			return OperationTerm, fieldFailure("RejectRequirement", "undeclared", errors.New("RejectRequirement: undeclared"))
		}
		return OperationTerm, nil
	default:
		return OperationDisposition, fieldFailure("Disposition", "unsupported_disposition", fmt.Errorf("unsupported disposition %T", result))
	}
}

// settle reports whether the run can continue after an unconfirmed request.
func (r *consumerRun) settle(
	ctx context.Context, message *nats.Msg, delivery *delivery, result broker.Disposition, operation string,
) (err error, interrupted bool) {
	bounded, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.consumer.config.OperationTimeout)
	defer cancel()
	cause := dispositionCause(result)
	r.record(ctx, Observation{Metadata: delivery.metadata, Operation: operation, Outcome: OutcomeStarted, Disposition: result, Cause: cause})
	started := time.Now()
	switch value := result.(type) {
	case broker.Handled:
		err = message.AckSync(nats.Context(bounded))
	case broker.RetryAfter:
		err = message.NakWithDelay(value.Delay, nats.Context(bounded))
	case Terminate, broker.Reject:
		err = message.Term(nats.Context(bounded))
	}
	status := OutcomeConfirmed
	if err != nil {
		status = OutcomeUnknown
		interrupted = r.consumer.interruptedReply(err)
		err = r.consumer.failure(operation, errors.Join(err, cause))
	}
	r.record(ctx, Observation{Metadata: delivery.metadata, Operation: operation, Outcome: status,
		Duration: time.Since(started), Disposition: result, Cause: cause, Err: err})
	return err, interrupted
}

//nolint:gocritic // Pass detached observation metadata by value to the hook.
func (r *consumerRun) begin(ctx context.Context, info DeliveryInfo) (result context.Context) {
	result = ctx
	if r.consumer.config.Observer.Begin == nil || !r.observationEnabled() {
		return result
	}
	defer r.recoverObserver("begin")
	return r.consumer.config.Observer.Begin(ctx, info)
}

//nolint:gocritic // Each concurrent observer call receives its own event value.
func (r *consumerRun) record(ctx context.Context, event Observation) {
	if r.consumer.config.Observer.Record == nil || !r.observationEnabled() {
		return
	}
	event.Source = r.consumer.source()
	defer r.recoverObserver(event.Operation)
	r.consumer.config.Observer.Record(ctx, event)
}

func (r *consumerRun) observationEnabled() bool {
	r.observationMu.Lock()
	defer r.observationMu.Unlock()
	return len(r.observationErrors) == 0
}

func (r *consumerRun) recoverObserver(operation string) {
	if value := recover(); value != nil {
		r.observationMu.Lock()
		r.observationErrors = append(r.observationErrors, r.consumer.failure("observe", &ObserverPanicError{Operation: operation, Value: value}))
		r.observationMu.Unlock()
	}
}

func dispositionCause(result broker.Disposition) error {
	switch value := result.(type) {
	case broker.RetryAfter:
		return value.Cause
	case Terminate:
		return value.Cause
	case broker.Reject:
		return value.Cause
	}
	return nil
}

func terminalName(result broker.Disposition) string {
	switch result.(type) {
	case broker.Handled:
		return OperationAck
	case broker.RetryAfter:
		return OperationNak
	case Terminate, broker.Reject:
		return OperationTerm
	default:
		return OperationDisposition
	}
}
