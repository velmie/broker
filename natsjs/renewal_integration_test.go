package natsjs_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/velmie/broker"
	"github.com/velmie/broker/natsjs/v4"
)

func TestCallbackReturnJoinsActiveRenewalWithoutCancelingIt(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("callback_failure_%v", fail), func(t *testing.T) {
			nc, js, config := provision(t, testTimeout)
			config.OperationTimeout = 2 * time.Second
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			admitted, send, release, processed := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
			var renewalConfirmed, terminalConfirmed int
			config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
				if event.Operation == natsjs.OperationRenew && event.Outcome == natsjs.OutcomeStarted {
					close(admitted)
					<-send
				}
				if event.Operation == natsjs.OperationRenew && event.Outcome == natsjs.OutcomeConfirmed {
					renewalConfirmed++
				}
				if event.Operation == natsjs.OperationProcess && event.Outcome != natsjs.OutcomeStarted {
					close(processed)
				}
				if event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeConfirmed {
					terminalConfirmed++
					stop()
				}
			}
			cause := errors.New("application failure")
			h := broker.NewTypedHandler(broker.DecodeJSON[struct{}], func(context.Context, struct{}) error {
				<-release
				if fail {
					return cause
				}
				return nil
			},
				broker.WithKeepAlive(50*time.Millisecond),
				broker.WithKeepAlive(50*time.Millisecond), //nolint:gocritic // One worker for equal requirements.
			)
			result := startConsumer(t, nc, js, config, ctx, h, `{}`)
			receive(t, admitted)
			resume := pauseServer(t)
			close(send)
			close(release)
			receive(t, processed)
			select {
			case err := <-result:
				t.Fatalf("returned with renewal active: %v", err)
			default:
			}
			resume()
			err := receive(t, result)
			expectedCause := context.Canceled
			expectedTerminals := 1
			if fail {
				expectedCause = cause
				expectedTerminals = 0
			}
			if !errors.Is(err, expectedCause) {
				t.Fatalf("result: %v", err)
			}
			if renewalConfirmed != 1 {
				t.Fatalf("renewal confirmations=%d", renewalConfirmed)
			}
			if terminalConfirmed != expectedTerminals {
				t.Fatalf("terminal confirmations=%d", terminalConfirmed)
			}
		})
	}
}

func TestRenewalFailureCancelsWorkAndSuppressesAllResults(t *testing.T) {
	for _, disposition := range terminalResults() {
		t.Run(disposition.name, func(t *testing.T) {
			nc, js, config := provision(t, testTimeout)
			config.OperationTimeout = 200 * time.Millisecond
			admitted, send := make(chan struct{}), make(chan struct{})
			canceled := make(chan error, 1)
			suppressed := make(chan struct{}, 1)
			var terminals int
			config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
				if event.Operation == natsjs.OperationRenew && event.Outcome == natsjs.OutcomeStarted {
					close(admitted)
					<-send
				}
				if isTerminal(event.Operation) && event.Outcome == natsjs.OutcomeSuppressed {
					suppressed <- struct{}{}
				}
				if isTerminal(event.Operation) && event.Outcome == natsjs.OutcomeStarted {
					terminals++
				}
			}
			callbackCause := errors.New("independent callback failure")
			h := broker.NewHandler(func(work context.Context, _ broker.Delivery) (broker.Disposition, error) {
				<-work.Done()
				canceled <- context.Cause(work)
				if disposition.name == "handled" {
					return disposition.value, errors.Join(work.Err(), callbackCause)
				}
				return disposition.value, nil
			}, broker.WithKeepAlive(20*time.Millisecond), broker.WithRequirements(broker.RedeliveryRequirement{}, natsjs.TerminationRequirement{}))
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			result := startConsumer(t, nc, js, config, ctx, h, `{}`)
			receive(t, admitted)
			resume := pauseServer(t)
			close(send)
			if cause := receive(t, canceled); !errors.Is(cause, context.DeadlineExceeded) {
				t.Fatalf("work cancellation lost renewal cause: %v", cause)
			}
			receive(t, suppressed)
			resume()
			if disposition.name != "handled" {
				awaitReadback(t, func() error { return expectWaitingPull(js, &config) })
				stop()
			}
			err := receive(t, result)
			if terminals != 0 {
				t.Fatalf("result=%v terminals=%d", err, terminals)
			}
			if disposition.name == "handled" {
				if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, callbackCause) {
					t.Fatalf("independent callback cause lost: %v", err)
				}
			} else if !errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("renewal failure stopped the run: %v", err)
			}
			assertPending(t, js, config, 1)
		})
	}
}

func expectWaitingPull(js nats.JetStreamContext, config *natsjs.ConsumerConfig) error {
	info, err := js.ConsumerInfo(config.Stream, config.Consumer)
	if err != nil {
		return err
	}
	if info.NumWaiting == 0 {
		return errors.New("consumer is not receiving")
	}
	return nil
}

func TestForcedRenewalCancellationKeepsShutdownCause(t *testing.T) {
	nc, js, config := provision(t, testTimeout)
	config.Shutdown.Mode = broker.ShutdownCancel
	ctx, stop := context.WithCancelCause(context.Background())
	defer stop(context.Canceled)
	admitted, send := make(chan struct{}), make(chan struct{})
	var renewalOutcome string
	config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
		if event.Operation != natsjs.OperationRenew {
			return
		}
		if event.Outcome == natsjs.OutcomeStarted {
			close(admitted)
			<-send
		} else {
			renewalOutcome = event.Outcome
		}
	}
	h := broker.NewTypedHandler(broker.DecodeJSON[struct{}], func(work context.Context, _ struct{}) error {
		<-work.Done()
		return nil
	}, broker.WithKeepAlive(20*time.Millisecond))
	result := startConsumer(t, nc, js, config, ctx, h, `{}`)
	receive(t, admitted)
	resume := pauseServer(t)
	cause := errors.New("owner requested shutdown")
	stop(cause)
	close(send)
	err := receive(t, result)
	resume()
	if !errors.Is(err, cause) || errors.Is(err, context.DeadlineExceeded) || renewalOutcome != natsjs.OutcomeCanceled {
		t.Fatalf("shutdown attribution: %v, renewal=%s", err, renewalOutcome)
	}
	assertPending(t, js, config, 1)
}

func TestTerminalTimeoutIsUnknownWithoutOppositeAction(t *testing.T) {
	for _, disposition := range terminalResults() {
		t.Run(disposition.name, func(t *testing.T) {
			nc, js, config := provision(t, testTimeout)
			config.OperationTimeout = 200 * time.Millisecond
			admitted, send := make(chan struct{}), make(chan struct{})
			unknown := make(chan error, 1)
			attempts := make(chan uint64, 10)
			var commands int
			var log bytes.Buffer
			config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
				if !isTerminal(event.Operation) {
					return
				}
				if event.Outcome == natsjs.OutcomeStarted {
					commands++
					if commands == 1 {
						close(admitted)
						<-send
					}
				}
				if event.Outcome == natsjs.OutcomeUnknown {
					unknown <- event.Err
				}
			}
			h := broker.NewHandler(func(_ context.Context, delivery broker.Delivery) (broker.Disposition, error) {
				number := attempt(delivery)
				attempts <- number
				if number > 1 {
					return broker.Handled{}, nil
				}
				return disposition.value, nil
			},
				broker.WithRequirements(broker.AttemptsRequirement{}, broker.RedeliveryRequirement{}, natsjs.TerminationRequirement{}),
			).WithMiddleware(
				broker.LogProcessing(slog.New(slog.NewJSONHandler(&log, nil)), broker.ProcessingLogConfig{LogSuccess: true}),
			)
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			result := startConsumer(t, nc, js, config, ctx, h, `{}`)
			receive(t, admitted)
			resume := pauseServer(t)
			close(send)
			err := receive(t, unknown)
			resume()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("unknown outcome: %v", err)
			}
			expected := 1
			if disposition.name == "retry" {
				expected = 2
			}
			for number := 1; number <= expected; number++ {
				if got := receive(t, attempts); got != uint64(number) {
					t.Fatalf("attempt=%d, want %d", got, number)
				}
			}
			// The timed-out request may still reach the server. Readback proves
			// why the adapter must not claim rollback or issue an opposite action.
			awaitReadback(t, func() error {
				info, readErr := js.ConsumerInfo(config.Stream, config.Consumer)
				if readErr != nil {
					return readErr
				}
				if info.NumAckPending != 0 {
					return fmt.Errorf("pending=%d", info.NumAckPending)
				}
				return nil
			})
			stop()
			if err = receive(t, result); !errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("result: %v", err)
			}
			if commands != expected || len(attempts) != 0 {
				t.Fatalf("commands=%d additional attempts=%d", commands, len(attempts))
			}
			var record map[string]any
			if decodeErr := json.NewDecoder(&log).Decode(&record); decodeErr != nil {
				t.Fatalf("expected a processing record: %v", decodeErr)
			}
			outcome := map[string]string{"handled": "handled", "retry": "retry_requested", "terminate": "returned"}[disposition.name]
			if record["operation"] != "process" || record["outcome"] != outcome {
				t.Fatalf("processing log claimed transport outcome: %v", record)
			}
		})
	}
}
