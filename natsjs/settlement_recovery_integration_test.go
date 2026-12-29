package natsjs_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/velmie/broker"
	"github.com/velmie/broker/natsjs/v4"
)

// linkDialer opens connections whose traffic the test can discard or cut.
type linkDialer struct {
	blocked atomic.Bool
	mu      sync.Mutex
	current *link
}

type link struct {
	net.Conn
	discard    atomic.Bool
	holdRead   atomic.Bool
	resumeRead chan struct{}
}

func (l *link) Read(data []byte) (int, error) {
	n, err := l.Conn.Read(data)
	if n > 0 && l.holdRead.Swap(false) {
		<-l.resumeRead
	}
	return n, err
}

func (l *link) Write(data []byte) (int, error) {
	if l.discard.Load() {
		return len(data), nil
	}
	return l.Conn.Write(data)
}

func (d *linkDialer) Dial(network, address string) (net.Conn, error) {
	if d.blocked.Load() {
		return nil, errors.New("test link is down")
	}
	conn, err := net.DialTimeout(network, address, time.Second)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.current = &link{
		Conn:       conn,
		resumeRead: make(chan struct{}),
	}
	return d.current, nil
}

func (d *linkDialer) link() *link {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.current
}

func (d *linkDialer) cut(t *testing.T, nc *nats.Conn) {
	t.Helper()
	d.blocked.Store(true)
	waitUntil(t, func() bool {
		// A connection attempt may replace the link while the dialer is being blocked.
		if err := d.link().Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Error(err)
		}
		return !nc.IsConnected()
	})
}

func (d *linkDialer) restore() {
	d.blocked.Store(false)
}

type interruptedRun struct {
	dialer *linkDialer
	nc     *nats.Conn
	js     nats.JetStreamContext
	config natsjs.ConsumerConfig
}

// newInterruptedRun provisions a consumer that allows one pending delivery and
// connects the tested client through a controllable link.
func newInterruptedRun(t *testing.T, push bool, options ...nats.Option) *interruptedRun {
	t.Helper()
	dialer := &linkDialer{}
	nc := reconnectConnection(t, append(options, nats.SetCustomDialer(dialer))...)
	admin := reconnectConnection(t)
	js, config := provisionTopology(t, admin, nats.MemoryStorage, &nats.ConsumerConfig{
		AckWait:       time.Second,
		MaxAckPending: 1,
	})
	if push {
		config = provisionPush(t, js, config, "", false, time.Second)
	}
	config.OperationTimeout = 300 * time.Millisecond
	run := &interruptedRun{
		dialer: dialer,
		nc:     nc,
		js:     js,
		config: config,
	}
	if push {
		run.update(t, func(c *nats.ConsumerConfig) { c.MaxAckPending = 1 })
	}
	return run
}

func (r *interruptedRun) update(t *testing.T, change func(*nats.ConsumerConfig)) {
	t.Helper()
	info, err := r.js.ConsumerInfo(r.config.Stream, r.config.Consumer)
	if err != nil {
		t.Fatal(err)
	}
	change(&info.Config)
	if _, err = r.js.UpdateConsumer(r.config.Stream, &info.Config); err != nil {
		t.Fatal(err)
	}
}

func (r *interruptedRun) start(t *testing.T, push bool, handler broker.Handler) (stop context.CancelFunc, result <-chan error) {
	t.Helper()
	create := natsjs.NewPullConsumer
	if push {
		create = natsjs.NewPushConsumer
	}
	consumer, err := create(r.nc, r.config)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	done := make(chan error, 1)
	go func() { done <- consumer.RunService(ctx, handler) }()
	return stop, done
}

func (r *interruptedRun) publish(t *testing.T, bodies ...string) {
	t.Helper()
	for _, body := range bodies {
		if _, err := r.js.Publish(r.config.Subjects[0], []byte(body)); err != nil {
			t.Fatal(err)
		}
	}
}

func (r *interruptedRun) assertSettled(t *testing.T, sequence uint64) {
	t.Helper()
	info, err := r.js.ConsumerInfo(r.config.Stream, r.config.Consumer)
	if err != nil || info.NumAckPending != 0 || info.AckFloor.Stream != sequence {
		t.Fatalf("progress: %+v, %v", info, err)
	}
}

func attempt(delivery broker.Delivery) uint64 {
	return delivery.(broker.AttemptReader).Attempt().Number
}

func TestRunServiceContinuesAfterInterruptedSettlement(t *testing.T) {
	for _, tc := range []struct {
		name      string
		push      bool
		options   []nats.Option
		interrupt func(*testing.T, *interruptedRun)
		want      error
	}{
		{
			name:      "pull request lost",
			interrupt: func(_ *testing.T, r *interruptedRun) { r.dialer.link().discard.Store(true) },
			want:      context.DeadlineExceeded,
		},
		{
			name:      "push request lost",
			push:      true,
			interrupt: func(_ *testing.T, r *interruptedRun) { r.dialer.link().discard.Store(true) },
			want:      context.DeadlineExceeded,
		},
		{
			name:      "pull disconnected",
			options:   []nats.Option{nats.ReconnectBufSize(-1)},
			interrupt: func(t *testing.T, r *interruptedRun) { r.dialer.cut(t, r.nc) },
			want:      nats.ErrReconnectBufExceeded,
		},
		{
			name:      "push disconnected",
			push:      true,
			options:   []nats.Option{nats.ReconnectBufSize(-1)},
			interrupt: func(t *testing.T, r *interruptedRun) { r.dialer.cut(t, r.nc) },
			want:      nats.ErrReconnectBufExceeded,
		},
		{
			name:      "reconnect forced",
			interrupt: forceReconnectAfterRequest,
			want:      nats.ErrConnectionClosed,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := newInterruptedRun(t, tc.push, tc.options...)
			unknown := make(chan error, 10)
			run.config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
				if event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeUnknown {
					unknown <- event.Err
				}
			}
			calls := make(chan string, 10)
			handler := broker.NewHandler(func(_ context.Context, delivery broker.Delivery) (broker.Disposition, error) {
				if attempt(delivery) == 1 && string(delivery.Message().Body) == "first" {
					tc.interrupt(t, run)
				}
				calls <- string(delivery.Message().Body)
				return broker.Handled{}, nil
			}, broker.WithRequirements(broker.AttemptsRequirement{}))
			run.publish(t, "first", "second")
			stop, result := run.start(t, tc.push, handler)

			if err := receive(t, unknown); !errors.Is(err, tc.want) {
				t.Fatalf("observed acknowledgment failure: %v, want %v", err, tc.want)
			}
			run.dialer.cut(t, run.nc)
			run.dialer.restore()
			for _, want := range []string{"first", "first", "second"} {
				if got := receive(t, calls); got != want {
					t.Fatalf("handled %q, want %q", got, want)
				}
			}
			waitUntil(t, func() bool {
				info, err := run.js.ConsumerInfo(run.config.Stream, run.config.Consumer)
				return err == nil && info.AckFloor.Stream == 2
			})
			stop()
			if err := receive(t, result); err != nil {
				t.Fatalf("stop after recovery: %v", err)
			}
			run.assertSettled(t, 2)
		})
	}
}

// forceReconnectAfterRequest loses the next request and reconnects while the
// client waits for its response.
func forceReconnectAfterRequest(t *testing.T, r *interruptedRun) {
	t.Helper()
	afterRequest(r, func() {
		if err := r.nc.ForceReconnect(); err != nil {
			t.Error(err)
		}
	})
}

// afterRequest loses the next request and calls action while the client waits
// for its response.
func afterRequest(r *interruptedRun, action func()) {
	r.dialer.link().discard.Store(true)
	sent := r.nc.Stats().OutMsgs
	go func() {
		for r.nc.Stats().OutMsgs == sent {
			time.Sleep(time.Millisecond)
		}
		action()
	}()
}

func TestPushConsumerReconnectNeedsNoLookup(t *testing.T) {
	run := newInterruptedRun(t, true)
	admin := reconnectConnection(t)
	lookups, err := admin.SubscribeSync("$JS.API.CONSUMER.INFO." + run.config.Stream + "." + run.config.Consumer)
	if err != nil {
		t.Fatal(err)
	}
	if err = admin.Flush(); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{}, 1)
	confirmed := make(chan struct{}, 1)
	var idle atomic.Int32
	run.config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
		switch {
		case event.Operation == natsjs.OperationStartup:
			started <- struct{}{}
		case event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeConfirmed:
			confirmed <- struct{}{}
		case event.Operation == natsjs.OperationFetch && event.Outcome == natsjs.OutcomeIdle:
			idle.Add(1)
		}
	}
	stop, result := run.start(t, true, broker.NewHandler(func(context.Context, broker.Delivery) (broker.Disposition, error) {
		return broker.Handled{}, nil
	}))
	receive(t, started)
	run.dialer.cut(t, run.nc)
	run.dialer.restore()
	waitUntil(t, run.nc.IsConnected)
	run.publish(t, "order")
	receive(t, confirmed)
	receives := idle.Load()
	waitUntil(t, func() bool { return idle.Load() > receives })
	stop()
	if err = receive(t, result); err != nil {
		t.Fatal(err)
	}
	if err = admin.Flush(); err != nil {
		t.Fatal(err)
	}
	if pending, _, pendingErr := lookups.Pending(); pendingErr != nil || pending != 1 {
		t.Fatalf("lookups=%d, want only the startup one: %v", pending, pendingErr)
	}
}

func TestRunServiceContinuesAfterInterruptedRenewal(t *testing.T) {
	run := newInterruptedRun(t, false)
	unknown := make(chan error, 10)
	confirmed := make(chan struct{}, 10)
	run.config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
		switch {
		case event.Operation == natsjs.OperationRenew && event.Outcome == natsjs.OutcomeUnknown:
			unknown <- event.Err
		case event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeConfirmed:
			confirmed <- struct{}{}
		}
	}
	var calls atomic.Int32
	// The typed handler wraps the cancellation returned by its callback.
	handler := broker.NewTypedHandler(broker.DecodeJSON[struct{}], func(ctx context.Context, _ struct{}) error {
		if calls.Add(1) > 1 {
			return nil
		}
		run.dialer.link().discard.Store(true)
		<-ctx.Done()
		return ctx.Err()
	}, broker.WithKeepAlive(50*time.Millisecond))
	run.publish(t, `{}`)
	stop, result := run.start(t, false, handler)

	if err := receive(t, unknown); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("observed renewal failure: %v", err)
	}
	run.dialer.cut(t, run.nc)
	run.dialer.restore()
	receive(t, confirmed)
	stop()
	if err := receive(t, result); err != nil {
		t.Fatalf("stop after recovery: %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("calls=%d, want 2", calls.Load())
	}
	run.assertSettled(t, 1)
}

func TestRunServiceRetainsIndependentDeliveryCancellationDuringRenewal(t *testing.T) {
	run := newInterruptedRun(t, false)
	independent := errors.New("delivery context expired")
	var cancelDelivery context.CancelCauseFunc
	run.config.Observer.Begin = func(ctx context.Context, _ natsjs.DeliveryInfo) context.Context {
		var delivery context.Context
		delivery, cancelDelivery = context.WithCancelCause(ctx)
		return delivery
	}
	run.config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
		if event.Operation == natsjs.OperationRenew && event.Outcome == natsjs.OutcomeUnknown {
			// The derived context stops before the renewal can cancel its parent.
			cancelDelivery(independent)
			run.dialer.link().discard.Store(false)
		}
	}
	calls := 0
	handler := broker.NewHandler(
		func(ctx context.Context, _ broker.Delivery) (broker.Disposition, error) {
			calls++
			if calls > 1 {
				return nil, errors.New("unexpected redelivery")
			}
			run.dialer.link().discard.Store(true)
			<-ctx.Done()
			return broker.Handled{}, nil
		},
		broker.WithKeepAlive(50*time.Millisecond),
	)
	run.publish(t, "order")
	_, result := run.start(t, false, handler)
	err := receive(t, result)
	if calls != 1 || !errors.Is(err, independent) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want independent cancellation and renewal timeout on the first attempt, calls=%d, result=%v", calls, err)
	}
}

func TestRunServiceStopsOnCancellationBeforeRenewalFailure(t *testing.T) {
	run := newInterruptedRun(t, false)
	failed := make(chan struct{})
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	var returning atomic.Bool
	run.config.Observer.Begin = func(ctx context.Context, _ natsjs.DeliveryInfo) context.Context {
		return &renewalRaceContext{
			Context:   ctx,
			returning: &returning,
			release:   release,
		}
	}
	run.config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
		switch {
		case event.Operation == natsjs.OperationRenew && event.Outcome == natsjs.OutcomeUnknown:
			run.dialer.link().discard.Store(false)
			close(failed)
			<-resume
		case event.Operation == natsjs.OperationProcess && event.Outcome == natsjs.OutcomeFailed:
			release()
		}
	}
	var calls atomic.Int32
	repeated := make(chan error, 1)
	handler := broker.NewTypedHandler(broker.DecodeJSON[struct{}], func(ctx context.Context, _ struct{}) error {
		if calls.Add(1) > 1 {
			repeated <- errors.New("callback repeated")
			return nil
		}
		run.dialer.link().discard.Store(true)
		<-failed
		own, cancel := context.WithCancel(ctx)
		cancel()
		returning.Store(true)
		return own.Err()
	}, broker.WithKeepAlive(50*time.Millisecond))
	run.publish(t, `{}`)
	_, result := run.start(t, false, handler)
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("result: %v, want the callback and renewal errors", err)
		}
	case err := <-repeated:
		t.Fatal(err)
	case <-time.After(testTimeout):
		t.Fatal("run did not stop")
	}
}

func TestRunServiceLookupInterruptedByReconnect(t *testing.T) {
	run := newInterruptedRun(t, false)
	interrupted := make(chan error, 10)
	confirmed := make(chan struct{}, 1)
	run.config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
		switch {
		case event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeUnknown:
			// The next request is the consumer lookup.
			forceReconnectAfterRequest(t, run)
		case event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeConfirmed:
			confirmed <- struct{}{}
		case event.Operation == natsjs.OperationFetch &&
			(event.Outcome == natsjs.OutcomeInterrupted || event.Outcome == natsjs.OutcomeFailed):
			interrupted <- event.Err
		}
	}
	handler := broker.NewHandler(func(_ context.Context, delivery broker.Delivery) (broker.Disposition, error) {
		if attempt(delivery) == 1 {
			run.dialer.link().discard.Store(true)
		}
		return broker.Handled{}, nil
	}, broker.WithRequirements(broker.AttemptsRequirement{}))
	run.publish(t, "order")
	stop, result := run.start(t, false, handler)
	if err := receive(t, interrupted); !errors.Is(err, nats.ErrConnectionClosed) {
		t.Fatalf("lookup failure: %v, want %v", err, nats.ErrConnectionClosed)
	}
	select {
	case <-confirmed:
	case err := <-result:
		t.Fatalf("run stopped: %v", err)
	case <-time.After(testTimeout):
		t.Fatal("message was not settled")
	}
	stop()
	if err := receive(t, result); err != nil {
		t.Fatalf("stop after recovery: %v", err)
	}
	run.assertSettled(t, 1)
}

func TestRunServiceStopsWhenConnectionClosesDuringLookup(t *testing.T) {
	run := newInterruptedRun(t, false)
	fetches := make(chan string, 10)
	run.config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
		switch {
		case event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeUnknown:
			afterRequest(run, run.nc.Close)
		case event.Operation == natsjs.OperationFetch && event.Outcome != natsjs.OutcomeIdle:
			fetches <- event.Outcome
		}
	}
	handler := broker.NewHandler(func(context.Context, broker.Delivery) (broker.Disposition, error) {
		run.dialer.link().discard.Store(true)
		return broker.Handled{}, nil
	})
	run.publish(t, "order")
	_, result := run.start(t, false, handler)
	if err := receive(t, result); !errors.Is(err, nats.ErrConnectionClosed) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want the ACK timeout and the closed connection, got %v", err)
	}
	for _, want := range []string{natsjs.OutcomeSucceeded, natsjs.OutcomeFailed} {
		if got := receive(t, fetches); got != want {
			t.Fatalf("fetch outcome %q, want %q", got, want)
		}
	}
}

func TestRunServiceStopsWhileSettlementRecovers(t *testing.T) {
	run := newInterruptedRun(t, false)
	var acknowledgment error
	recovering := make(chan struct{}, 10)
	run.config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
		switch {
		case event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeUnknown:
			acknowledgment = event.Err
		case event.Operation == natsjs.OperationFetch && event.Outcome == natsjs.OutcomeInterrupted:
			recovering <- struct{}{}
		}
	}
	handler := broker.NewHandler(func(context.Context, broker.Delivery) (broker.Disposition, error) {
		run.dialer.link().discard.Store(true)
		return broker.Handled{}, nil
	})
	run.publish(t, "order")
	stop, result := run.start(t, false, handler)
	receive(t, recovering)
	stop()
	if err := receive(t, result); err != nil {
		t.Fatalf("stop during outage: %v", err)
	}
	if !errors.Is(acknowledgment, context.DeadlineExceeded) {
		t.Fatalf("observed acknowledgment failure: %v", acknowledgment)
	}
	assertPending(t, run.js, run.config, 1)
}

func TestRunServiceStopsOnPermanentSettlementFailure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		push  bool
		cause func(*interruptedRun) error
		want  error
	}{
		{
			name:  "pull consumer deleted",
			cause: func(r *interruptedRun) error { return r.js.DeleteConsumer(r.config.Stream, r.config.Consumer) },
			want:  nats.ErrConsumerNotFound,
		},
		{
			name:  "push consumer deleted",
			push:  true,
			cause: func(r *interruptedRun) error { return r.js.DeleteConsumer(r.config.Stream, r.config.Consumer) },
			want:  nats.ErrConsumerNotFound,
		},
		{
			name: "connection closed",
			cause: func(r *interruptedRun) error {
				r.nc.Close()
				return nil
			},
			want: nats.ErrConnectionClosed,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := newInterruptedRun(t, tc.push)
			handler := broker.NewHandler(func(context.Context, broker.Delivery) (broker.Disposition, error) {
				return broker.Handled{}, tc.cause(run)
			})
			run.publish(t, "order")
			_, result := run.start(t, tc.push, handler)
			if err := receive(t, result); !errors.Is(err, tc.want) {
				t.Fatalf("result: %v, want %v", err, tc.want)
			}
		})
	}
}

func TestRunServiceReportsDeniedRepliesOnConnection(t *testing.T) {
	url := startConfiguredServer(t, restrictedServer)
	for _, operation := range []string{natsjs.OperationAck, natsjs.OperationRenew} {
		t.Run(operation, func(t *testing.T) {
			denied := make(chan error, 4)
			nc := connectConfigured(
				t,
				url,
				"worker",
				nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
					denied <- err
				}),
			)
			js, config := provisionTopology(t, nc, nats.MemoryStorage, &nats.ConsumerConfig{
				AckWait: 500 * time.Millisecond,
			})
			config.OperationTimeout = 300 * time.Millisecond
			var options []broker.HandlerOption
			if operation == natsjs.OperationRenew {
				options = append(options, broker.WithKeepAlive(50*time.Millisecond))
			}
			handler := broker.NewHandler(func(ctx context.Context, _ broker.Delivery) (broker.Disposition, error) {
				if operation == natsjs.OperationRenew {
					<-ctx.Done()
				}
				return broker.Handled{}, nil
			}, options...)
			err := receive(t, startServiceConsumer(t, nc, js, config, t.Context(), handler))
			if !failedOperation(err, operation) || errors.Is(err, nats.ErrPermissionViolation) || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("denied %s: %v", operation, err)
			}
			for range 2 {
				if cause := receive(t, denied); !errors.Is(cause, nats.ErrPermissionViolation) {
					t.Fatalf("want asynchronous permission violation, got %T", cause)
				}
			}
		})
	}
}

func TestRunServiceStopsOnDeniedAcknowledgmentsOfSharedConnection(t *testing.T) {
	nc := connectConfigured(t, startConfiguredServer(t, restrictedServer), "worker")
	js, err := nc.JetStream(nats.MaxWait(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	first := make(chan struct{}, 10)
	results := make(chan error, 2)
	for _, name := range []string{"FIRST", "SECOND"} {
		subject := name + ".orders"
		if _, err = js.AddStream(&nats.StreamConfig{
			Name:     name,
			Subjects: []string{subject},
			Storage:  nats.MemoryStorage,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err = js.AddConsumer(name, &nats.ConsumerConfig{
			Durable:       "worker",
			FilterSubject: subject,
			AckPolicy:     nats.AckExplicitPolicy,
			AckWait:       500 * time.Millisecond,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err = js.Publish(subject, []byte("order")); err != nil {
			t.Fatal(err)
		}
		consumer, newErr := natsjs.NewConsumer(nc, natsjs.ConsumerConfig{
			Stream:           name,
			Consumer:         "worker",
			Subjects:         []string{subject},
			FetchTimeout:     100 * time.Millisecond,
			OperationTimeout: 300 * time.Millisecond,
			Observer: natsjs.Observer{Record: func(_ context.Context, event natsjs.Observation) {
				if event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeStarted {
					first <- struct{}{}
				}
			}},
		})
		if newErr != nil {
			t.Fatal(newErr)
		}
		go func() {
			results <- consumer.RunService(t.Context(), broker.NewHandler(
				func(context.Context, broker.Delivery) (broker.Disposition, error) { return broker.Handled{}, nil },
			))
		}()
		// Overlap both requests on the borrowed connection.
		receive(t, first)
	}
	for range 2 {
		if err = receive(t, results); !failedOperation(err, natsjs.OperationAck) || errors.Is(err, nats.ErrPermissionViolation) {
			t.Fatalf("denied acknowledgment: %v", err)
		}
	}
}

func TestRunServiceIgnoresOtherPermissionViolations(t *testing.T) {
	dialer := &linkDialer{}
	denied := make(chan error, 1)
	nc := connectConfigured(
		t,
		startConfiguredServer(t, restrictedServer),
		"publisher",
		nats.SetCustomDialer(dialer),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			denied <- err
		}),
	)
	js, config := provisionTopology(t, nc, nats.MemoryStorage, &nats.ConsumerConfig{
		AckWait: 500 * time.Millisecond,
	})
	config.OperationTimeout = 300 * time.Millisecond
	if err := nc.Publish("restricted.orders", nil); err != nil {
		t.Fatal(err)
	}
	if err := receive(t, denied); !errors.Is(err, nats.ErrPermissionViolation) {
		t.Fatalf("want unrelated permission violation, got %T", err)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
		if event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeUnknown {
			dialer.link().discard.Store(false)
		}
		if event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeConfirmed {
			stop()
		}
	}
	handler := broker.NewHandler(func(_ context.Context, delivery broker.Delivery) (broker.Disposition, error) {
		dialer.link().discard.Store(attempt(delivery) == 1)
		return broker.Handled{}, nil
	}, broker.WithRequirements(broker.AttemptsRequirement{}))
	if err := receive(t, startServiceConsumer(t, nc, js, config, ctx, handler)); err != nil {
		t.Fatalf("unrelated permission violation stopped the run: %v", err)
	}
}

func TestRunStopsOnUnroutedAcknowledgments(t *testing.T) {
	url := startConfiguredServer(t, unroutedAckServer)
	admin := connectConfigured(t, url, "admin")
	worker := connectConfigured(t, url, "worker")
	for _, tc := range []struct {
		name       string
		service    bool
		keepAlive  bool
		maxDeliver int
		operation  string
		messages   int
		calls      int32
		// pauses is the number of pauses before receiving again.
		pauses time.Duration
	}{
		{
			name:       "run settlement",
			maxDeliver: -1,
			operation:  natsjs.OperationAck,
			messages:   3,
			calls:      2,
			pauses:     1,
		},
		{
			name:       "service settlement",
			service:    true,
			maxDeliver: -1,
			operation:  natsjs.OperationAck,
			messages:   3,
			calls:      2,
			pauses:     1,
		},
		{
			name:       "service renewal",
			service:    true,
			keepAlive:  true,
			maxDeliver: -1,
			operation:  natsjs.OperationRenew,
			messages:   3,
			calls:      2,
			pauses:     1,
		},
		{
			name:       "service renewal of the last attempt",
			service:    true,
			keepAlive:  true,
			maxDeliver: 1,
			operation:  natsjs.OperationRenew,
			messages:   1,
			calls:      1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			js, config := provisionTopology(t, admin, nats.MemoryStorage, &nats.ConsumerConfig{
				AckWait:    300 * time.Millisecond,
				MaxDeliver: tc.maxDeliver,
			})
			for range tc.messages {
				if _, err := js.Publish(config.Subjects[0], []byte("order")); err != nil {
					t.Fatal(err)
				}
			}
			consumer, err := natsjs.NewConsumer(worker, config)
			if err != nil {
				t.Fatal(err)
			}
			var options []broker.HandlerOption
			if tc.keepAlive {
				options = append(options, broker.WithKeepAlive(20*time.Millisecond))
			}
			var calls atomic.Int32
			handler := broker.NewHandler(func(ctx context.Context, _ broker.Delivery) (broker.Disposition, error) {
				calls.Add(1)
				if tc.keepAlive {
					<-ctx.Done()
				}
				return broker.Handled{}, ctx.Err()
			}, options...)
			run := consumer.Run
			if tc.service {
				run = consumer.RunService
			}
			ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
			defer cancel()
			started := time.Now()
			err = run(ctx, handler)
			if !errors.Is(err, nats.ErrNoResponders) || !failedOperation(err, tc.operation) || ctx.Err() != nil {
				t.Fatalf("unrouted %s: %v", tc.operation, err)
			}
			if calls.Load() != tc.calls || time.Since(started) < tc.pauses*250*time.Millisecond {
				t.Fatalf("calls=%d, want %d; elapsed %s", calls.Load(), tc.calls, time.Since(started))
			}
		})
	}
}

func TestRunServiceResetsAfterConfirmedSettlement(t *testing.T) {
	for _, disposition := range terminalResults() {
		t.Run(disposition.name, func(t *testing.T) {
			run := newInterruptedRun(t, false)
			run.config.OperationTimeout = 150 * time.Millisecond
			run.update(t, func(c *nats.ConsumerConfig) {
				c.MaxAckPending = 6
				c.AckWait = time.Minute
			})
			run.publish(t, "lost", "confirmed", "lost", "lost", "unexpected", "unexpected")
			var unknown []error
			run.config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
				if isTerminal(event.Operation) && event.Outcome == natsjs.OutcomeUnknown {
					run.dialer.link().discard.Store(false)
					unknown = append(unknown, event.Err)
				}
			}
			handler := broker.NewHandler(
				func(_ context.Context, delivery broker.Delivery) (broker.Disposition, error) {
					if string(delivery.Message().Body) == "confirmed" {
						return disposition.value, nil
					}
					run.dialer.link().discard.Store(true)
					return broker.Handled{}, nil
				},
				broker.WithRequirements(broker.RedeliveryRequirement{}, natsjs.TerminationRequirement{}),
			)
			_, result := run.start(t, false, handler)
			err := receive(t, result)
			if len(unknown) != 3 || errors.Is(err, unknown[0]) || !errors.Is(err, unknown[1]) || !errors.Is(err, unknown[2]) {
				t.Fatalf("want only the two failures after confirmation, observed %d failures, result %v", len(unknown), err)
			}
		})
	}
}

func TestRunServiceKeepsUnconfirmedSettlementAcrossReceiveRecovery(t *testing.T) {
	run := newInterruptedRun(t, false)
	run.update(t, func(c *nats.ConsumerConfig) {
		c.MaxAckPending = 3
		c.AckWait = time.Minute
	})
	run.publish(t, "first", "second", "unexpected")
	var unknown []error
	var interrupted bool
	run.config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
		switch {
		case event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeUnknown:
			unknown = append(unknown, event.Err)
			// Lose the first lookup too, then force a reconnect before the next lookup.
			if len(unknown) > 1 {
				run.dialer.link().discard.Store(false)
			}
		case event.Operation == natsjs.OperationFetch && event.Outcome == natsjs.OutcomeInterrupted:
			if !interrupted {
				interrupted = true
				if err := run.nc.ForceReconnect(); err != nil {
					t.Error(err)
				}
			}
		}
	}
	handler := broker.NewHandler(func(_ context.Context, delivery broker.Delivery) (broker.Disposition, error) {
		if string(delivery.Message().Body) == "unexpected" {
			return nil, errors.New("admitted a third callback")
		}
		run.dialer.link().discard.Store(true)
		return broker.Handled{}, nil
	})
	_, result := run.start(t, false, handler)
	err := receive(t, result)
	if !interrupted || run.nc.Stats().Reconnects == 0 || len(unknown) != 2 || !errors.Is(err, unknown[0]) || !errors.Is(err, unknown[1]) {
		t.Fatalf("want both ACK failures across a failed lookup and reconnect, interrupted=%t, result=%v", interrupted, err)
	}
}

func TestRunServiceBoundsUnconfirmedDeliveries(t *testing.T) {
	const (
		batch    = 4
		messages = 16
	)
	for _, tc := range []struct {
		name          string
		batchSize     int
		maxDeliver    int
		wantDelivered uint64
	}{
		{
			name:          "single",
			batchSize:     1,
			maxDeliver:    -1,
			wantDelivered: 2,
		},
		{
			name:          "batch then single",
			batchSize:     batch,
			maxDeliver:    -1,
			wantDelivered: batch + 1,
		},
		{
			name:          "last attempt",
			batchSize:     batch,
			maxDeliver:    1,
			wantDelivered: 2,
		},
		{
			name:          "finite redelivery",
			batchSize:     batch,
			maxDeliver:    3,
			wantDelivered: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := newInterruptedRun(t, false)
			run.config.BatchSize = tc.batchSize
			run.config.OperationTimeout = 150 * time.Millisecond
			run.update(t, func(c *nats.ConsumerConfig) {
				c.MaxDeliver = tc.maxDeliver
				c.MaxAckPending = messages
				c.AckWait = time.Minute
			})
			for range messages {
				run.publish(t, "order")
			}
			var unknown []error
			run.config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
				if event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeUnknown {
					unknown = append(unknown, event.Err)
					run.dialer.link().discard.Store(false)
				}
			}
			calls := 0
			handler := broker.NewHandler(func(context.Context, broker.Delivery) (broker.Disposition, error) {
				calls++
				run.dialer.link().discard.Store(true)
				return broker.Handled{}, nil
			})
			_, result := run.start(t, false, handler)
			err := receive(t, result)
			if calls != 2 || len(unknown) != 2 {
				t.Fatalf("callbacks=%d, unknown=%d, want two of each. Result %v", calls, len(unknown), err)
			}
			for _, cause := range unknown {
				if !errors.Is(cause, context.DeadlineExceeded) || !failedOperation(cause, natsjs.OperationAck) || !errors.Is(err, cause) {
					t.Fatalf("result %v must retain each original ACK timeout, observed %v", err, cause)
				}
			}
			info, err := run.js.ConsumerInfo(run.config.Stream, run.config.Consumer)
			if err != nil {
				t.Fatal(err)
			}
			if info.Delivered.Consumer != tc.wantDelivered {
				t.Fatalf("server delivered %d messages, want %d", info.Delivered.Consumer, tc.wantDelivered)
			}
		})
	}
}

func TestRunServiceLeavesInterruptedBatchToJetStream(t *testing.T) {
	const batch = 3
	run := newInterruptedRun(t, false)
	run.config.BatchSize = batch
	run.update(t, func(c *nats.ConsumerConfig) {
		c.MaxAckPending = batch
		c.AckWait = 500 * time.Millisecond
	})
	run.publish(t, "first", "second", "third")
	peer, err := run.js.PullSubscribe(
		run.config.Subjects[0],
		run.config.Consumer,
		nats.Bind(run.config.Stream, run.config.Consumer),
		nats.SkipConsumerLookup(),
		nats.ManualAck(),
		nats.AckExplicit(),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := peer.Unsubscribe(); err != nil {
			t.Error(err)
		}
	}()

	// Hold the first worker at the failed ACK until the peer settles all three redeliveries.
	unknown := make(chan error, batch)
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	run.config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
		if event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeUnknown {
			run.dialer.link().discard.Store(false)
			unknown <- event.Err
			<-resume
		}
	}
	var calls []string
	handler := broker.NewHandler(func(_ context.Context, delivery broker.Delivery) (broker.Disposition, error) {
		calls = append(calls, string(delivery.Message().Body))
		run.dialer.link().discard.Store(len(calls) == 1)
		return broker.Handled{}, nil
	})
	stop, result := run.start(t, false, handler)
	if cause := receive(t, unknown); !errors.Is(cause, context.DeadlineExceeded) {
		t.Fatalf("first acknowledgment: %v", cause)
	}
	for pending := batch; pending > 0; {
		messages, fetchErr := peer.Fetch(pending, nats.MaxWait(testTimeout))
		if fetchErr != nil {
			t.Fatal(fetchErr)
		}
		for _, message := range messages {
			metadata, metaErr := message.Metadata()
			if metaErr != nil || metadata.NumDelivered != 2 {
				t.Fatalf("peer expected redelivery, got %v, %v", metadata, metaErr)
			}
			if ackErr := message.AckSync(nats.AckWait(testTimeout)); ackErr != nil {
				t.Fatal(ackErr)
			}
		}
		pending -= len(messages)
	}
	run.assertSettled(t, batch)
	run.publish(t, "fresh")
	release()
	waitUntil(t, func() bool {
		info, readErr := run.js.ConsumerInfo(run.config.Stream, run.config.Consumer)
		return readErr == nil && info.AckFloor.Stream == batch+1
	})
	stop()
	if err := receive(t, result); err != nil || !slices.Equal(calls, []string{"first", "fresh"}) {
		t.Fatalf("callbacks=%v, result=%v, want only first and fresh", calls, err)
	}
}

func TestRunServiceContinuesAfterLostAckResponse(t *testing.T) {
	run := newInterruptedRun(t, false)
	link := run.dialer.link()
	release := sync.OnceFunc(func() { close(link.resumeRead) })
	defer release()
	unknown := make(chan error, 2)
	confirmed := make(chan struct{}, 2)
	run.config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
		switch {
		case event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeUnknown:
			unknown <- event.Err
		case event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeConfirmed:
			confirmed <- struct{}{}
		}
	}
	var calls []string
	handler := broker.NewHandler(func(_ context.Context, delivery broker.Delivery) (broker.Disposition, error) {
		calls = append(calls, string(delivery.Message().Body))
		if len(calls) == 1 {
			link.holdRead.Store(true)
		}
		return broker.Handled{}, nil
	})
	run.publish(t, "first", "second")
	stop, result := run.start(t, false, handler)
	if cause := receive(t, unknown); !errors.Is(cause, context.DeadlineExceeded) {
		t.Fatalf("lost response: %v", cause)
	}
	// The separate admin connection sees the committed ACK before the client reads the reply.
	run.assertSettled(t, 1)
	release()
	receive(t, confirmed)
	stop()
	if err := receive(t, result); err != nil || !slices.Equal(calls, []string{"first", "second"}) || len(unknown) != 0 {
		t.Fatalf("callbacks=%v, result=%v, want each delivery once", calls, err)
	}
	run.assertSettled(t, 2)
}

func TestRunServiceContinuesAfterLastInterruptedSettlement(t *testing.T) {
	run := newInterruptedRun(t, false)
	run.update(t, func(c *nats.ConsumerConfig) { c.MaxDeliver = 1 })
	run.config.Observer.Record = func(_ context.Context, event natsjs.Observation) {
		if event.Operation == natsjs.OperationAck && event.Outcome == natsjs.OutcomeUnknown {
			run.dialer.link().discard.Store(false)
		}
	}
	calls := make(chan string, 10)
	stop, result := run.start(t, false, broker.NewHandler(
		func(_ context.Context, delivery broker.Delivery) (broker.Disposition, error) {
			body := string(delivery.Message().Body)
			run.dialer.link().discard.Store(body == "first")
			calls <- body
			return broker.Handled{}, nil
		},
	))
	run.publish(t, "first", "second")
	for _, want := range []string{"first", "second"} {
		if got := receive(t, calls); got != want {
			t.Fatalf("handled %q, want %q", got, want)
		}
	}
	waitUntil(t, func() bool {
		info, err := run.js.ConsumerInfo(run.config.Stream, run.config.Consumer)
		return err == nil && info.NumAckPending == 0
	})
	stop()
	if err := receive(t, result); err != nil {
		t.Fatal(err)
	}
}

// renewalRaceContext lets renewal cancel the delivery after Err has sampled
// a live context but before the caller can read its cancellation cause.
type renewalRaceContext struct {
	context.Context
	returning *atomic.Bool
	release   func()
}

func (c *renewalRaceContext) Err() error {
	err := c.Context.Err()
	if err == nil && c.returning.Swap(false) {
		c.release()
		<-c.Done()
	}
	return err
}

func failedOperation(err error, operation string) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		return slices.ContainsFunc(joined.Unwrap(), func(cause error) bool { return failedOperation(cause, operation) })
	}
	if native, ok := err.(*natsjs.OperationError); ok && native.Operation == operation {
		return true
	}
	cause := errors.Unwrap(err)
	return cause != nil && failedOperation(cause, operation)
}

const (
	// restrictedServer denies one kind of publication to each user.
	restrictedServer = `port: 4222
jetstream { store_dir: "/data" }
authorization {
  users = [
    { user: "worker", password: "test-password", permissions: { publish: { deny: ["$JS.ACK.>"] } } }
    { user: "publisher", password: "test-password", permissions: { publish: { deny: ["restricted.>"] } } }
  ]
}
`
	// unroutedAckServer shares the JetStream API with the worker account, but
	// not the acknowledgment subjects.
	unroutedAckServer = `port: 4222
jetstream { store_dir: "/data" }
accounts {
  STREAMS {
    jetstream: enabled
    users: [{ user: "admin", password: "test-password" }]
    exports: [{ service: "$JS.API.>", response_type: stream }]
  }
  WORKERS {
    users: [{ user: "worker", password: "test-password" }]
    imports: [{ service: { account: STREAMS, subject: "$JS.API.>" } }]
  }
}
`
)

func startConfiguredServer(t *testing.T, config string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := writeContainerFixture(filepath.Join(dir, "nats.conf"), []byte(config)); err != nil {
		t.Fatal(err)
	}
	image := os.Getenv("NATS_TEST_IMAGE")
	if image == "" {
		image = "nats:2.15.0"
	}
	out, err := docker("run", "--rm", "-d", "-p", "127.0.0.1::4222", "-v", dir+":/config:ro", image, "-c", "/config/nats.conf")
	if err != nil {
		t.Fatalf("start configured NATS: %v: %s", err, out)
	}
	id := strings.TrimSpace(string(out))
	t.Cleanup(func() {
		if cleanupOut, cleanupErr := docker("rm", "-f", id); cleanupErr != nil {
			t.Errorf("cleanup: %v: %s", cleanupErr, cleanupOut)
		}
	})
	if out, err = docker("port", id, "4222/tcp"); err != nil {
		t.Fatal(err)
	}
	url := "nats://" + strings.TrimSpace(string(out))
	waitUntil(t, func() bool {
		// A ready server rejects a client without credentials.
		_, connectErr := nats.Connect(url, nats.NoReconnect())
		return errors.Is(connectErr, nats.ErrAuthorization)
	})
	return url
}

func connectConfigured(t *testing.T, url, user string, options ...nats.Option) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(url, append(options, nats.UserInfo(user, "test-password"), nats.FlusherTimeout(time.Second))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return nc
}
