package natsjs

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/velmie/broker"
)

func TestRenewalCancellation(t *testing.T) {
	renewalErr := operationFailure("orders/worker", OperationRenew, context.DeadlineExceeded)
	independent := errors.New("storage constraint failed")
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "cancellation",
			err:  context.Canceled,
			want: true,
		},
		{
			name: "cancellation of a stage",
			err: &broker.StageError{
				Stage: broker.StageHandle,
				Cause: context.Canceled,
			},
			want: true,
		},
		{
			name: "renewal failure",
			err: &broker.StageError{
				Stage: broker.StageHandle,
				Cause: renewalErr,
			},
			want: true,
		},
		{
			name: "joined cancellation and renewal failure",
			err:  errors.Join(context.Canceled, renewalErr),
		},
		{
			name: "application wrapper",
			err:  fmt.Errorf("payment incomplete: %w", context.Canceled),
		},
		{
			name: "different stage",
			err: &broker.StageError{
				Stage: broker.StageDecode,
				Cause: context.Canceled,
			},
		},
		{
			name: "independent failure",
			err:  independent,
		},
		{
			name: "independent deadline",
			err:  context.DeadlineExceeded,
		},
		{
			name: "cancellation joined with an independent failure",
			err: &broker.StageError{
				Stage: broker.StageHandle,
				Cause: errors.Join(context.Canceled, independent),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isRenewalCancellation(tc.err, renewalErr); got != tc.want {
				t.Fatalf("caused by renewal: %v, want %v", got, tc.want)
			}
		})
	}
}
