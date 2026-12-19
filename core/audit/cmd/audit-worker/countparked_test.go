package main

import (
	"context"
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

type stubPark struct{ err error }

func (s stubPark) ParkFailedEvent(context.Context, mongostore.ParkInput) (*mongostore.FailedEvent, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &mongostore.FailedEvent{}, nil
}

// dead_letter_total{consumer} counts only what was really parked; with
// metrics off the store is used as it is.
func TestCountParked_CountsOnlyWhatWasParked(t *testing.T) {
	inner := stubPark{}
	if got := countParked(inner, nil); got != inner {
		t.Fatal("with metrics off the store must be returned unchanged")
	}
	m, err := telemetry.NewMetrics(prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	ok := countParked(stubPark{}, m)
	if _, err := ok.ParkFailedEvent(context.Background(), mongostore.ParkInput{Consumer: "audit-archiver"}); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("mongo down")
	failing := countParked(stubPark{err: boom}, m)
	if _, err := failing.ParkFailedEvent(context.Background(), mongostore.ParkInput{Consumer: "audit-archiver"}); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	if n := testutil.ToFloat64(m.DeadLetterTotal.WithLabelValues("audit-archiver")); n != 1 {
		t.Fatalf("dead_letter_total = %v, want 1 (the failed park is not counted)", n)
	}
}
