package eventbus

import (
	"context"
	"errors"
	"testing"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
)

type okPublisher struct{ n int }

func (p *okPublisher) Publish(context.Context, eventing.DecodedEvent) error { p.n++; return nil }

// The publisher is built on first use, and a failure to build it is transient (the
// publish step retries it) so a Kafka outage at start never stops the workflows.
func TestLazyPublisher_BuildsOnFirstUseAndAFailedBuildIsTransient(t *testing.T) {
	built, fail := 0, true
	real := &okPublisher{}
	closed := 0
	l := &LazyPublisher{New: func(context.Context) (eventing.Publisher, func(), error) {
		built++
		if fail {
			return nil, nil, errors.New("registry down")
		}
		return real, func() { closed++ }, nil
	}}
	err := l.Publish(context.Background(), eventing.DecodedEvent{})
	if err == nil || !eventing.IsTransient(err) {
		t.Fatalf("a failed build must be transient, got %v", err)
	}
	fail = false
	for range 3 {
		if err := l.Publish(context.Background(), eventing.DecodedEvent{}); err != nil {
			t.Fatal(err)
		}
	}
	if built != 2 || real.n != 3 {
		t.Fatalf("built %d times, published %d, want 2 and 3 (built once it works)", built, real.n)
	}
	l.Close()
	if closed != 1 {
		t.Fatalf("producer closed %d times, want 1", closed)
	}
}
