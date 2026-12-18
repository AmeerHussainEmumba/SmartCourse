// Package eventingtest is test support for code that has handlers but wants to
// drive them without a broker: DeliverTo is an eventing.Publisher that runs the
// handlers registered for the event's type through delivery.Deliver, which is
// what a Kafka consumer does with the record; only the broker hop is skipped.
// Production code must not import this package.
package eventingtest

import (
	"context"
	"errors"
	"fmt"

	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing/delivery"
)

// DeliverTo returns a Publisher that delivers each event to every handler that
// registered for its type, on db. Every handler is attempted; the returned
// error joins the failures (nil when all succeeded or none matched).
func DeliverTo(db *gorm.DB, handlers ...delivery.Handler) eventing.Publisher {
	return deliverer{db: db, handlers: handlers}
}

type deliverer struct {
	db       *gorm.DB
	handlers []delivery.Handler
}

func (d deliverer) Publish(ctx context.Context, evt eventing.DecodedEvent) error {
	var errs []error
	for _, h := range d.handlers {
		if !h.Handles(evt.EventType) {
			continue
		}
		if err := delivery.Deliver(ctx, d.db, h, evt); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", h.ConsumerName, err))
		}
	}
	return errors.Join(errs...)
}
