package eventbus_test

import (
	"testing"

	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus/consume"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing/delivery"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka/topics"
)

// The stream mode needs no database; everything else it validates like
// NewConsumers.
func TestNewStreamConsumers_Validation(t *testing.T) {
	cfg := config.KafkaConfig{Brokers: []string{"localhost:9092"}}
	h := func(name string, types ...string) delivery.Handler { return delivery.NewHandler(name, types, nil) }

	c, err := consume.NewStreamConsumers(cfg, []delivery.Handler{
		h("analytics-aggregator", "identity.user_registered"),
		h("analytics-aggregator", "enrollment.student_enrolled"),
		h("other", "course.course_published"),
	})
	if err != nil {
		t.Fatalf("a stream consumer must not need a database: %v", err)
	}
	if g := c.Groups(); len(g) != 2 {
		t.Errorf("groups = %v, want one per consumer name", g)
	}
	if got := c.Topics("other"); len(got) != 2 || got[1] != topics.Retry("other") {
		t.Errorf("topics = %v, want the event topic and retry.other", got)
	}
	if _, err := consume.NewStreamConsumers(cfg, []delivery.Handler{h("c", "unknown.event")}); err == nil {
		t.Error("a handler whose event type has no topic must be rejected at construction")
	}
	if _, err := consume.NewStreamConsumers(config.KafkaConfig{}, nil); err == nil {
		t.Error("no brokers must be rejected")
	}
}

func TestNewConsumers_Validation(t *testing.T) {
	db := &gorm.DB{}
	cfg := config.KafkaConfig{Brokers: []string{"localhost:9092"}}
	h := func(name string, types ...string) delivery.Handler { return delivery.NewHandler(name, types, nil) }

	// The relay allows several handlers under one consumer name (analytics does);
	// they become one consumer group.
	if _, err := consume.NewConsumers(cfg, []delivery.Handler{
		h("analytics-aggregator", "identity.user_registered"),
		h("analytics-aggregator", "enrollment.student_enrolled"),
		h("other", "course.course_published"),
	}, db); err != nil {
		t.Fatalf("handlers sharing a consumer name must be accepted: %v", err)
	}
	if _, err := consume.NewConsumers(cfg, []delivery.Handler{h("c", "unknown.event")}, db); err == nil {
		t.Error("a handler whose event type has no topic must be rejected at construction")
	}
	if _, err := consume.NewConsumers(config.KafkaConfig{}, nil, db); err == nil {
		t.Error("no brokers must be rejected")
	}
	if _, err := consume.NewConsumers(cfg, nil, nil); err == nil {
		t.Error("no database must be rejected")
	}
}
