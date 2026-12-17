package main

import (
	"context"
	"log/slog"
	"time"

	"gorm.io/gorm"

	certificateconsumer "github.com/AmeerHussainEmumba/SmartCourse/core/course/consumers/certificate"
	courseconsumer "github.com/AmeerHussainEmumba/SmartCourse/core/course/consumers/course"
	enrollmentconsumer "github.com/AmeerHussainEmumba/SmartCourse/core/course/consumers/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus/consume"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing/delivery"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka/topics"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

// lagGaugeInterval is how often kafka_consumer_lag asks the brokers, so the
// broker load does not depend on how often Prometheus scrapes.
const lagGaugeInterval = 15 * time.Second

// consumerHandlers is the one list of every consumer the course service runs:
// the instructor mirror (identity.user_registered, identity.user_profile_updated),
// enrollment archival (course.course_archived) and the certificate issuer
// (progress.course_completed). One consumer set runs them all; each consumer
// name is its own group, and every group also reads retry.<consumer-name>.
func consumerHandlers(starter eventflow.Starter) []delivery.Handler {
	var all []delivery.Handler
	all = append(all, courseconsumer.Handlers()...)
	all = append(all, enrollmentconsumer.Handlers()...)
	all = append(all, certificateconsumer.Handlers(starter)...)
	return all
}

// buildConsumers builds the consumer set over db, which must be the svc_course
// connection: each handler and its processed_events marker commit in one
// transaction in the course schema. sink is optional (nil logs and drops an
// event whose budget is spent). Nothing starts until Run.
func buildConsumers(k config.KafkaConfig, db *gorm.DB, sink eventing.DeadLetterSink, starter eventflow.Starter, logger *slog.Logger, obs *infra.Observability) (*consume.Consumers, error) {
	opts := []consume.ConsumerOption{
		consume.WithLogger(logger),
		consume.WithTracing(obs.TracingEnabled()),
		consume.WithMetrics(obs.Metrics),
	}
	if sink != nil {
		opts = append(opts, consume.WithSink(sink))
	}
	return consume.NewConsumers(k, consumerHandlers(starter), db, opts...)
}

// topicWait bounds how long start-up waits for the topics before the consumers
// start anyway, and topicRetry is the pause between attempts.
const (
	topicWait  = 20 * time.Second
	topicRetry = 2 * time.Second
)

// provisionTopics creates the Kafka topics the consumers subscribe to, retrying
// for up to topicWait. The worker no longer needs Kafka to start (its producer is
// built on the first publish), so a failure is only logged: the consumers restart
// themselves until the broker is back, and the first publish provisions the topics
// again. A fresh Kafka without kafka-init is the case this serves: the consumers
// should find their topics already there.
func provisionTopics(ctx context.Context, brokers []string, logger *slog.Logger) {
	deadline := time.Now().Add(topicWait)
	for {
		ectx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := topics.Ensure(ectx, brokers)
		cancel()
		if err == nil {
			return
		}
		if ctx.Err() != nil || time.Now().Add(topicRetry).After(deadline) {
			logger.Warn("kafka topics not provisioned at start-up; the consumers start anyway and retry", slog.Any("error", err))
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(topicRetry):
		}
	}
}

// runConsumers runs the consumer groups, and the kafka_consumer_lag poller when
// metrics are on, until ctx is cancelled and the groups have drained. A lag
// reader that cannot be built is logged: the consumers run without the gauge.
func runConsumers(ctx context.Context, logger *slog.Logger, c *consume.Consumers, m *telemetry.Metrics) error {
	if m != nil {
		if collector, closeReader, err := c.LagGauges(m); err != nil {
			logger.Error("kafka_consumer_lag not exported", slog.Any("error", err))
		} else {
			stop := telemetry.StartPoller(ctx, lagGaugeInterval, collector)
			defer func() {
				stop()
				closeReader()
			}()
		}
	}
	logger.Info("kafka consumers starting", slog.Any("groups", c.Groups()))
	c.Run(ctx)
	logger.Info("kafka consumers stopped")
	return nil
}
