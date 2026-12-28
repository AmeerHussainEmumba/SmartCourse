module github.com/AmeerHussainEmumba/SmartCourse/libs/contracts

go 1.26.12

require github.com/google/uuid v1.6.0

replace (
	github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx => ../asynqx
	github.com/AmeerHussainEmumba/SmartCourse/libs/config => ../config
	github.com/AmeerHussainEmumba/SmartCourse/libs/db => ../db
	github.com/AmeerHussainEmumba/SmartCourse/libs/errors => ../errors
	github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus => ../eventbus
	github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow => ../eventflow
	github.com/AmeerHussainEmumba/SmartCourse/libs/eventing => ../eventing
	github.com/AmeerHussainEmumba/SmartCourse/libs/events => ../events
	github.com/AmeerHussainEmumba/SmartCourse/libs/httpx => ../httpx
	github.com/AmeerHussainEmumba/SmartCourse/libs/idempotency => ../idempotency
	github.com/AmeerHussainEmumba/SmartCourse/libs/kafka => ../kafka
	github.com/AmeerHussainEmumba/SmartCourse/libs/logging => ../logging
	github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry => ../telemetry
	github.com/AmeerHussainEmumba/SmartCourse/libs/testenv => ../testenv
)
