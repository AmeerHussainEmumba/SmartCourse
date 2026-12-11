module github.com/AmeerHussainEmumba/SmartCourse/libs/eventing

go 1.26.12

require (
	github.com/google/uuid v1.6.0
	gorm.io/gorm v1.31.2
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/jinzhu/inflection v1.0.0 // indirect
	github.com/jinzhu/now v1.1.5 // indirect
	go.opentelemetry.io/otel v1.47.0 // indirect
	go.opentelemetry.io/otel/trace v1.47.0 // indirect
	golang.org/x/text v0.44.0 // indirect
)

require github.com/AmeerHussainEmumba/SmartCourse/libs/logging v0.0.0

replace (
	github.com/AmeerHussainEmumba/SmartCourse/libs/config => ../config
	github.com/AmeerHussainEmumba/SmartCourse/libs/db => ../db
	github.com/AmeerHussainEmumba/SmartCourse/libs/logging => ../logging
	github.com/AmeerHussainEmumba/SmartCourse/libs/testenv => ../testenv
)
