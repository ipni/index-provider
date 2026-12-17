package metrics

import (
	"go.opentelemetry.io/otel/metric"
)

var Mirror struct {
	SyncDuration    metric.Int64Histogram
	ProcessDuration metric.Int64Histogram
	StuckDuration   metric.Int64Gauge
}

func init() {
	var err error
	if Mirror.ProcessDuration, err = meter.Int64Histogram(
		"index-provider/mirror/process_duration",
		metric.WithUnit("ms"),
		metric.WithDescription("The time taken to process ad mirroring in milliseconds"),
	); err != nil {
		panic(err)
	}
	if Mirror.SyncDuration, err = meter.Int64Histogram(
		"index-provider/mirror/sync_duration",
		metric.WithUnit("ms"),
		metric.WithDescription("The time taken to sync content in milliseconds"),
	); err != nil {
		panic(err)
	}
	if Mirror.StuckDuration, err = meter.Int64Gauge(
		"index-provider/mirror/stuck_duration",
		metric.WithUnit("s"),
		metric.WithDescription("How long the mirror has been stopped at an ad it fails to mirror, in seconds; 0 when it is not stopped"),
	); err != nil {
		panic(err)
	}
}
