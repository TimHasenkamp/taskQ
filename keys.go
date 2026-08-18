package taskq

// Key layout — see the package documentation in doc.go for the full data
// model and the rationale behind it.

const (
	taskKeyPrefix = "taskq:task:"
	queuesKey     = "taskq:queues"
	workersKey    = "taskq:workers"
	recentKey     = "taskq:recent"

	// recentCap bounds taskq:recent; it exists only to feed the dashboard
	// job list.
	recentCap = 200
)

func taskKey(id string) string       { return taskKeyPrefix + id }
func workerKey(id string) string     { return "taskq:worker:" + id }
func pendingKey(q string) string     { return "taskq:q:" + q + ":pending" }
func scheduledKey(q string) string   { return "taskq:q:" + q + ":scheduled" }
func retryKey(q string) string       { return "taskq:q:" + q + ":retry" }
func activeKey(q string) string      { return "taskq:q:" + q + ":active" }
func deadKey(q string) string        { return "taskq:q:" + q + ":dead" }
func processedKey(q string) string   { return "taskq:q:" + q + ":processed" }
func failedKey(q string) string      { return "taskq:q:" + q + ":failed" }
func durationSumKey(q string) string { return "taskq:q:" + q + ":dur:sum" }
func durationCntKey(q string) string { return "taskq:q:" + q + ":dur:cnt" }
