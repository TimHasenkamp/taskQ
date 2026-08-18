package main

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"runtime"
	"strconv"

	taskq "github.com/taskq-go/taskq"
)

// execHandler adapts a shell command into a taskq.Handler: the payload is
// piped to stdin, task metadata is exposed as TASKQ_* environment
// variables, and a non-zero exit code fails the attempt (triggering the
// normal retry/dead-letter flow). The command inherits the task context, so
// it is killed when the task times out.
func execHandler(command string) taskq.Handler {
	return func(ctx context.Context, t *taskq.ActiveTask) error {
		var cmd *exec.Cmd
		if runtime.GOOS == "windows" {
			cmd = exec.CommandContext(ctx, "cmd", "/C", command)
		} else {
			cmd = exec.CommandContext(ctx, "sh", "-c", command)
		}
		cmd.Stdin = bytes.NewReader(t.Payload)
		cmd.Env = append(cmd.Environ(),
			"TASKQ_TASK_ID="+t.ID,
			"TASKQ_TASK_TYPE="+t.Type,
			"TASKQ_QUEUE="+t.Queue,
			"TASKQ_RETRIED="+strconv.Itoa(t.Retried),
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("command failed: %w: %s", err, truncateOutput(out))
		}
		return nil
	}
}

func truncateOutput(out []byte) []byte {
	const max = 512
	if len(out) > max {
		return append(out[:max:max], "..."...)
	}
	return out
}
