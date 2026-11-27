package agent

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"meeatwork-worspace-agent-golang/internal/protocol"
)

const (
	defaultHeartbeatInterval        = 5 * time.Minute
	maxHeartbeatRequestTimeout      = 15 * time.Second
	maxConsecutiveHeartbeatFailures = 3
)

func (r *jobRunner) startHeartbeat(jobCtx context.Context, cancelJob context.CancelFunc, jobID string) func() {
	interval := r.cfg.HeartbeatInterval
	if interval <= 0 {
		interval = defaultHeartbeatInterval
	}
	hbCtx, stopLoop := context.WithCancel(jobCtx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		consecutiveFailures := 0
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				reqTimeout := min(interval, maxHeartbeatRequestTimeout)
				reqCtx, reqCancel := context.WithTimeout(hbCtx, reqTimeout)
				err := r.client.Heartbeat(reqCtx, jobID)
				reqCancel()
				if err == nil {
					consecutiveFailures = 0
					continue
				}
				if hbCtx.Err() != nil {
					return
				}
				var se *protocol.StatusError
				if errors.As(err, &se) && se.StatusCode == http.StatusConflict {
					r.logger.Warn("heartbeat rejected with 409 Conflict; cancelling job", "job_id", jobID)
					cancelJob()
					return
				}
				consecutiveFailures++
				r.logger.Warn("heartbeat failed", "job_id", jobID, "consecutive_failures", consecutiveFailures, "err", err)
				if consecutiveFailures >= maxConsecutiveHeartbeatFailures {
					r.logger.Error("heartbeat failed 3 consecutive times; cancelling job", "job_id", jobID)
					cancelJob()
					return
				}
			}
		}
	}()

	return func() {
		stopLoop()
		wg.Wait()
	}
}
