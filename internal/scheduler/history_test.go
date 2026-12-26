package scheduler

import (
	"testing"
	"time"
)

func TestHistoryBacklog(t *testing.T) {
	// Synthetic link: 1 ms per frame, 10 ms poll period and a 3 ms
	// delay tolerance from the channel's three high-priority slots.
	now := time.Unix(0, 0)
	d := &deviceState{id: "poll", health: DeviceHealth{State: Online}}
	task := &taskState{device: d, enabled: true, due: now, interval: 10 * time.Millisecond, request: SubmitRequest{DeviceID: "poll", Kind: JobPoll}}
	d.tasks = []*taskState{task}
	w := worker{devices: []*deviceState{d}}
	var worst time.Duration
	polls := 0
	for i := 0; i < 500; i++ {
		for frame := 0; frame < 2; frame++ {
			w.queue.push(queuedJob{request: SubmitRequest{DeviceID: "history", Kind: JobControl, Priority: PriorityControl}, added: now})
			for {
				due := task.due
				req, _ := w.nextJob(now)
				if req.Kind == JobPoll {
					worst = max(worst, now.Sub(due))
					polls++
				}
				now = now.Add(time.Millisecond)
				if req.Kind == JobControl {
					break
				}
				if req.Kind != JobPoll {
					t.Fatal(req)
				}
			}
		}
	}
	t.Logf("records=500 polls=%d max_delay=%v", polls, worst)
	if worst > 3*time.Millisecond || polls < 80 {
		t.Fatal(polls, worst)
	}
}

func TestControlDeviceTurn(t *testing.T) {
	w := worker{}
	for _, id := range []string{"a", "a", "b", "c"} {
		w.queue.push(queuedJob{request: SubmitRequest{Kind: JobControl, Priority: PriorityControl, DeviceID: id}})
	}
	for _, id := range []string{"a", "b", "c", "a"} {
		r, _ := w.nextJob(time.Now())
		if r.DeviceID != id {
			t.Fatalf("want %s got %s", id, r.DeviceID)
		}
	}
}
