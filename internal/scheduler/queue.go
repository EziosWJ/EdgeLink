package scheduler

import "time"

const (
	queueCapacity = 256
	highQuota     = 3
)

type queuedJob struct {
	request          SubmitRequest
	added            time.Time
	stopCancellation *func() bool
}

type jobQueue struct {
	jobs [queueCapacity]queuedJob
	size int
}

func (q *jobQueue) push(job queuedJob) bool {
	if q.size == len(q.jobs) {
		return false
	}
	q.jobs[q.size] = job
	q.size++
	return true
}

// best preserves FIFO order among equal priorities.
func (q *jobQueue) best() int {
	best := 0
	for i := 1; i < q.size; i++ {
		if q.jobs[i].request.Priority < q.jobs[best].request.Priority {
			best = i
		}
	}
	return best
}

func (q *jobQueue) take(i int) SubmitRequest {
	job := q.jobs[i]
	if job.stopCancellation != nil {
		(*job.stopCancellation)()
	}
	copy(q.jobs[i:q.size-1], q.jobs[i+1:q.size])
	q.size--
	q.jobs[q.size] = queuedJob{}
	return job.request
}
