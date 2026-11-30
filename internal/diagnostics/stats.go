package diagnostics

import "time"

type attemptSample struct {
	channelID string
	result    Result
	duration  time.Duration
}

type ChannelStats struct {
	Attempts   int
	Successes  int
	Timeouts   int
	CRCErrors  int
	Exceptions int
	IOErrors   int

	SuccessRate     float64 // Fraction of attempts that succeeded, in [0, 1].
	MinDuration     time.Duration
	MaxDuration     time.Duration
	AverageDuration time.Duration
}

// ChannelStats counts each attempt once, including retries and attempts with
// no available frames. Durations cover all outcomes within the attempt history.
func (r *RingBuffer) ChannelStats(channelID string) ChannelStats {
	history := r.state.Load().attempts
	var stats ChannelStats
	var total time.Duration
	for i := range history.size {
		sample := history.at(i)
		if sample.channelID != channelID {
			continue
		}
		if stats.Attempts == 0 {
			stats.MinDuration, stats.MaxDuration = sample.duration, sample.duration
		} else {
			stats.MinDuration = min(stats.MinDuration, sample.duration)
			stats.MaxDuration = max(stats.MaxDuration, sample.duration)
		}
		total += sample.duration
		stats.Attempts++
		switch sample.result {
		case ResultOK:
			stats.Successes++
		case ResultTimeout:
			stats.Timeouts++
		case ResultCRCError:
			stats.CRCErrors++
		case ResultException:
			stats.Exceptions++
		case ResultIOError:
			stats.IOErrors++
		}
	}
	if stats.Attempts != 0 {
		stats.SuccessRate = float64(stats.Successes) / float64(stats.Attempts)
		stats.AverageDuration = total / time.Duration(stats.Attempts)
	}
	return stats
}
