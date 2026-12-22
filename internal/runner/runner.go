// Package runner generates open-loop load: values are scheduled at the target NVPS
// regardless of server throughput. Overload appears in the metrics instead of slowing the test.
package runner

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JvstTeo/zabbix-stress-test/internal/sender"
)

type Config struct {
	Client     *sender.Client
	HostNames  []string
	Keys       []string
	Batch      int // Values per packet.
	Workers    int
	QueueDepth int // Packets that can wait before new packets are dropped.
}

type Runner struct {
	cfg Config
	seq atomic.Uint64 // Global value sequence mapped to (host, key) pairs.
}

func New(cfg Config) *Runner { return &Runner{cfg: cfg} }

// Phase contains the results of one load step.
type Phase struct {
	Target     int
	Hosts      int
	Duration   time.Duration // Elapsed time through the last response.
	Sent       int64         // Values in packets that received a response.
	Processed  int64         // Values accepted by the server.
	Failed     int64         // Values rejected by the server.
	Errors     int64         // Packets lost to network errors or timeouts.
	LostValues int64
	Dropped    int64 // Packets not queued because the workers were busy.
	P50, P99   time.Duration
	MaxLag     time.Duration // Maximum scheduling delay.
	FirstErr   string
}

func (p Phase) Accepted() float64 { return float64(p.Processed) / p.Duration.Seconds() }

type job struct{ start uint64 }

// Run applies target NVPS for d to the first hosts entries in HostNames.
// If tick is non-nil, it is called once per second.
func (r *Runner) Run(ctx context.Context, target, hosts int, d time.Duration, tick func(sec int, accepted, failed, errs int64)) Phase {
	cfg := r.cfg
	p := Phase{Target: target, Hosts: hosts}
	jobs := make(chan job, cfg.QueueDepth)

	var processed, failed, errs, lost, sent atomic.Int64
	var latMu sync.Mutex
	var lats []time.Duration
	var firstErr atomic.Value

	var wg sync.WaitGroup
	for i := 0; i < cfg.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 0, cfg.Batch*96)
			for j := range jobs {
				buf = r.payload(buf[:0], j.start, cfg.Batch, hosts)
				t0 := time.Now()
				res, err := cfg.Client.Send(ctx, buf)
				lat := time.Since(t0)
				if err != nil {
					errs.Add(1)
					lost.Add(int64(cfg.Batch))
					firstErr.CompareAndSwap(nil, err.Error())
					continue
				}
				sent.Add(int64(cfg.Batch))
				processed.Add(int64(res.Processed))
				failed.Add(int64(res.Failed))
				latMu.Lock()
				lats = append(lats, lat)
				latMu.Unlock()
			}
		}()
	}

	start := time.Now()
	stop := make(chan struct{})
	if tick != nil {
		go func() {
			t := time.NewTicker(time.Second)
			defer t.Stop()
			var pp, pf, pe int64
			for sec := 1; ; sec++ {
				select {
				case <-t.C:
					cp, cf, ce := processed.Load(), failed.Load(), errs.Load()
					tick(sec, cp-pp, cf-pf, ce-pe)
					pp, pf, pe = cp, cf, ce
				case <-stop:
					return
				}
			}
		}()
	}

	// Use absolute deadlines to avoid accumulating scheduling drift.
	interval := time.Duration(float64(cfg.Batch) / float64(target) * float64(time.Second))
	total := int(float64(d) / float64(interval))
	var dropped int64
	var maxLag time.Duration
	timer := time.NewTimer(0)
	<-timer.C
dispatch:
	for n := 0; n < total; n++ {
		due := start.Add(time.Duration(n) * interval)
		if wait := time.Until(due); wait > 0 {
			timer.Reset(wait)
			select {
			case <-timer.C:
			case <-ctx.Done():
				break dispatch
			}
		}
		j := job{start: r.seq.Add(uint64(cfg.Batch)) - uint64(cfg.Batch)}
		select {
		case jobs <- j:
		default:
			// Drop the packet rather than hide worker overload by delaying the schedule.
			dropped++
		}
		if lag := time.Since(due); lag > maxLag {
			maxLag = lag
		}
	}
	close(jobs)
	wg.Wait()
	close(stop)

	// Include the full scheduling window even if the last response arrives early.
	p.Duration = max(time.Since(start), time.Duration(total)*interval)
	p.Sent, p.Processed, p.Failed, p.Errors, p.LostValues = sent.Load(), processed.Load(), failed.Load(), errs.Load(), lost.Load()
	p.Dropped, p.MaxLag = dropped, maxLag
	if s, ok := firstErr.Load().(string); ok {
		p.FirstErr = s
	}
	if len(lats) > 0 {
		sort.Slice(lats, func(a, b int) bool { return lats[a] < lats[b] })
		p.P50, p.P99 = lats[len(lats)/2], lats[len(lats)*99/100]
	}
	return p
}

// Build JSON manually so serialization does not bottleneck the generator at high NVPS.
func (r *Runner) payload(b []byte, start uint64, n, nHosts int) []byte {
	hosts, keys := r.cfg.HostNames, r.cfg.Keys
	nk := uint64(len(keys))
	nh := uint64(nHosts)
	b = append(b, `{"request":"sender data","data":[`...)
	for i := 0; i < n; i++ {
		s := start + uint64(i)
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, `{"host":"`...)
		b = append(b, hosts[(s/nk)%nh]...)
		b = append(b, `","key":"`...)
		b = append(b, keys[s%nk]...)
		b = append(b, `","value":"`...)
		b = strconv.AppendFloat(b, float64(s%100000)/100, 'f', 2, 64)
		b = append(b, `"}`...)
	}
	return append(b, `]}`...)
}

func (p Phase) String() string {
	return fmt.Sprintf("target=%d hosts=%d accepted=%.0f failed=%d errors=%d dropped=%d p50=%v p99=%v lag=%v",
		p.Target, p.Hosts, p.Accepted(), p.Failed, p.Errors, p.Dropped, p.P50.Round(time.Millisecond), p.P99.Round(time.Millisecond), p.MaxLag.Round(time.Millisecond))
}
