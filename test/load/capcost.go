// Copyright 2026 The rta Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/queue/jetstream"
)

type capCostOpts struct {
	out    string
	work   string
	agent  string
	label  string
	hold   time.Duration
	marker time.Duration
}

type capCostReport struct {
	Label     string         `json:"label"`
	Git       string         `json:"git"`
	Agent     string         `json:"agent"`
	Hold      string         `json:"hold"`
	Workloads []capCostPoint `json:"workloads"`
}

type capCostPoint struct {
	Name        string  `json:"name"`
	Axis        string  `json:"axis"`
	Cap         int     `json:"cap"`
	Jobs        int     `json:"jobs"`
	MaxActive   int     `json:"max_active"`
	FleetActive int     `json:"fleet_active"`
	Active      []int   `json:"per_replica_active"`
	FillSeconds float64 `json:"fill_s"`
	PickupP50   float64 `json:"pickup_p50_s"`
	PickupP99   float64 `json:"pickup_p99_s"`
	ResultRate  float64 `json:"results_per_s"`
	Results     int     `json:"results"`
	Lost        int     `json:"lost"`
	NATSCPU     float64 `json:"nats_cpu_cores"`
	NATSRSS     uint64  `json:"nats_rss_bytes"`
	RefreshN    int     `json:"refresh_passes"`
	RefreshP50  float64 `json:"refresh_p50_s"`
	RefreshMax  float64 `json:"refresh_max_s"`
	RefreshJobs int     `json:"refresh_jobs"`
	OK          bool    `json:"ok"`
	Reason      string  `json:"reason,omitempty"`
}

func runCapCost(args []string) int {
	opts, err := parseCapCostFlags(args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	rep, err := executeCapCost(ctx, opts)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := os.MkdirAll(filepath.Dir(opts.out), 0o750); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := os.WriteFile(opts.out, append(raw, '\n'), 0o600); err != nil { //nolint:gosec // G703: operator-selected output path
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	for _, p := range rep.Workloads {
		fmt.Fprintf(os.Stderr, "%s ok=%v fleet=%d fill=%.3fs pickup_p99=%.3fs results/s=%.1f nats_cpu=%.3f refresh_max=%.3fs %s\n",
			p.Name, p.OK, p.FleetActive, p.FillSeconds, p.PickupP99, p.ResultRate, p.NATSCPU, p.RefreshMax, p.Reason)
		if !p.OK {
			return 1
		}
	}
	return 0
}

func parseCapCostFlags(args []string) (capCostOpts, error) {
	fs := flag.NewFlagSet("load capcost", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	out := fs.String("out", "test/load/results/capcost.json", "JSON report path")
	work := fs.String("work", "", "scratch directory")
	agent := fs.String("agent", "", "rta binary (default: build the current tree)")
	label := fs.String("label", "fleet", "label stored in the report")
	hold := fs.Duration("hold", 40*time.Second, "hold after the cap fills, long enough for one default heartbeat")
	marker := fs.Duration("marker", 5*time.Second, "fakestorage marker interval")
	if err := fs.Parse(args); err != nil {
		return capCostOpts{}, err
	}
	if *hold < 35*time.Second {
		return capCostOpts{}, errors.New("hold must be at least 35s so one 30s heartbeat can run")
	}
	return capCostOpts{out: *out, work: *work, agent: *agent, label: *label, hold: *hold, marker: *marker}, nil
}

func executeCapCost(ctx context.Context, opts capCostOpts) (*capCostReport, error) {
	root, err := moduleRoot()
	if err != nil {
		return nil, err
	}
	raiseNoFile()
	work := opts.work
	if work == "" {
		work, err = os.MkdirTemp("", "rta-capcost-")
		if err != nil {
			return nil, err
		}
	} else if err := os.MkdirAll(work, 0o750); err != nil {
		return nil, err
	}
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	agentBin := opts.agent
	if agentBin == "" {
		agentBin = filepath.Join(work, "rta")
		fmt.Fprintln(os.Stderr, "building agent")
		if err := buildAgent(ctx, root, agentBin); err != nil {
			return nil, err
		}
	}
	fmt.Fprintln(os.Stderr, "starting 3-node jetstream")
	cl, err := startCluster(ctx, filepath.Join(work, "nats"), exe, 256<<20, 1<<30)
	if err != nil {
		return nil, err
	}
	defer cl.close()
	if err := cl.waitReady(ctx); err != nil {
		return nil, err
	}
	certs, err := writeCerts(filepath.Join(work, "certs"))
	if err != nil {
		return nil, err
	}
	ports, err := freePorts(ctx, 1)
	if err != nil {
		return nil, err
	}
	addr := "127.0.0.1:" + strconv.Itoa(ports[0])
	storeProc, err := startLogged(ctx, filepath.Join(work, "store.log"), nil, exe,
		"store", "-listen", addr, "-cert", certs.CertFile, "-key", certs.KeyFile, "-marker", opts.marker.String())
	if err != nil {
		return nil, err
	}
	defer storeProc.stop()
	store := &storeClient{base: "https://" + addr, http: tlsClient(certs.CAPool)}
	if err := waitHealthy(ctx, store); err != nil {
		return nil, err
	}

	boot := agentFile(agentSpec{
		servers: cl.clientURLs(), caDir: certs.CADir, id: "rta-capcost-boot",
		maxActive: 2000, holding: 4000, ackPending: 10000,
		metrics: "127.0.0.1:1", drain: "15s",
	})
	cfg, err := config.Parse([]byte(boot), nil)
	if err != nil {
		return nil, err
	}
	initCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	_, err = jetstream.Init(initCtx, cfg, jetstream.Options{Apply: true, VOs: []string{voName}})
	cancel()
	if err != nil {
		return nil, err
	}
	nc, err := nats.Connect(strings.Join(cl.clientURLs(), ","), nats.Name("rta-capcost"), nats.Timeout(10*time.Second))
	if err != nil {
		return nil, err
	}
	defer nc.Close()
	js, err := natsjs.New(nc)
	if err != nil {
		return nil, err
	}
	r := &runner{
		ctx: ctx, cl: cl, store: store, nc: nc, js: js,
		baseURL: "https://" + addr, got: map[string]obs{}, seen: map[string]int{},
	}
	if err := r.subscribe(); err != nil {
		return nil, err
	}
	defer r.results.Stop()

	rep := &capCostReport{Label: opts.label, Git: gitHEAD(ctx, root), Agent: agentBin, Hold: opts.hold.String()}
	workloads := []struct {
		name string
		axis string
		cap  int
	}{
		{"per_link_1000", "link", 1000},
		{"per_link_2000", "link", 2000},
		{"per_host_1000", "host", 1000},
		{"per_host_2000", "host", 2000},
	}
	for _, w := range workloads {
		fmt.Fprintln(os.Stderr, w.name)
		point, err := r.phaseCapCost(ctx, work, agentBin, certs.CADir, cl, store, opts, w.name, w.axis, w.cap)
		if err != nil {
			return nil, err
		}
		rep.Workloads = append(rep.Workloads, point)
	}
	return rep, nil
}

func (r *runner) phaseCapCost(ctx context.Context, work, bin, ca string, cl *cluster, store *storeClient, opts capCostOpts, name, axis string, capN int) (capCostPoint, error) {
	jobs := capN * 2
	out := capCostPoint{Name: name, Axis: axis, Cap: capN, Jobs: jobs, MaxActive: capN}
	agents, err := startCapReplicas(ctx, work, bin, ca, cl.clientURLs(), capN, jobs, axis)
	if err != nil {
		return out, err
	}
	defer stopReplicas(agents)

	r.resetObs()
	ids, err := newIDs(jobs)
	if err != nil {
		return out, err
	}
	started := time.Now()
	if err := r.publish(ctx, ids, "hold", opaqueToken(), "", ""); err != nil {
		return out, err
	}
	// The fleet-wide cap admits capN. A per-replica cap admits up to
	// 2*capN. Stop timing when active has been unchanged for 1s after
	// at least capN transfers are running, or when the wait expires.
	deadline := time.Now().Add(90 * time.Second)
	var last []int
	stableSince := time.Time{}
	filled := time.Time{}
	for time.Now().Before(deadline) {
		act, err := replicaActive(ctx, agents)
		if err != nil {
			return out, err
		}
		if !sameInts(act, last) {
			stableSince = time.Now()
			last = act
		} else if sumInts(act) >= capN && !stableSince.IsZero() && time.Since(stableSince) >= time.Second {
			filled = time.Now()
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if filled.IsZero() {
		filled = time.Now()
	}
	out.FillSeconds = filled.Sub(started).Seconds()
	out.Active = last
	out.FleetActive = sumInts(last)

	natsBefore, _ := readProcSum(cl.pids())
	holdStart := time.Now()
	time.Sleep(opts.hold)
	if natsAfter, err := readProcSum(cl.pids()); err == nil {
		out.NATSCPU = cpuDelta(natsBefore, natsAfter, time.Since(holdStart))
		out.NATSRSS = natsAfter.RSSBytes
	}
	if snap, scrapeErr := scrapeMany(ctx, agents); scrapeErr == nil {
		h := mergeHist(snap.histograms["rta_queue_wait_seconds"])
		out.PickupP50 = finite(quantile(0.50, h))
		out.PickupP99 = finite(quantile(0.99, h))
	}
	durs, refreshJobs := refreshPasses(agents)
	out.RefreshN = len(durs)
	out.RefreshJobs = refreshJobs
	out.RefreshP50 = percentile(durs, 0.50)
	out.RefreshMax = percentile(durs, 1)

	releaseAt := time.Now()
	if err := r.releaseUntilDone(ctx, store, ids, 3*time.Minute); err != nil {
		out.Lost = len(ids) - r.known(ids)
		out.Reason = err.Error()
		return out, nil //nolint:nilerr // phase failure is recorded on the report
	}
	out.Results = r.known(ids)
	if elapsed := time.Since(releaseAt).Seconds(); elapsed > 0 {
		out.ResultRate = float64(out.Results) / elapsed
	}
	if out.FleetActive < capN {
		out.Reason = fmt.Sprintf("fleet active %d, want at least %d", out.FleetActive, capN)
		return out, nil
	}
	if out.Results != jobs {
		out.Reason = fmt.Sprintf("DONE %d of %d", out.Results, jobs)
		return out, nil
	}
	out.OK = true
	return out, nil
}

func startCapReplicas(ctx context.Context, work, bin, ca string, servers []string, capN, jobs int, axis string) ([]*replica, error) {
	out := make([]*replica, 0, 2)
	for i := range 2 {
		ports, err := freePorts(ctx, 1)
		if err != nil {
			stopReplicas(out)
			return nil, err
		}
		metrics := "127.0.0.1:" + strconv.Itoa(ports[0])
		id := fmt.Sprintf("rta-cap-%s-%d-%d", axis, capN, i)
		cfgPath := filepath.Join(work, id+".yaml")
		spec := agentSpec{
			servers: servers, caDir: ca, id: id, maxActive: capN,
			holding: jobs, ackPending: jobs * 2, metrics: metrics, drain: "15s",
		}
		if axis == "host" {
			spec.perHost = capN
		} else {
			spec.perLink = capN
		}
		if err := os.WriteFile(cfgPath, []byte(agentFile(spec)), 0o600); err != nil {
			stopReplicas(out)
			return nil, err
		}
		logPath := filepath.Join(work, id+".log")
		proc, err := startLogged(ctx, logPath, nil, bin, "run", "--config", cfgPath)
		if err != nil {
			stopReplicas(out)
			return nil, err
		}
		if err := waitURL(ctx, "http://"+metrics+"/metrics"); err != nil {
			proc.stop()
			stopReplicas(out)
			return nil, fmt.Errorf("%s: %w\n%s", id, err, logTail(logPath))
		}
		out = append(out, &replica{id: id, metrics: "http://" + metrics + "/metrics", log: logPath, cfg: cfgPath, proc: proc})
	}
	return out, nil
}

var refreshDur = regexp.MustCompile(`msg="fleet refresh".*dur=([0-9.]+m?s)`)
var refreshJobsRE = regexp.MustCompile(`msg="fleet refresh".*jobs=([0-9]+)`)

func refreshPasses(agents []*replica) ([]float64, int) {
	var durs []float64
	jobs := 0
	for _, a := range agents {
		f, err := os.Open(a.log) //nolint:gosec // G304: agent log under the study work dir
		if err != nil {
			continue
		}
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			line := sc.Text()
			m := refreshDur.FindStringSubmatch(line)
			if m == nil {
				continue
			}
			d, err := time.ParseDuration(m[1])
			if err != nil {
				continue
			}
			durs = append(durs, d.Seconds())
			if jm := refreshJobsRE.FindStringSubmatch(line); jm != nil {
				n, _ := strconv.Atoi(jm[1])
				if n > jobs {
					jobs = n
				}
			}
		}
		_ = f.Close()
	}
	return durs, jobs
}

func sameInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func percentile(v []float64, q float64) float64 {
	if len(v) == 0 {
		return 0
	}
	cp := append([]float64(nil), v...)
	for i := 1; i < len(cp); i++ {
		j := i
		for j > 0 && cp[j] < cp[j-1] {
			cp[j], cp[j-1] = cp[j-1], cp[j]
			j--
		}
	}
	if q >= 1 {
		return cp[len(cp)-1]
	}
	idx := int(q * float64(len(cp)-1))
	return cp[idx]
}
