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
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue/jetstream"
)

type scaleOpts struct {
	out       string
	report    string
	work      string
	jobs      int
	perActive int
	perLink   int
	drain     time.Duration
	marker    time.Duration
}

type replica struct {
	id      string
	metrics string
	log     string
	cfg     string
	proc    *child
}

type scaleReport struct {
	Host          string        `json:"host"`
	Git           string        `json:"git"`
	Jobs          int           `json:"jobs"`
	PerActive     int           `json:"per_active"`
	DrainTimeout  string        `json:"drain_timeout"`
	Docker        bool          `json:"docker"`
	Kubernetes    bool          `json:"kubernetes"`
	ScaleUp       scaleUpResult `json:"scale_up"`
	DrainFinish   drainResult   `json:"drain_finish"`
	DrainDeadline drainResult   `json:"drain_deadline"`
	PerLink       perLinkResult `json:"per_link"`
	NATS          natsLoad      `json:"nats"`
	Notes         []string      `json:"notes"`
	NotExercised  []string      `json:"not_exercised"`
}

type natsLoad struct {
	ScaleUpCPU float64 `json:"scale_up_cpu_cores"`
	ScaleUpRSS uint64  `json:"scale_up_rss_bytes"`
	CapCPU     float64 `json:"per_link_cpu_cores"`
	CapRSS     uint64  `json:"per_link_rss_bytes"`
}

type scaleUpResult struct {
	OneActive     int     `json:"one_replica_active"`
	PendingBefore int     `json:"pending_before"`
	AckBefore     int     `json:"ack_pending_before"`
	PickupSeconds float64 `json:"second_replica_pickup_s"`
	FleetSeconds  float64 `json:"fleet_full_s"`
	Active        []int   `json:"per_replica_active"`
	FleetActive   int     `json:"fleet_active"`
	PickupP50     float64 `json:"pickup_p50_s"`
	PickupP99     float64 `json:"pickup_p99_s"`
	OK            bool    `json:"ok"`
	Reason        string  `json:"reason,omitempty"`
}

type drainResult struct {
	Mode            string  `json:"mode"`
	ExitSeconds     float64 `json:"exit_s"`
	FinishedOnDrain int     `json:"finished_on_draining_replica"`
	HandedOff       int     `json:"handed_off"`
	FleetActive     int     `json:"remaining_replica_active"`
	Results         int     `json:"results"`
	Failed          int     `json:"failed"`
	Duplicates      int     `json:"duplicate_results"`
	Lost            int     `json:"lost"`
	ResultRate      float64 `json:"results_per_s"`
	PickupP50       float64 `json:"pickup_p50_s"`
	PickupP99       float64 `json:"pickup_p99_s"`
	Active          []int   `json:"per_replica_active"`
	OK              bool    `json:"ok"`
	Reason          string  `json:"reason,omitempty"`
}

type perLinkResult struct {
	Cap         int     `json:"per_link"`
	FleetActive int     `json:"fleet_active"`
	Active      []int   `json:"per_replica_active"`
	WantFleet   int     `json:"want_fleet"`
	FillSeconds float64 `json:"fill_s"`
	ResultRate  float64 `json:"results_per_s"`
	PickupP50   float64 `json:"pickup_p50_s"`
	PickupP99   float64 `json:"pickup_p99_s"`
	OK          bool    `json:"ok"`
	Reason      string  `json:"reason,omitempty"`
}

func runScale(args []string) int {
	opts, err := parseScaleFlags(args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	rep, err := executeScale(ctx, opts)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	sanitizeScale(rep)
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := os.MkdirAll(opts.out, 0o750); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := os.WriteFile(filepath.Join(opts.out, "scale.json"), append(raw, '\n'), 0o600); err != nil { //nolint:gosec // G703: operator-selected output directory
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	text := renderScale(rep)
	if err := os.WriteFile(opts.report, []byte(text), 0o600); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if _, err := fmt.Fprint(os.Stdout, text); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if !rep.ScaleUp.OK || !rep.DrainFinish.OK || !rep.DrainDeadline.OK || !rep.PerLink.OK {
		return 1
	}
	return 0
}

func parseScaleFlags(args []string) (scaleOpts, error) {
	fs := flag.NewFlagSet("load scale", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	out := fs.String("out", "test/load/results", "directory for scale.json")
	report := fs.String("report", "", "markdown report path (default test/load/SCALE.md)")
	work := fs.String("work", "", "scratch directory (default a new temp dir)")
	jobs := fs.Int("jobs", 400, "held transfers published at each phase")
	per := fs.Int("per-active", 200, "max_active on each replica")
	link := fs.Int("per-link", 50, "fleet-wide per-link cap in the cap phase")
	drain := fs.Duration("drain", 15*time.Second, "agent drain_timeout for the study")
	marker := fs.Duration("marker", 5*time.Second, "fakestorage performance-marker interval")
	if err := fs.Parse(args); err != nil {
		return scaleOpts{}, err
	}
	rep := *report
	if rep == "" {
		rep = "test/load/SCALE.md"
	}
	if *jobs < 2 || *per < 1 || *link < 1 {
		return scaleOpts{}, errors.New("jobs, per-active, and per-link must be positive")
	}
	return scaleOpts{
		out: *out, report: rep, work: *work, jobs: *jobs, perActive: *per,
		perLink: *link, drain: *drain, marker: *marker,
	}, nil
}

func executeScale(ctx context.Context, opts scaleOpts) (*scaleReport, error) {
	root, err := moduleRoot()
	if err != nil {
		return nil, err
	}
	raiseNoFile()
	work := opts.work
	if work == "" {
		work, err = os.MkdirTemp("", "rta-scale-")
		if err != nil {
			return nil, err
		}
	} else if err := os.MkdirAll(work, 0o750); err != nil {
		return nil, err
	}
	rep := &scaleReport{
		Host:         hostLine(),
		Git:          gitHEAD(ctx, root),
		Jobs:         opts.jobs,
		PerActive:    opts.perActive,
		DrainTimeout: opts.drain.String(),
		Docker:       lookPath("docker"),
		Kubernetes:   lookPath("kubectl") && clusterUp(ctx),
		NotExercised: []string{
			"KEDA ScaledObject reconcile and HPA replica changes: kubectl is not connected to a cluster on this VM",
			"Kubernetes SIGTERM via the kubelet: drain is exercised by sending SIGTERM to the agent process",
			"XRootD and dCache backends: docker is not available",
		},
	}
	if !rep.Docker {
		rep.Notes = append(rep.Notes, "docker was not on PATH")
	}

	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	agentBin := filepath.Join(work, "rta")
	fmt.Fprintln(os.Stderr, "building agent")
	if err := buildAgent(ctx, root, agentBin); err != nil {
		return nil, err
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

	ack := opts.perActive * 4
	ack = max(ack, opts.jobs)
	boot := agentFile(agentSpec{
		servers: cl.clientURLs(), caDir: certs.CADir, id: "rta-scale-boot",
		maxActive: opts.perActive, holding: opts.perActive, ackPending: ack,
		metrics: "127.0.0.1:1", drain: opts.drain.String(),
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
	nc, err := nats.Connect(strings.Join(cl.clientURLs(), ","), nats.Name("rta-scale"), nats.Timeout(10*time.Second))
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

	first, err := startOne(ctx, work, agentBin, certs.CADir, cl.clientURLs(), opts, ack, 0, 0)
	if err != nil {
		return nil, err
	}
	agents := []*replica{first}
	defer stopReplicas(agents)

	fmt.Fprintln(os.Stderr, "scale-up")
	natsBefore, _ := readProcSum(cl.pids())
	natsAt := time.Now()
	up, second, err := r.phaseScaleUp(ctx, work, agentBin, certs.CADir, cl.clientURLs(), first, opts, ack)
	if err != nil {
		return nil, err
	}
	rep.ScaleUp = up
	if natsAfter, err := readProcSum(cl.pids()); err == nil {
		rep.NATS.ScaleUpCPU = cpuDelta(natsBefore, natsAfter, time.Since(natsAt))
		rep.NATS.ScaleUpRSS = natsAfter.RSSBytes
	}
	fmt.Fprintf(os.Stderr, "scale-up ok=%v pickup=%.3fs fleet=%d active=%v %s\n", up.OK, up.PickupSeconds, up.FleetActive, up.Active, up.Reason)
	if second != nil {
		agents = append(agents, second)
	}
	if err := r.releaseAndWait(ctx, store, opts.jobs, 2*time.Minute); err != nil {
		return nil, err
	}
	if len(agents) < 2 {
		return rep, errors.New("scale-up did not start a second replica")
	}

	fmt.Fprintln(os.Stderr, "drain finish")
	finish, err := r.phaseDrain(ctx, agents, store, opts, false)
	if err != nil {
		return nil, err
	}
	rep.DrainFinish = finish
	fmt.Fprintf(os.Stderr, "drain finish ok=%v exit=%.3fs done=%d lost=%d dup=%d %s\n", finish.OK, finish.ExitSeconds, finish.Results, finish.Lost, finish.Duplicates, finish.Reason)
	agents[1], err = startOne(ctx, work, agentBin, certs.CADir, cl.clientURLs(), opts, ack, 0, 1)
	if err != nil {
		return nil, err
	}

	fmt.Fprintln(os.Stderr, "drain deadline")
	deadline, err := r.phaseDrain(ctx, agents, store, opts, true)
	if err != nil {
		return nil, err
	}
	rep.DrainDeadline = deadline
	fmt.Fprintf(os.Stderr, "drain deadline ok=%v exit=%.3fs done=%d lost=%d dup=%d %s\n", deadline.OK, deadline.ExitSeconds, deadline.Results, deadline.Lost, deadline.Duplicates, deadline.Reason)
	stopReplicas(agents)

	fmt.Fprintln(os.Stderr, "per-link caps")
	capBefore, _ := readProcSum(cl.pids())
	capAt := time.Now()
	capped, err := startReplicas(ctx, work, agentBin, certs.CADir, cl.clientURLs(), opts, ack, opts.perLink, 2)
	if err != nil {
		return nil, err
	}
	defer stopReplicas(capped)
	link, err := r.phasePerLink(ctx, capped, store, opts)
	if err != nil {
		return nil, err
	}
	rep.PerLink = link
	if capAfter, err := readProcSum(cl.pids()); err == nil {
		rep.NATS.CapCPU = cpuDelta(capBefore, capAfter, time.Since(capAt))
		rep.NATS.CapRSS = capAfter.RSSBytes
	}
	fmt.Fprintf(os.Stderr, "per-link ok=%v fleet=%d active=%v %s\n", link.OK, link.FleetActive, link.Active, link.Reason)
	return rep, nil
}

func sanitizeScale(rep *scaleReport) {
	if rep == nil {
		return
	}
	rep.ScaleUp.PickupSeconds = finite(rep.ScaleUp.PickupSeconds)
	rep.ScaleUp.FleetSeconds = finite(rep.ScaleUp.FleetSeconds)
	rep.ScaleUp.PickupP50 = finite(rep.ScaleUp.PickupP50)
	rep.ScaleUp.PickupP99 = finite(rep.ScaleUp.PickupP99)
	for _, d := range []*drainResult{&rep.DrainFinish, &rep.DrainDeadline} {
		d.ExitSeconds = finite(d.ExitSeconds)
		d.ResultRate = finite(d.ResultRate)
		d.PickupP50 = finite(d.PickupP50)
		d.PickupP99 = finite(d.PickupP99)
	}
	rep.PerLink.FillSeconds = finite(rep.PerLink.FillSeconds)
	rep.PerLink.ResultRate = finite(rep.PerLink.ResultRate)
	rep.PerLink.PickupP50 = finite(rep.PerLink.PickupP50)
	rep.PerLink.PickupP99 = finite(rep.PerLink.PickupP99)
	rep.NATS.ScaleUpCPU = finite(rep.NATS.ScaleUpCPU)
	rep.NATS.CapCPU = finite(rep.NATS.CapCPU)
}

func finite(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return v
}

func startReplicas(ctx context.Context, work, bin, ca string, servers []string, opts scaleOpts, ack, perLink, n int) ([]*replica, error) {
	out := make([]*replica, 0, n)
	for i := range n {
		rep, err := startOne(ctx, work, bin, ca, servers, opts, ack, perLink, i)
		if err != nil {
			stopReplicas(out)
			return nil, err
		}
		out = append(out, rep)
	}
	return out, nil
}

func startOne(ctx context.Context, work, bin, ca string, servers []string, opts scaleOpts, ack, perLink, i int) (*replica, error) {
	ports, err := freePorts(ctx, 1)
	if err != nil {
		return nil, err
	}
	metrics := "127.0.0.1:" + strconv.Itoa(ports[0])
	id := "rta-scale-" + strconv.Itoa(i)
	cfgPath := filepath.Join(work, id+".yaml")
	text := agentFile(agentSpec{
		servers: servers, caDir: ca, id: id, maxActive: opts.perActive,
		holding: opts.perActive, ackPending: ack, metrics: metrics,
		drain: opts.drain.String(), perLink: perLink,
	})
	if err := os.WriteFile(cfgPath, []byte(text), 0o600); err != nil {
		return nil, err
	}
	logPath := filepath.Join(work, fmt.Sprintf("%s-%d.log", id, time.Now().UnixNano()))
	proc, err := startLogged(ctx, logPath, nil, bin, "run", "--config", cfgPath)
	if err != nil {
		return nil, err
	}
	if err := waitURL(ctx, "http://"+metrics+"/metrics"); err != nil {
		proc.stop()
		return nil, fmt.Errorf("%s: %w\n%s", id, err, logTail(logPath))
	}
	return &replica{id: id, metrics: "http://" + metrics + "/metrics", log: logPath, cfg: cfgPath, proc: proc}, nil
}

func stopReplicas(agents []*replica) {
	for _, a := range agents {
		if a != nil && a.proc != nil {
			a.proc.stop()
		}
	}
}

func (r *runner) phaseScaleUp(ctx context.Context, work, bin, ca string, servers []string, first *replica, opts scaleOpts, ackPending int) (scaleUpResult, *replica, error) {
	out := scaleUpResult{}
	r.resetObs()
	ids, err := newIDs(opts.jobs)
	if err != nil {
		return out, nil, err
	}
	before, err := scrapeMany(ctx, []*replica{first})
	if err != nil {
		return out, nil, err
	}
	if err := r.publish(ctx, ids, "hold", opaqueToken(), "", ""); err != nil {
		return out, nil, err
	}
	if err := waitFleet(ctx, []*replica{first}, opts.perActive, 45*time.Second); err != nil {
		out.Reason = err.Error()
		return out, nil, nil //nolint:nilerr // phase failure is recorded on the report
	}
	active, err := replicaActive(ctx, []*replica{first})
	if err != nil {
		return out, nil, err
	}
	out.OneActive = active[0]
	pending, ack, err := laneLag(ctx, r.js)
	if err != nil {
		return out, nil, err
	}
	out.PendingBefore = pending
	out.AckBefore = ack
	start := time.Now()
	second, err := startOne(ctx, work, bin, ca, servers, opts, ackPending, 0, 1)
	if err != nil {
		return out, nil, err
	}
	if err := waitOneActive(ctx, second, 1, 30*time.Second); err != nil {
		out.Reason = "second replica did not pick up work: " + err.Error()
		return out, second, nil //nolint:nilerr // phase failure is recorded on the report
	}
	out.PickupSeconds = time.Since(start).Seconds()
	fleet := []*replica{first, second}
	if err := waitFleet(ctx, fleet, opts.jobs, 45*time.Second); err != nil {
		out.Reason = err.Error()
		act, _ := replicaActive(ctx, fleet)
		out.Active = act
		out.FleetActive = sumInts(act)
		return out, second, nil //nolint:nilerr // phase failure is recorded on the report
	}
	out.FleetSeconds = time.Since(start).Seconds()
	act, err := replicaActive(ctx, fleet)
	if err != nil {
		return out, second, err
	}
	out.Active = act
	out.FleetActive = sumInts(act)
	after, err := scrapeMany(ctx, fleet)
	if err != nil {
		return out, second, err
	}
	h := subHist(mergeHist(after.histograms["rta_queue_wait_seconds"]), mergeHist(before.histograms["rta_queue_wait_seconds"]))
	out.PickupP50 = quantile(0.50, h)
	out.PickupP99 = quantile(0.99, h)
	if out.OneActive < opts.perActive {
		out.Reason = fmt.Sprintf("first replica held %d, want %d", out.OneActive, opts.perActive)
		return out, second, nil
	}
	if len(act) < 2 || act[1] < 1 {
		out.Reason = "second replica stayed idle"
		return out, second, nil
	}
	if out.FleetActive < opts.jobs {
		out.Reason = fmt.Sprintf("fleet active %d, want %d", out.FleetActive, opts.jobs)
		return out, second, nil
	}
	out.OK = true
	return out, second, nil
}

func (r *runner) phaseDrain(ctx context.Context, agents []*replica, store *storeClient, opts scaleOpts, deadline bool) (drainResult, error) {
	mode := "finish"
	if deadline {
		mode = "deadline"
	}
	out := drainResult{Mode: mode}
	r.resetObs()
	ids, err := newIDs(opts.jobs)
	if err != nil {
		return out, err
	}
	if err := r.publish(ctx, ids, "hold", opaqueToken(), "", ""); err != nil {
		return out, err
	}
	if err := waitFleet(ctx, agents, opts.jobs, 45*time.Second); err != nil {
		out.Reason = err.Error()
		return out, nil //nolint:nilerr // phase failure is recorded on the report
	}
	act, err := replicaActive(ctx, agents)
	if err != nil {
		return out, err
	}
	out.Active = act
	held := 0
	if len(act) > 1 {
		held = act[1]
	}
	before, err := scrapeMany(ctx, agents)
	if err != nil {
		return out, err
	}
	start := time.Now()
	wait := opts.drain + 20*time.Second
	if err := agents[1].proc.SignalTERM(); err != nil {
		return out, err
	}
	if !deadline {
		// Copies already on the wire finish when fakestorage releases
		// them. A COPY that starts after that release still holds, so
		// keep releasing until the draining replica exits.
		go r.keepReleasing(ctx, store, agents[1].proc)
	}
	if err := agents[1].proc.waitExit(wait); err != nil {
		out.Reason = err.Error() + "\n" + logTail(agents[1].log)
		return out, nil //nolint:nilerr // phase failure is recorded on the report
	}
	out.ExitSeconds = time.Since(start).Seconds()
	if deadline {
		remain, err := replicaActive(ctx, agents[:1])
		if err != nil {
			return out, err
		}
		out.FleetActive = sumInts(remain)
		pending, ack, lagErr := laneLag(ctx, r.js)
		if lagErr != nil {
			return out, lagErr
		}
		fmt.Fprintf(os.Stderr, "after deadline drain pending=%d ack=%d remaining_active=%d\n", pending, ack, out.FleetActive)
	}
	if err := r.releaseUntilDone(ctx, store, ids, 2*time.Minute); err != nil {
		out.Lost = len(ids) - r.known(ids)
		out.Reason = err.Error()
	}
	out.Results = r.stateCount(ids, string(msg.StatusDone))
	out.Failed = r.stateCount(ids, string(msg.StatusFailed))
	out.Duplicates = r.duplicates(ids)
	out.Lost = len(ids) - r.known(ids)
	elapsed := time.Since(start).Seconds()
	if elapsed > 0 {
		out.ResultRate = float64(out.Results) / elapsed
	}
	after, err := scrapeMany(ctx, agents[:1])
	if err != nil {
		return out, err
	}
	h := subHist(mergeHist(after.histograms["rta_queue_wait_seconds"]), mergeHist(before.histograms["rta_queue_wait_seconds"]))
	out.PickupP50 = quantile(0.50, h)
	out.PickupP99 = quantile(0.99, h)
	if !logHas(agents[1].log, "draining") {
		out.Reason = "draining replica did not log drain"
		return out, nil
	}
	if deadline {
		out.HandedOff = held
		if !logHas(agents[1].log, "drain deadline") && !logHas(agents[1].log, "released") {
			out.Reason = "deadline drain did not release leases"
			return out, nil
		}
	} else {
		out.FinishedOnDrain = held
		if logHas(agents[1].log, "drain deadline") {
			out.Reason = "finish drain hit the deadline"
			return out, nil
		}
	}
	if out.Failed > 0 || out.Lost > 0 {
		if out.Reason == "" {
			out.Reason = fmt.Sprintf("failed %d lost %d", out.Failed, out.Lost)
		}
		return out, nil
	}
	if out.Results != len(ids) {
		out.Reason = fmt.Sprintf("DONE %d of %d", out.Results, len(ids))
		return out, nil
	}
	out.OK = true
	return out, nil
}

func (r *runner) phasePerLink(ctx context.Context, agents []*replica, store *storeClient, opts scaleOpts) (perLinkResult, error) {
	out := perLinkResult{Cap: opts.perLink, WantFleet: opts.perLink}
	r.resetObs()
	n := opts.jobs
	n = max(n, out.WantFleet*2)
	ids, err := newIDs(n)
	if err != nil {
		return out, err
	}
	started := time.Now()
	if err := r.publish(ctx, ids, "hold", opaqueToken(), "", ""); err != nil {
		return out, err
	}
	deadline := time.Now().Add(30 * time.Second)
	var last []int
	filled := time.Time{}
	for time.Now().Before(deadline) {
		act, err := replicaActive(ctx, agents)
		if err != nil {
			return out, err
		}
		last = act
		if sumInts(act) >= out.WantFleet && eachAtMost(act, opts.perLink) {
			filled = time.Now()
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if filled.IsZero() {
		filled = time.Now()
	}
	out.FillSeconds = filled.Sub(started).Seconds()
	// Confirm the fleet does not climb past the cap. This wait is not
	// part of fill_s.
	time.Sleep(2 * time.Second)
	act, err := replicaActive(ctx, agents)
	if err != nil {
		return out, err
	}
	out.Active = act
	out.FleetActive = sumInts(act)
	releaseAt := time.Now()
	if err := r.releaseUntilDone(ctx, store, ids, 2*time.Minute); err != nil {
		out.Reason = err.Error()
		return out, nil //nolint:nilerr // phase failure is recorded on the report
	}
	if elapsed := time.Since(releaseAt).Seconds(); elapsed > 0 {
		out.ResultRate = float64(len(ids)) / elapsed
	}
	if snap, scrapeErr := scrapeMany(ctx, agents); scrapeErr == nil {
		h := mergeHist(snap.histograms["rta_queue_wait_seconds"])
		out.PickupP50 = quantile(0.50, h)
		out.PickupP99 = quantile(0.99, h)
	}
	if out.FleetActive != out.WantFleet {
		out.Reason = fmt.Sprintf("fleet active %d, want %d (per replica %v, last %v)", out.FleetActive, out.WantFleet, act, last)
		return out, nil
	}
	if !eachAtMost(act, opts.perLink) {
		out.Reason = fmt.Sprintf("a replica exceeded per_link %d: %v", opts.perLink, act)
		return out, nil
	}
	out.OK = true
	return out, nil
}

func (r *runner) releaseAndWait(ctx context.Context, store *storeClient, n int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if err := store.release(ctx); err != nil {
			return err
		}
		r.mu.Lock()
		got := len(r.got)
		r.mu.Unlock()
		if got >= n {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	r.mu.Lock()
	got := len(r.got)
	r.mu.Unlock()
	return fmt.Errorf("only %d results after release", got)
}

func (r *runner) releaseUntilDone(ctx context.Context, store *storeClient, ids []string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if err := store.release(ctx); err != nil {
			return err
		}
		if r.known(ids) >= len(ids) {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("lost %d results", len(ids)-r.known(ids))
}

func (r *runner) keepReleasing(ctx context.Context, store *storeClient, proc *child) {
	for proc != nil && !proc.exited() {
		_ = store.release(ctx)
		time.Sleep(100 * time.Millisecond)
	}
}

func logHas(path, needle string) bool {
	raw, err := os.ReadFile(path) //nolint:gosec // G304: agent log under the study work dir
	if err != nil {
		return false
	}
	return strings.Contains(string(raw), needle)
}

func (r *runner) resetObs() {
	r.mu.Lock()
	r.got = map[string]obs{}
	r.seen = map[string]int{}
	r.mu.Unlock()
}

func scrapeMany(ctx context.Context, agents []*replica) (metricSnap, error) {
	sum := metricSnap{gauges: map[string]float64{}, histograms: map[string]histogram{}}
	for _, a := range agents {
		if a == nil || a.proc.exited() {
			continue
		}
		snap, err := scrapeMetrics(ctx, a.metrics)
		if err != nil {
			return sum, err
		}
		for k, v := range snap.gauges {
			sum.gauges[k] += v
		}
		for name, h := range snap.histograms {
			cur := sum.histograms[name]
			cur.count += h.count
			cur.sum += h.sum
			cur.buckets = append(cur.buckets, h.buckets...)
			sum.histograms[name] = cur
		}
	}
	return sum, nil
}

func replicaActive(ctx context.Context, agents []*replica) ([]int, error) {
	out := make([]int, len(agents))
	for i, a := range agents {
		if a == nil || a.proc.exited() {
			continue
		}
		snap, err := scrapeMetrics(ctx, a.metrics)
		if err != nil {
			return nil, err
		}
		out[i] = int(snap.gauges["rta_transfers_active"])
	}
	return out, nil
}

func waitFleet(ctx context.Context, agents []*replica, want int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var last int
	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return err
		}
		act, err := replicaActive(ctx, agents)
		if err != nil {
			return err
		}
		last = sumInts(act)
		if last >= want {
			return nil
		}
		time.Sleep(200 * time.Millisecond)
	}
	return fmt.Errorf("fleet active %d, want %d", last, want)
}

func waitOneActive(ctx context.Context, a *replica, want int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if a.proc.exited() {
			return errors.New("replica exited")
		}
		act, err := replicaActive(ctx, []*replica{a})
		if err != nil {
			return err
		}
		if len(act) == 1 && act[0] >= want {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("replica %s did not reach %d active", a.id, want)
}

func laneLag(ctx context.Context, js natsjs.JetStream) (pending, ack int, err error) {
	cons, err := js.Consumer(ctx, "RTA_JOBS", "rta-normal")
	if err != nil {
		return 0, 0, err
	}
	info, err := cons.Info(ctx)
	if err != nil {
		return 0, 0, err
	}
	n := int(min(info.NumPending, uint64(^uint(0)>>1))) //nolint:gosec // G115: pending fits in int on this harness
	return n, info.NumAckPending, nil
}

func sumInts(v []int) int {
	n := 0
	for _, x := range v {
		n += x
	}
	return n
}

func cpuDelta(before, after procSample, dt time.Duration) float64 {
	if dt <= 0 {
		return 0
	}
	return (after.CPUSeconds - before.CPUSeconds) / dt.Seconds()
}

func eachAtMost(v []int, capN int) bool {
	for _, x := range v {
		if x > capN {
			return false
		}
	}
	return true
}

func lookPath(name string) bool {
	_, err := exec.LookPath(name)
	return err == nil
}

func clusterUp(ctx context.Context) bool {
	if !lookPath("kubectl") {
		return false
	}
	cmd := exec.CommandContext(ctx, "kubectl", "cluster-info")
	return cmd.Run() == nil
}

func hostLine() string {
	return runtime.GOOS + "/" + runtime.GOARCH
}

func mergeHist(h histogram) histogram {
	if len(h.buckets) == 0 {
		return h
	}
	byLE := map[float64]float64{}
	order := make([]float64, 0, len(h.buckets))
	for _, b := range h.buckets {
		if _, ok := byLE[b.le]; !ok {
			order = append(order, b.le)
		}
		byLE[b.le] += b.count
	}
	out := histogram{sum: h.sum, count: h.count}
	for _, le := range order {
		out.buckets = append(out.buckets, sample{le: le, count: byLE[le]})
	}
	return out
}

func renderScale(rep *scaleReport) string {
	var b strings.Builder
	b.WriteString("# Scale-up and scale-down validation\n\n")
	b.WriteString("Measured by `go run ./test/load scale` on this host. Two `rta` processes share one 3-node JetStream cluster and fakestorage. Kubernetes, KEDA, and Docker were not available, so the ScaledObject and the kubelet SIGTERM path were not exercised. Drain is the same SIGTERM handler the kubelet invokes.\n\n")
	fmt.Fprintf(&b, "| | |\n| --- | --- |\n| host | %s |\n| git | %s |\n| jobs | %d |\n| max_active per replica | %d |\n| drain_timeout | %s |\n| docker | %v |\n| kubernetes | %v |\n\n",
		rep.Host, rep.Git, rep.Jobs, rep.PerActive, rep.DrainTimeout, rep.Docker, rep.Kubernetes)
	b.WriteString("## Scale-up\n\n")
	fmt.Fprintf(&b, "One replica filled to `max_active`. A second replica was then started. Pickup is the time until that replica reported `rta_transfers_active` > 0.\n\n")
	fmt.Fprintf(&b, "| | |\n| --- | --- |\n| first replica active | %d |\n| pending before scale-up | %d |\n| ack pending before scale-up | %d |\n| second replica pickup s | %.3f |\n| fleet full s | %.3f |\n| per-replica active | %v |\n| fleet active | %d |\n| pickup p50 / p99 s | %.3f / %.3f |\n| ok | %v |\n",
		rep.ScaleUp.OneActive, rep.ScaleUp.PendingBefore, rep.ScaleUp.AckBefore, rep.ScaleUp.PickupSeconds, rep.ScaleUp.FleetSeconds, rep.ScaleUp.Active, rep.ScaleUp.FleetActive, rep.ScaleUp.PickupP50, rep.ScaleUp.PickupP99, rep.ScaleUp.OK)
	if rep.ScaleUp.Reason != "" {
		fmt.Fprintf(&b, "\n%s\n", rep.ScaleUp.Reason)
	}
	writeDrain(&b, "Drain finish", rep.DrainFinish)
	writeDrain(&b, "Drain deadline", rep.DrainDeadline)
	b.WriteString("\n## Per-link caps\n\n")
	fmt.Fprintf(&b, "Each replica has `per_link` %d. The fleet cap is shared, so two replicas should admit %d transfers on the shared fakestorage link.\n\n", rep.PerLink.Cap, rep.PerLink.WantFleet)
	fmt.Fprintf(&b, "| | |\n| --- | --- |\n| fleet active | %d |\n| per-replica active | %v |\n| fill s | %.3f |\n| results/s | %.1f |\n| pickup p50 / p99 s | %.3f / %.3f |\n| ok | %v |\n",
		rep.PerLink.FleetActive, rep.PerLink.Active, rep.PerLink.FillSeconds, rep.PerLink.ResultRate, rep.PerLink.PickupP50, rep.PerLink.PickupP99, rep.PerLink.OK)
	if rep.PerLink.Reason != "" {
		fmt.Fprintf(&b, "\n%s\n", rep.PerLink.Reason)
	}
	b.WriteString("\n## NATS load\n\n")
	fmt.Fprintf(&b, "| | |\n| --- | --- |\n| scale-up NATS CPU cores | %.3f |\n| scale-up NATS RSS MiB | %.1f |\n| per-link NATS CPU cores | %.3f |\n| per-link NATS RSS MiB | %.1f |\n",
		rep.NATS.ScaleUpCPU, float64(rep.NATS.ScaleUpRSS)/(1024*1024), rep.NATS.CapCPU, float64(rep.NATS.CapRSS)/(1024*1024))
	b.WriteString("\n## Not exercised\n\n")
	for _, line := range rep.NotExercised {
		fmt.Fprintf(&b, "- %s\n", line)
	}
	if len(rep.Notes) > 0 {
		b.WriteString("\n## Notes\n\n")
		for _, line := range rep.Notes {
			fmt.Fprintf(&b, "- %s\n", line)
		}
	}
	return b.String()
}

func writeDrain(b *strings.Builder, title string, d drainResult) {
	fmt.Fprintf(b, "\n## %s\n\n", title)
	fmt.Fprintf(b, "| | |\n| --- | --- |\n| exit s | %.3f |\n| per-replica active before SIGTERM | %v |\n| finished on draining replica | %d |\n| handed off | %d |\n| remaining replica active after drain | %d |\n| DONE | %d |\n| failed | %d |\n| duplicate results | %d |\n| lost | %d |\n| results/s | %.1f |\n| pickup p50 / p99 s | %.3f / %.3f |\n| ok | %v |\n",
		d.ExitSeconds, d.Active, d.FinishedOnDrain, d.HandedOff, d.FleetActive, d.Results, d.Failed, d.Duplicates, d.Lost, d.ResultRate, d.PickupP50, d.PickupP99, d.OK)
	if d.Reason != "" {
		fmt.Fprintf(b, "\n%s\n", d.Reason)
	}
}
