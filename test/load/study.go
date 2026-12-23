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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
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

type runOpts struct {
	out        string
	report     string
	work       string
	points     []int
	sample     time.Duration
	soak       time.Duration
	marker     time.Duration
	cancels    int
	backend    string
	xrootdSrc  string
	xrootdDst  string
	xrootdTok  string
	xrootdCA   string
	experiment bool
}

func runReport(args []string) int {
	fs := flag.NewFlagSet("load report", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	in := fs.String("in", "test/load/results/results.json", "results written by load run")
	out := fs.String("out", "test/load/REPORT.md", "markdown report")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	raw, err := os.ReadFile(*in) //nolint:gosec // G304: operator-selected results path
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	var study Study
	if err := json.Unmarshal(raw, &study); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	study.Recommendation = recommend(&study)
	if err := os.WriteFile(*out, []byte(renderReport(&study)), 0o600); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func runStudy(args []string) int {
	opts, err := parseRunFlags(args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := execute(ctx, opts); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func parseRunFlags(args []string) (runOpts, error) {
	fs := flag.NewFlagSet("load run", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	out := fs.String("out", "test/load/results", "directory for results.json and profiles")
	report := fs.String("report", "", "markdown report path (default <out>/REPORT.md)")
	work := fs.String("work", "", "scratch directory (default a new temp dir)")
	points := fs.String("points", "100,1000,5000,10000,20000", "concurrency ladder")
	sample := fs.Duration("sample", 35*time.Second, "steady-state sample at each point")
	soak := fs.Duration("soak", 0, "hold at the peak after the ladder (0 skips)")
	marker := fs.Duration("marker", 5*time.Second, "fakestorage performance-marker interval")
	cancels := fs.Int("cancels", 10, "cancel probes at each point")
	backend := fs.String("backend", "fake", "fake, xrootd, or dcache")
	xsrc := fs.String("xrootd-src", "", "source base URL for --backend xrootd")
	xdst := fs.String("xrootd-dst", "", "destination base URL for --backend xrootd")
	xtok := fs.String("xrootd-token", "", "bearer token for --backend xrootd")
	xca := fs.String("xrootd-ca", "", "hashed CA directory for --backend xrootd")
	exp := fs.Bool("experiments", true, "run pool, marker, and token experiments")
	if err := fs.Parse(args); err != nil {
		return runOpts{}, err
	}
	parsed, err := parsePoints(*points)
	if err != nil {
		return runOpts{}, err
	}
	rep := *report
	if rep == "" {
		rep = filepath.Join(*out, "REPORT.md")
	}
	return runOpts{
		out: *out, report: rep, work: *work, points: parsed,
		sample: *sample, soak: *soak, marker: *marker, cancels: *cancels,
		backend: *backend, xrootdSrc: *xsrc, xrootdDst: *xdst, xrootdTok: *xtok, xrootdCA: *xca,
		experiment: *exp,
	}, nil
}

func parsePoints(s string) ([]int, error) {
	var out []int
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		n, err := parsePoint(part)
		if err != nil || n < 1 {
			return nil, fmt.Errorf("bad concurrency point %q", part)
		}
		out = append(out, n)
	}
	if len(out) == 0 {
		return nil, errors.New("no concurrency points")
	}
	return out, nil
}

func parsePoint(s string) (int, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	mult := 1
	if strings.HasSuffix(s, "k") {
		mult = 1000
		s = strings.TrimSuffix(s, "k")
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0, err
	}
	return n * mult, nil
}

func execute(ctx context.Context, opts runOpts) error {
	if opts.backend == "dcache" {
		return errors.New("dCache ladder is not available: RAH-33 is not in this tree (test/integration has no dCache service)")
	}
	if opts.backend == "xrootd" && (opts.xrootdSrc == "" || opts.xrootdDst == "" || opts.xrootdTok == "" || opts.xrootdCA == "") {
		return errors.New("xrootd backend needs --xrootd-src, --xrootd-dst, --xrootd-token, and --xrootd-ca (see test/load/README.md)")
	}
	if opts.backend != "fake" && opts.backend != "xrootd" {
		return fmt.Errorf("unknown backend %q", opts.backend)
	}
	root, err := moduleRoot()
	if err != nil {
		return err
	}
	raiseNoFile()
	work := opts.work
	if work == "" {
		work, err = os.MkdirTemp("", "rta-load-")
		if err != nil {
			return err
		}
	} else if err := os.MkdirAll(work, 0o750); err != nil {
		return err
	}
	if err := os.MkdirAll(opts.out, 0o750); err != nil {
		return err
	}
	study := newStudy(ctx, root, opts)
	r := &runner{
		ctx: ctx, study: study, opts: opts, got: map[string]obs{}, seen: map[string]int{},
		profDir: filepath.Join(opts.out, "profiles"), xrootd: opts.backend == "xrootd",
	}
	var extra []*child
	defer func() {
		r.flush(opts)
		for _, p := range extra {
			p.stop()
		}
		if r.cl != nil {
			r.cl.close()
		}
		if r.results != nil {
			r.results.Stop()
		}
		if r.nc != nil {
			r.nc.Close()
		}
	}()

	exe, err := os.Executable()
	if err != nil {
		return err
	}
	agentBin := filepath.Join(work, "rta")
	fmt.Fprintln(os.Stderr, "building pprof agent")
	if err := buildAgent(ctx, root, agentBin); err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "starting 3-node jetstream")
	cl, err := startCluster(ctx, filepath.Join(work, "nats"), exe, 256<<20, 1<<30)
	if err != nil {
		return err
	}
	r.cl = cl
	if err := cl.waitReady(ctx); err != nil {
		return err
	}
	caDir := opts.xrootdCA
	if !r.xrootd {
		certs, err := writeCerts(filepath.Join(work, "certs"))
		if err != nil {
			return err
		}
		caDir = certs.CADir
		port, err := freePorts(ctx, 1)
		if err != nil {
			return err
		}
		addr := "127.0.0.1:" + strconv.Itoa(port[0])
		fmt.Fprintln(os.Stderr, "starting fakestorage", addr)
		proc, err := startLogged(ctx, filepath.Join(work, "store.log"), nil, exe,
			"store", "-listen", addr, "-cert", certs.CertFile, "-key", certs.KeyFile, "-marker", opts.marker.String())
		if err != nil {
			return err
		}
		extra = append(extra, proc)
		r.baseURL = "https://" + addr
		r.store = &storeClient{base: r.baseURL, http: tlsClient(certs.CAPool)}
		if err := waitHealthy(ctx, r.store); err != nil {
			return err
		}
	}
	ceiling := 10
	for _, p := range opts.points {
		if p > ceiling {
			ceiling = p
		}
	}
	study.Ceiling = ceiling
	ports, err := freePorts(ctx, 2)
	if err != nil {
		return err
	}
	metricsAddr := "127.0.0.1:" + strconv.Itoa(ports[0])
	pprofAddr := "127.0.0.1:" + strconv.Itoa(ports[1])
	yaml := agentYAML(cl.clientURLs(), caDir, ceiling, metricsAddr)
	cfgPath := filepath.Join(work, "rta.yaml")
	if err := os.WriteFile(cfgPath, []byte(yaml), 0o600); err != nil {
		return err
	}
	cfg, err := config.Parse([]byte(yaml), nil)
	if err != nil {
		return err
	}
	study.SessionCache = cfg.HTTP.SessionCacheSize
	fmt.Fprintln(os.Stderr, "provisioning jetstream")
	initCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	_, err = jetstream.Init(initCtx, cfg, jetstream.Options{Apply: true, VOs: []string{voName}})
	cancel()
	if err != nil {
		return err
	}
	nc, err := nats.Connect(strings.Join(cl.clientURLs(), ","),
		nats.Name("rta-load"),
		nats.Timeout(10*time.Second),
		nats.ErrorHandler(func(_ *nats.Conn, sub *nats.Subscription, err error) {
			subj := ""
			if sub != nil {
				subj = sub.Subject
			}
			fmt.Fprintf(os.Stderr, "nats error subject=%s: %v\n", subj, err)
		}),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			fmt.Fprintf(os.Stderr, "nats disconnect: %v\n", err)
		}),
	)
	if err != nil {
		return err
	}
	r.nc = nc
	js, err := natsjs.New(nc)
	if err != nil {
		return err
	}
	r.js = js
	kv, err := js.KeyValue(ctx, "rta_cancel")
	if err != nil {
		return err
	}
	r.kv = kv
	if err := r.subscribe(); err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "starting agent")
	agentLog := filepath.Join(work, "agent.log")
	env := append(os.Environ(), "LOAD_PPROF_ADDR="+pprofAddr)
	agent, err := startLogged(ctx, agentLog, env, agentBin, "run", "--config", cfgPath)
	if err != nil {
		return err
	}
	extra = append(extra, agent)
	r.agent = agent
	r.agentPID = agent.cmd.Process.Pid
	r.metricsURL = "http://" + metricsAddr + "/metrics"
	r.pprofURL = "http://" + pprofAddr
	if err := waitURL(ctx, r.metricsURL); err != nil {
		return fmt.Errorf("%w\n%s", err, logTail(agentLog))
	}
	if _, err := fetchRuntime(ctx, r.pprofURL); err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "agent ready", r.metricsURL, r.pprofURL)

	if opts.experiment && r.store != nil {
		fmt.Fprintln(os.Stderr, "pool experiment")
		pool, err := r.poolExperiment(ctx, 200)
		if err != nil {
			r.note("pool experiment: " + err.Error())
		} else {
			study.Pool = pool
		}
		if err := r.waitIdle(); err != nil {
			return err
		}
		// Idle connections from the pool experiment stay open until the
		// default idle timeout. Wait for them, and keep going if the
		// gauge has not returned to zero: the ladder records open and
		// idle counts separately.
		if err := r.waitConnsIdle(100 * time.Second); err != nil {
			r.note("pool experiment: " + err.Error())
		}
	}

	var lastStable int
	for i, target := range opts.points {
		fmt.Fprintf(os.Stderr, "ladder %d\n", target)
		capture := true
		point, err := r.runPoint(ctx, target, capture)
		if err != nil {
			return err
		}
		study.Ladder = append(study.Ladder, point)
		if !point.Stable {
			study.Peak, study.PeakReason = peakOf(study.Ladder)
			break
		}
		lastStable = target
		if i == len(opts.points)-1 {
			study.Peak, study.PeakReason = peakOf(study.Ladder)
		}
	}
	if opts.experiment && lastStable > 0 {
		fmt.Fprintln(os.Stderr, "experiments")
		if err := r.experiments(ctx, lastStable); err != nil {
			r.note("experiments: " + err.Error())
		}
	}
	if opts.soak > 0 && lastStable > 0 {
		fmt.Fprintln(os.Stderr, "soak", opts.soak, "at", lastStable)
		soak, err := r.soak(ctx, lastStable, opts.soak)
		if err != nil {
			r.note("soak: " + err.Error())
		}
		study.Soak = soak
	}
	study.Peak, study.PeakReason = peakOf(study.Ladder)
	study.Recommendation = recommend(study)
	fmt.Fprintf(os.Stderr, "peak %d (%s)\n", study.Peak, study.PeakReason)
	return nil
}

func (r *runner) subscribe() error {
	cons, err := r.js.OrderedConsumer(r.ctx, "RTA_RESULTS", natsjs.OrderedConsumerConfig{
		FilterSubjects: []string{"rta.v1.results." + voName},
		DeliverPolicy:  natsjs.DeliverAllPolicy,
	})
	if err != nil {
		return err
	}
	cc, err := cons.Consume(func(m natsjs.Msg) {
		res, err := msg.ParseTransferResult(m.Data())
		if err != nil {
			return
		}
		r.remember(res)
	})
	if err != nil {
		return err
	}
	r.results = cc
	if _, err := r.nc.Subscribe("rta.v1.token.>", func(m *nats.Msg) {
		r.tokenReqs.Add(1)
		exp := time.Now().Add(6 * time.Hour).Unix()
		reply, err := msg.NewTokenReply(jwtExp(exp), exp)
		if err != nil {
			return
		}
		raw, err := msg.Encode(reply)
		if err != nil {
			return
		}
		_ = m.Respond(raw)
	}); err != nil {
		return err
	}
	return r.nc.FlushTimeout(5 * time.Second)
}

func (r *runner) soak(ctx context.Context, n int, d time.Duration) (*SoakResult, error) {
	ids, err := newIDs(n)
	if err != nil {
		return nil, err
	}
	if err := r.publish(ctx, ids, "hold", opaqueToken(), "", ""); err != nil {
		return nil, err
	}
	if _, reason, err := r.waitActive(n, rampTimeout(n), ids); err != nil {
		return nil, err
	} else if reason != "" {
		_, _, _ = r.finishPoint(ctx, ids)
		return nil, errString(reason)
	}
	out := &SoakResult{Concurrency: n}
	sampleBegan := time.Now()
	var samples []ResourceSample
	var stopped string
	first := 30 * time.Second
	first = min(first, d)
	part, err := r.sampleFor(first, 5*time.Second)
	samples = append(samples, part...)
	if stop, ok := errors.AsType[stopReason](err); ok {
		stopped = stop.text
	} else if err != nil {
		_, _, _ = r.finishPoint(ctx, ids)
		return nil, err
	}
	if stopped == "" {
		saved, perr := saveProfiles(ctx, r.pprofURL, r.profDir, "soak-start")
		if perr != nil {
			r.note("soak-start profiles: " + perr.Error())
		} else {
			r.study.Profiles = append(r.study.Profiles, saved...)
		}
		if remain := d - first; remain > 0 {
			part, err = r.sampleFor(remain, 5*time.Second)
			samples = append(samples, part...)
			if stop, ok := errors.AsType[stopReason](err); ok {
				stopped = stop.text
			} else if err != nil {
				_, _, _ = r.finishPoint(ctx, ids)
				return nil, err
			}
		}
		saved, perr = saveProfiles(ctx, r.pprofURL, r.profDir, "soak-end")
		if perr != nil {
			r.note("soak-end profiles: " + perr.Error())
		} else {
			r.study.Profiles = append(r.study.Profiles, saved...)
		}
	}
	if _, _, err := r.finishPoint(ctx, ids); err != nil {
		return nil, err
	}
	start := windowSummary(samples, 5*time.Second, false)
	end := windowSummary(samples, 5*time.Second, true)
	out.DurationSeconds = time.Since(sampleBegan).Seconds()
	out.Start = start
	out.End = end
	out.RSSDelta = deltaBytes(end.RSSMedian, start.RSSMedian)
	out.HeapDelta = deltaBytes(end.HeapMedian, start.HeapMedian)
	out.GoroutineDelta = end.GoroutineMed - start.GoroutineMed
	out.FDDelta = end.FDMedian - start.FDMedian
	out.StoppedEarly = stopped
	out.Samples = samples
	return out, nil
}

func deltaBytes(end, start uint64) int64 {
	if end >= start {
		return int64(end - start) //nolint:gosec // G115: RSS and heap stay well below MaxInt64
	}
	return -int64(start - end) //nolint:gosec // G115: RSS and heap stay well below MaxInt64
}

func windowSummary(samples []ResourceSample, every time.Duration, fromEnd bool) ResourceSummary {
	need := int(time.Minute / every)
	need = max(need, 1)
	if len(samples) == 0 {
		return ResourceSummary{}
	}
	if need > len(samples) {
		need = len(samples)
	}
	part := samples[:need]
	if fromEnd {
		part = samples[len(samples)-need:]
	}
	agent, _ := summarize(part)
	return agent
}

func (r *runner) flush(opts runOpts) {
	if r.study == nil {
		return
	}
	r.study.Finished = time.Now().UTC().Format(time.RFC3339)
	if r.study.Peak == 0 {
		r.study.Peak, r.study.PeakReason = peakOf(r.study.Ladder)
	}
	if r.study.Recommendation.MaxActive == 0 {
		r.study.Recommendation = recommend(r.study)
	}
	raw, err := json.MarshalIndent(r.study, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return
	}
	path := filepath.Join(opts.out, "results.json")
	if err := os.WriteFile(path, append(raw, '\n'), 0o600); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return
	}
	text := renderReport(r.study)
	if err := os.WriteFile(opts.report, []byte(text), 0o600); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return
	}
	fmt.Fprintln(os.Stderr, "wrote", path)
	fmt.Fprintln(os.Stderr, "wrote", opts.report)
}

func newStudy(ctx context.Context, root string, opts runOpts) *Study {
	total, avail, _ := meminfo()
	kernel, _ := os.ReadFile("/proc/sys/kernel/osrelease")
	compose, _ := os.ReadFile(filepath.Join(root, "test/integration/docker-compose.yml")) //nolint:gosec // G304: path is inside the module root
	_, dockerErr := exec.LookPath("docker")
	s := &Study{
		Started:         time.Now().UTC().Format(time.RFC3339),
		Git:             gitHEAD(ctx, root),
		Go:              runtime.Version(),
		OS:              runtime.GOOS,
		Arch:            runtime.GOARCH,
		Kernel:          strings.TrimSpace(string(kernel)),
		CPUs:            runtime.NumCPU(),
		MemTotal:        total,
		MemAvailable:    avail,
		Docker:          dockerErr == nil,
		DCacheInCompose: bytes.Contains(bytes.ToLower(compose), []byte("dcache")),
		Backend:         opts.backend,
		XRootDRan:       opts.backend == "xrootd",
		Marker:          opts.marker.String(),
		SampleSeconds:   opts.sample.Seconds(),
	}
	if !s.Docker {
		s.Notes = append(s.Notes, "docker was not on PATH, so the XRootD ladder was not started")
	}
	if !s.DCacheInCompose {
		s.Notes = append(s.Notes, "test/integration/docker-compose.yml has no dCache service (RAH-33 is not merged)")
	}
	return s
}

func gitHEAD(ctx context.Context, root string) string {
	cmd := exec.CommandContext(ctx, "git", "rev-parse", "HEAD")
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		return "unknown"
	}
	desc := exec.CommandContext(ctx, "git", "status", "--porcelain")
	desc.Dir = root
	dirty, _ := desc.Output()
	head := strings.TrimSpace(string(out))
	if len(bytes.TrimSpace(dirty)) > 0 {
		return head + " (dirty)"
	}
	return head
}

func moduleRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("go.mod not found")
		}
		dir = parent
	}
}

func buildAgent(ctx context.Context, root, dest string) error {
	cmd := exec.CommandContext(ctx, "go", "build", "-tags", "pprof", "-trimpath", "-o", dest, "./cmd/rta") //nolint:gosec // G204: dest is the study work binary
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("build agent: %w: %s", err, out)
	}
	return nil
}

func raiseNoFile() {
	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
		return
	}
	lim.Cur = lim.Max
	_ = syscall.Setrlimit(syscall.RLIMIT_NOFILE, &lim)
}

func waitHealthy(ctx context.Context, store *storeClient) error {
	deadline := time.Now().Add(15 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := store.healthy(ctx)
		if err == nil {
			return nil
		}
		last = err
		time.Sleep(200 * time.Millisecond)
	}
	return fmt.Errorf("store not healthy: %w", last)
}

func waitURL(ctx context.Context, url string) error {
	deadline := time.Now().Add(15 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := scrapeMetrics(ctx, url)
		if err == nil {
			return nil
		}
		last = err
		time.Sleep(200 * time.Millisecond)
	}
	return fmt.Errorf("metrics not ready: %w", last)
}

func logTail(path string) string {
	raw, err := os.ReadFile(path) //nolint:gosec // G304: agent log under the study work dir
	if err != nil {
		return ""
	}
	if len(raw) > 4000 {
		raw = raw[len(raw)-4000:]
	}
	return string(raw)
}

func peakOf(points []Point) (int, string) {
	peak := 0
	var unstable string
	for _, p := range points {
		if p.Stable {
			peak = p.Target
			continue
		}
		unstable = p.Reason
		break
	}
	switch {
	case len(points) == 0:
		return 0, "no ladder point ran"
	case peak == 0:
		if unstable == "" {
			unstable = "first point was not stable"
		}
		return 0, unstable
	case unstable != "":
		return peak, "last stable point before: " + unstable
	default:
		return peak, "highest ladder point stayed stable; host saturation was not observed"
	}
}
