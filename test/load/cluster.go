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
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/nats-io/nats-server/v2/server"
)

const clusterName = "rta-load"

type nodeSpec struct {
	Name    string
	Client  int
	Route   int
	Monitor int
	Store   string
	Routes  []string
	Memory  int64
	Disk    int64
	Quiet   bool
}

type jszView struct {
	Memory      int64
	Storage     int64
	ClusterSize int
	Leader      string
}

type cluster struct {
	specs   []nodeSpec
	servers []*server.Server
	procs   []*child
	cancel  context.CancelFunc
}

func (c *cluster) clientURLs() []string {
	out := make([]string, len(c.specs))
	for i, spec := range c.specs {
		out[i] = "nats://127.0.0.1:" + strconv.Itoa(spec.Client)
	}
	return out
}

func (c *cluster) monitorAddr(i int) string {
	return "127.0.0.1:" + strconv.Itoa(c.specs[i].Monitor)
}

func (c *cluster) pids() []int {
	out := make([]int, 0, len(c.procs))
	for _, p := range c.procs {
		if p.cmd != nil && p.cmd.Process != nil {
			out = append(out, p.cmd.Process.Pid)
		}
	}
	return out
}

func (c *cluster) close() {
	if c.cancel != nil {
		c.cancel()
	}
	for _, ns := range c.servers {
		ns.Shutdown()
		ns.WaitForShutdown()
	}
	for _, p := range c.procs {
		p.stop()
	}
}

// startCluster launches three JetStream nodes. An empty exe starts them
// in-process (tests). Otherwise each node is a child process so its CPU
// and RSS can be read from /proc.
func startCluster(ctx context.Context, dir, exe string, memory, disk int64) (*cluster, error) {
	specs, err := planNodes(ctx, dir, memory, disk, exe != "")
	if err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithCancel(ctx)
	c := &cluster{specs: specs, cancel: cancel}
	if exe == "" {
		servers, err := startInProcess(specs)
		if err != nil {
			cancel()
			for _, ns := range servers {
				ns.Shutdown()
				ns.WaitForShutdown()
			}
			return nil, err
		}
		c.servers = servers
		return c, nil
	}
	for _, spec := range specs {
		child, err := startNodeProcess(runCtx, exe, spec)
		if err != nil {
			c.close()
			return nil, err
		}
		c.procs = append(c.procs, child)
	}
	return c, nil
}

func planNodes(ctx context.Context, dir string, memory, disk int64, captureLog bool) ([]nodeSpec, error) {
	ports, err := freePorts(ctx, 9)
	if err != nil {
		return nil, err
	}
	specs := make([]nodeSpec, 3)
	for i := range specs {
		specs[i] = nodeSpec{
			Name:    "nats-" + strconv.Itoa(i+1),
			Client:  ports[i*3],
			Route:   ports[i*3+1],
			Monitor: ports[i*3+2],
			Store:   filepath.Join(dir, "nats-"+strconv.Itoa(i+1)),
			Memory:  memory,
			Disk:    disk,
			Quiet:   !captureLog,
		}
		if err := os.MkdirAll(specs[i].Store, 0o750); err != nil {
			return nil, err
		}
	}
	for i := range specs {
		for j := range specs {
			if i == j {
				continue
			}
			specs[i].Routes = append(specs[i].Routes, "nats://127.0.0.1:"+strconv.Itoa(specs[j].Route))
		}
	}
	return specs, nil
}

func freePorts(ctx context.Context, n int) ([]int, error) {
	out := make([]int, n)
	listeners := make([]net.Listener, n)
	for i := range n {
		ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
		if err != nil {
			closeListeners(listeners)
			return nil, err
		}
		listeners[i] = ln
		out[i] = ln.Addr().(*net.TCPAddr).Port
	}
	closeListeners(listeners)
	return out, nil
}

func closeListeners(all []net.Listener) {
	for _, ln := range all {
		if ln != nil {
			_ = ln.Close()
		}
	}
}

func startInProcess(specs []nodeSpec) ([]*server.Server, error) {
	out := make([]*server.Server, 0, len(specs))
	for _, spec := range specs {
		ns, err := newNode(spec)
		if err != nil {
			return out, err
		}
		ns.Start()
		if !ns.ReadyForConnections(15 * time.Second) {
			ns.Shutdown()
			return out, errors.New(spec.Name + " not ready")
		}
		out = append(out, ns)
	}
	return out, nil
}

func newNode(spec nodeSpec) (*server.Server, error) {
	routes := make([]*url.URL, 0, len(spec.Routes))
	for _, raw := range spec.Routes {
		u, err := url.Parse(raw)
		if err != nil {
			return nil, err
		}
		routes = append(routes, u)
	}
	opts := &server.Options{
		ServerName: spec.Name,
		Host:       "127.0.0.1",
		Port:       spec.Client,
		Cluster: server.ClusterOpts{
			Name: clusterName,
			Host: "127.0.0.1",
			Port: spec.Route,
		},
		Routes:             routes,
		JetStream:          true,
		StoreDir:           spec.Store,
		JetStreamMaxMemory: spec.Memory,
		JetStreamMaxStore:  spec.Disk,
		HTTPHost:           "127.0.0.1",
		HTTPPort:           spec.Monitor,
		NoLog:              spec.Quiet,
		NoSigs:             true,
	}
	ns, err := server.NewServer(opts)
	if err != nil {
		return nil, err
	}
	return ns, nil
}

func (c *cluster) waitReady(ctx context.Context) error {
	deadline := time.Now().Add(45 * time.Second)
	var last error
	for {
		ready := true
		for i := range c.specs {
			view, err := fetchJSZ(ctx, c.monitorAddr(i))
			if err != nil || view.ClusterSize != len(c.specs) || view.Leader == "" {
				ready = false
				if err != nil {
					last = err
				} else {
					last = fmt.Errorf("%s cluster_size %d leader %q", c.specs[i].Name, view.ClusterSize, view.Leader)
				}
				break
			}
		}
		if ready {
			return nil
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("jetstream cluster did not form: %w", last)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

var jszHTTP = &http.Client{Timeout: 2 * time.Second}

func fetchJSZ(ctx context.Context, monitor string) (jszView, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+monitor+"/jsz", nil)
	if err != nil {
		return jszView{}, err
	}
	resp, err := jszHTTP.Do(req)
	if err != nil {
		return jszView{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return jszView{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return jszView{}, fmt.Errorf("jsz %s: %d", monitor, resp.StatusCode)
	}
	var raw struct {
		Memory      int64 `json:"memory"`
		Storage     int64 `json:"storage"`
		MetaCluster struct {
			ClusterSize int    `json:"cluster_size"`
			Leader      string `json:"leader"`
		} `json:"meta_cluster"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return jszView{}, err
	}
	return jszView{
		Memory:      raw.Memory,
		Storage:     raw.Storage,
		ClusterSize: raw.MetaCluster.ClusterSize,
		Leader:      raw.MetaCluster.Leader,
	}, nil
}

func jszSum(ctx context.Context, c *cluster) (memory, storage int64, err error) {
	for i := range c.specs {
		view, ferr := fetchJSZ(ctx, c.monitorAddr(i))
		if ferr != nil {
			return 0, 0, ferr
		}
		memory += view.Memory
		storage += view.Storage
	}
	return memory, storage, nil
}

type child struct {
	cmd  *exec.Cmd
	log  *os.File
	done chan struct{}
}

func (c *child) stop() {
	if c == nil || c.cmd == nil || c.cmd.Process == nil {
		return
	}
	_ = c.cmd.Process.Kill()
	if c.done != nil {
		<-c.done
	}
}

// SignalTERM asks the process to drain. waitExit is the matching wait.
func (c *child) SignalTERM() error {
	if c == nil || c.cmd == nil || c.cmd.Process == nil {
		return errors.New("process is not running")
	}
	return c.cmd.Process.Signal(syscall.SIGTERM)
}

func (c *child) waitExit(timeout time.Duration) error {
	if c == nil || c.done == nil {
		return errors.New("process is not running")
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-c.done:
		return nil
	case <-timer.C:
		_ = c.cmd.Process.Kill()
		<-c.done
		return errors.New("process did not exit after SIGTERM")
	}
}

func (c *child) exited() bool {
	if c == nil || c.done == nil {
		return true
	}
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

func startNodeProcess(ctx context.Context, exe string, spec nodeSpec) (*child, error) {
	args := []string{
		"nats-node",
		"-name", spec.Name,
		"-client", strconv.Itoa(spec.Client),
		"-route", strconv.Itoa(spec.Route),
		"-monitor", strconv.Itoa(spec.Monitor),
		"-store", spec.Store,
		"-routes", strings.Join(spec.Routes, ","),
		"-mem", strconv.FormatInt(spec.Memory, 10),
		"-disk", strconv.FormatInt(spec.Disk, 10),
	}
	return startLogged(ctx, filepath.Join(spec.Store, "stderr.log"), nil, exe, args...)
}

func startLogged(ctx context.Context, logPath string, env []string, name string, args ...string) (*child, error) {
	if err := os.MkdirAll(filepath.Dir(logPath), 0o750); err != nil {
		return nil, err
	}
	// #nosec G204 -- name is this binary or the agent built in the work dir, args are constructed here.
	cmd := exec.CommandContext(ctx, name, args...)
	if env != nil {
		cmd.Env = env
	}
	log, err := os.Create(logPath) //nolint:gosec // G304: log path is under the study work dir
	if err != nil {
		return nil, err
	}
	cmd.Stdout = log
	cmd.Stderr = log
	if err := cmd.Start(); err != nil {
		_ = log.Close()
		return nil, err
	}
	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		_ = log.Close()
		close(done)
	}()
	return &child{cmd: cmd, log: log, done: done}, nil
}

func runNATSNode(args []string) int {
	fs := flag.NewFlagSet("nats-node", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	name := fs.String("name", "", "server name")
	client := fs.Int("client", 0, "client port")
	route := fs.Int("route", 0, "cluster port")
	monitor := fs.Int("monitor", 0, "monitor port")
	store := fs.String("store", "", "jetstream store dir")
	routes := fs.String("routes", "", "comma-separated route URLs")
	mem := fs.Int64("mem", 0, "jetstream max memory bytes")
	disk := fs.Int64("disk", 0, "jetstream max store bytes")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	spec := nodeSpec{
		Name: *name, Client: *client, Route: *route, Monitor: *monitor,
		Store: *store, Memory: *mem, Disk: *disk,
	}
	if *routes != "" {
		spec.Routes = strings.Split(*routes, ",")
	}
	if spec.Name == "" || spec.Client == 0 || spec.Route == 0 || spec.Store == "" {
		fmt.Fprintln(os.Stderr, "nats-node: name, client, route, and store are required")
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if err := serveNode(ctx, spec); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func serveNode(ctx context.Context, spec nodeSpec) error {
	ns, err := newNode(spec)
	if err != nil {
		return err
	}
	ns.Start()
	defer func() {
		ns.Shutdown()
		ns.WaitForShutdown()
	}()
	if !ns.ReadyForConnections(15 * time.Second) {
		return errors.New(spec.Name + " not ready")
	}
	<-ctx.Done()
	return nil
}
