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
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// linuxUserHZ is the tick rate of utime and stime in /proc/<pid>/stat.
// The Linux ABI keeps this at 100 regardless of CONFIG_HZ.
const linuxUserHZ = 100

type procSample struct {
	CPUSeconds float64
	RSSBytes   uint64
	FDs        int
}

func readProc(pid int) (procSample, error) {
	ticks, err := cpuTicks(pid)
	if err != nil {
		return procSample{}, err
	}
	rss, err := rssBytes(pid)
	if err != nil {
		return procSample{}, err
	}
	fds, err := fdCount(pid)
	if err != nil {
		return procSample{}, err
	}
	return procSample{CPUSeconds: float64(ticks) / linuxUserHZ, RSSBytes: rss, FDs: fds}, nil
}

func readProcSum(pids []int) (procSample, error) {
	var sum procSample
	for _, pid := range pids {
		one, err := readProc(pid)
		if err != nil {
			return procSample{}, err
		}
		sum.CPUSeconds += one.CPUSeconds
		sum.RSSBytes += one.RSSBytes
		sum.FDs += one.FDs
	}
	return sum, nil
}

func cpuTicks(pid int) (uint64, error) {
	raw, err := os.ReadFile(procPath(pid, "stat"))
	if err != nil {
		return 0, err
	}
	return parseCPUTicks(string(raw))
}

func parseCPUTicks(line string) (uint64, error) {
	i := strings.LastIndex(line, ")")
	if i < 0 || i+2 >= len(line) {
		return 0, errors.New("proc stat has no comm")
	}
	fields := strings.Fields(line[i+2:])
	// utime is field 14 and stime is field 15. Field 3 is the first token after comm.
	if len(fields) < 13 {
		return 0, errors.New("proc stat is short")
	}
	utime, err := strconv.ParseUint(fields[11], 10, 64)
	if err != nil {
		return 0, err
	}
	stime, err := strconv.ParseUint(fields[12], 10, 64)
	if err != nil {
		return 0, err
	}
	return utime + stime, nil
}

func rssBytes(pid int) (uint64, error) {
	raw, err := os.ReadFile(procPath(pid, "status"))
	if err != nil {
		return 0, err
	}
	return parseRSS(string(raw))
}

func parseRSS(status string) (uint64, error) {
	for line := range strings.SplitSeq(status, "\n") {
		if !strings.HasPrefix(line, "VmRSS:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0, errors.New("vmrss is short")
		}
		kb, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return 0, err
		}
		return kb * 1024, nil
	}
	return 0, errors.New("vmrss missing")
}

func fdCount(pid int) (int, error) {
	entries, err := os.ReadDir(procPath(pid, "fd"))
	if err != nil {
		return 0, err
	}
	return len(entries), nil
}

func procPath(pid int, name string) string {
	return "/proc/" + strconv.Itoa(pid) + "/" + name
}

func dirBytes(root string) (int64, error) {
	var n int64
	err := filepath.WalkDir(root, func(_ string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		n += info.Size()
		return nil
	})
	return n, err
}

func meminfo() (total, available uint64, err error) {
	raw, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0, 0, err
	}
	for line := range strings.SplitSeq(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		kb, convErr := strconv.ParseUint(fields[1], 10, 64)
		if convErr != nil {
			continue
		}
		switch strings.TrimSuffix(fields[0], ":") {
		case "MemTotal":
			total = kb * 1024
		case "MemAvailable":
			available = kb * 1024
		}
	}
	if total == 0 {
		return 0, 0, errors.New("memtotal missing")
	}
	return total, available, nil
}
