// Command fleet-acceptance serves one isolated run of the mini-k6 acceptance workload.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type counters struct {
	Run            string           `json:"run"`
	Requests       int64            `json:"completed_requests"`
	Failures       int64            `json:"responses_503"`
	Invalid        int64            `json:"invalid_requests"`
	PeakActive     int64            `json:"peak_concurrent_requests"`
	WriteErrors    int64            `json:"write_errors"`
	ByPeer         map[string]int64 `json:"requests_by_peer"`
	StartsBySecond []int64          `json:"request_starts_by_second,omitempty"`
	WindowNS       int64            `json:"completion_window_ns"`
}

func main() {
	run := flag.String("run", "local", "label for this run in /stats")
	listen := flag.String("listen", "127.0.0.1:7070", "address of the fixture on the test network")
	failAt := flag.Int64("fail-at", 0, "return 503 on this request number (0 disables)")
	delay := flag.Duration("delay", 0, "fixed response delay")
	checkout := flag.Bool("checkout", false, "serve /checkout and validate the MVP4 JSON POST")
	startBuckets := flag.Int("start-buckets", 0, "count request arrivals in this many one-second buckets from the first valid checkout POST")
	flag.Parse()
	if *failAt < 0 || *delay < 0 || flag.NArg() > 0 {
		fmt.Fprintln(os.Stderr, "expected nonnegative delay and request number, with no positional arguments")
		os.Exit(2)
	}

	if *startBuckets < 0 || *startBuckets > 600 || (*startBuckets > 0 && !*checkout) {
		fmt.Fprintln(os.Stderr, "start-buckets requires checkout and must be in 0..600")
		os.Exit(2)
	}
	var received atomic.Int64
	var mutex sync.Mutex
	var first, firstStart time.Time
	var active int64
	data := counters{Run: *run, ByPeer: make(map[string]int64), StartsBySecond: make([]int64, *startBuckets)}
	mux := http.NewServeMux()
	route := "GET /bench"
	if *checkout {
		route = "/checkout"
	}
	mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
		if *checkout && !validCheckout(w, r) {
			mutex.Lock()
			data.Invalid++
			mutex.Unlock()
			http.Error(w, "expected checkout POST with the fixture headers and body", http.StatusBadRequest)
			return
		}
		id := received.Add(1)
		if *checkout {
			mutex.Lock()
			if len(data.StartsBySecond) > 0 {
				now := time.Now()
				if firstStart.IsZero() {
					firstStart = now
				}
				second := int(now.Sub(firstStart) / time.Second)
				if second < len(data.StartsBySecond) {
					data.StartsBySecond[second]++
				}
			}
			active++
			data.PeakActive = max(active, data.PeakActive)
			mutex.Unlock()
		}
		deactivate := func() {
			if *checkout {
				mutex.Lock()
				active--
				mutex.Unlock()
			}
		}
		if *delay > 0 {
			timer := time.NewTimer(*delay)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-r.Context().Done():
				deactivate()
				return
			}
		}
		deactivate()
		status := http.StatusOK
		if id == *failAt {
			status = http.StatusServiceUnavailable
		}
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(status)
		err := http.NewResponseController(w).Flush()
		peer, _, _ := net.SplitHostPort(r.RemoteAddr)
		mutex.Lock()
		defer mutex.Unlock()
		if err != nil {
			data.WriteErrors++
			return
		}
		now := time.Now()
		if data.Requests == 0 {
			first = now
		}
		data.WindowNS = now.Sub(first).Nanoseconds()
		data.Requests++
		data.ByPeer[peer]++
		if status == http.StatusServiceUnavailable {
			data.Failures++
		}
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, _ *http.Request) {
		mutex.Lock()
		snapshot, err := json.Marshal(data)
		mutex.Unlock()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(snapshot)
	})
	log.Printf("serving %s and /stats on %s", route, *listen)
	server := &http.Server{Addr: *listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(server.ListenAndServe())
}

func validCheckout(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("X-Test") != "yes" {
		return false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1024))
	var compact bytes.Buffer
	return err == nil && json.Compact(&compact, body) == nil && compact.String() == `{"sku":1}`
}
