// Command fleet-acceptance serves one isolated run of the mini-k6 acceptance workload.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type counters struct {
	Run         string           `json:"run"`
	Requests    int64            `json:"completed_requests"`
	Failures    int64            `json:"responses_503"`
	WriteErrors int64            `json:"write_errors"`
	ByPeer      map[string]int64 `json:"requests_by_peer"`
	WindowNS    int64            `json:"completion_window_ns"`
}

func main() {
	run := flag.String("run", "local", "label for this run in /stats")
	listen := flag.String("listen", "127.0.0.1:7070", "address of the fixture on the test network")
	failAt := flag.Int64("fail-at", 0, "return 503 on this request number (0 disables)")
	delay := flag.Duration("delay", 0, "fixed response delay")
	flag.Parse()
	if *failAt < 0 || *delay < 0 || flag.NArg() > 0 {
		fmt.Fprintln(os.Stderr, "expected nonnegative delay and request number, with no positional arguments")
		os.Exit(2)
	}

	var received atomic.Int64
	var mutex sync.Mutex
	var first time.Time
	data := counters{Run: *run, ByPeer: make(map[string]int64)}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /bench", func(w http.ResponseWriter, r *http.Request) {
		id := received.Add(1)
		if *delay > 0 {
			timer := time.NewTimer(*delay)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-r.Context().Done():
				return
			}
		}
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
	log.Printf("serving /bench and /stats on %s", *listen)
	server := &http.Server{Addr: *listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(server.ListenAndServe())
}
