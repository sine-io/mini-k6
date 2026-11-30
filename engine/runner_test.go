package engine

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRunFollowsRedirectsAndResetsCookiesBetweenIterations(t *testing.T) {
	peers := make(chan string, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peers <- r.RemoteAddr
		switch r.URL.Path {
		case "/":
			if _, err := r.Cookie("session"); err != http.ErrNoCookie {
				t.Errorf("new iteration received previous cookie: %v", err)
			}
			http.SetCookie(w, &http.Cookie{Name: "session", Value: "current", Path: "/"})
			http.Redirect(w, r, "/finish", http.StatusFound)
		case "/finish":
			cookie, err := r.Cookie("session")
			if err != nil || cookie.Value != "current" {
				t.Errorf("redirect did not carry the current session cookie: %v, %v", cookie, err)
			}
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer server.Close()

	got, err := Run(t.Context(), Options{URL: server.URL, VUs: 1, Iterations: 2})
	if err != nil {
		t.Fatal(err)
	}
	if got.Iterations != 2 || got.HTTPRequests != 4 || got.FailedRequests != 0 {
		t.Fatalf("summary = %+v, want two iterations and four successful requests", got)
	}
	close(peers)
	first := <-peers
	for peer := range peers {
		if peer != first {
			t.Errorf("single VU opened a new connection: first=%s, later=%s", first, peer)
		}
	}
}
