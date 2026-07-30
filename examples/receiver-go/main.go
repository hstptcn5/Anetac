package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"time"
)

type envelope struct {
	EventID    string          `json:"event_id"`
	DeliveryID string          `json:"delivery_id"`
	Generation int             `json:"generation"`
	Topic      string          `json:"topic"`
	Payload    json.RawMessage `json:"payload"`
}

func main() {
	listen := flag.String("listen", "127.0.0.1:9090", "listen address")
	mode := flag.String("mode", "success", "success, 500, 429, 400, or delay")
	delay := flag.Duration("delay", 2*time.Second, "delay in delay mode")
	hmacEnv := flag.String("hmac-env", "", "optional HMAC secret environment variable")
	flag.Parse()
	seen := make(map[string]struct{})
	var mu sync.Mutex
	handler := func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
		if err != nil {
			http.Error(w, "read body", http.StatusBadRequest)
			return
		}
		if *hmacEnv != "" && !verify([]byte(os.Getenv(*hmacEnv)),
			r.Header.Get("X-Anetac-Timestamp"), body, r.Header.Get("X-Anetac-Signature")) {
			http.Error(w, "invalid HMAC", http.StatusUnauthorized)
			return
		}
		var event envelope
		if err := json.Unmarshal(body, &event); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}
		fmt.Printf("event=%s delivery=%s attempt=%s\n",
			event.EventID, event.DeliveryID, r.Header.Get("X-Anetac-Attempt"))
		switch *mode {
		case "500":
			http.Error(w, "simulated failure", http.StatusInternalServerError)
		case "429":
			w.Header().Set("Retry-After", "1")
			http.Error(w, "simulated rate limit", http.StatusTooManyRequests)
		case "400":
			http.Error(w, "simulated permanent failure", http.StatusBadRequest)
		case "delay":
			time.Sleep(*delay)
			w.WriteHeader(http.StatusNoContent)
		default:
			mu.Lock()
			_, duplicate := seen[event.DeliveryID]
			seen[event.DeliveryID] = struct{}{}
			mu.Unlock()
			if duplicate {
				fmt.Printf("deduplicated delivery=%s\n", event.DeliveryID)
			}
			w.WriteHeader(http.StatusNoContent)
		}
	}
	fmt.Printf("receiver listening on %s in %s mode\n", *listen, *mode)
	if err := http.ListenAndServe(*listen, http.HandlerFunc(handler)); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func verify(secret []byte, timestamp string, body []byte, signature string) bool {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(timestamp + "."))
	mac.Write(body)
	expected := "v1=" + hex.EncodeToString(mac.Sum(nil))
	return hmac.Equal([]byte(expected), []byte(signature))
}
