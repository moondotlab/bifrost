package main

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// MetricsSnapshot captures bounded-memory and cardinality signals scraped from /metrics.
type MetricsSnapshot struct {
	Timestamp           time.Time          `json:"timestamp"`
	HeapAllocBytes      float64            `json:"heap_alloc_bytes"`
	HeapInuseBytes      float64            `json:"heap_inuse_bytes"`
	Goroutines          float64            `json:"goroutines"`
	TotalSeries         int                `json:"total_series"`
	UserGateSeries      int                `json:"usergate_series"`
	HighCardinalityLeak bool               `json:"high_cardinality_leak"`
	LeakedLabelSamples  []string           `json:"leaked_label_samples,omitempty"`
	UserGateCounters    map[string]float64 `json:"usergate_counters,omitempty"`
}

// ScrapeMetrics fetches Prometheus text exposition format from url and extracts
// heap, goroutine, series count, and usergate cardinality health.
func ScrapeMetrics(ctx context.Context, client *http.Client, url string) (MetricsSnapshot, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return MetricsSnapshot{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return MetricsSnapshot{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return MetricsSnapshot{}, fmt.Errorf("metrics endpoint returned HTTP %d", resp.StatusCode)
	}

	snap := MetricsSnapshot{
		Timestamp:        time.Now().UTC(),
		UserGateCounters: make(map[string]float64),
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		snap.TotalSeries++

		name, labels, val, ok := parsePrometheusSample(line)
		if !ok {
			continue
		}
		switch name {
		case "go_memstats_alloc_bytes":
			snap.HeapAllocBytes = val
		case "go_memstats_heap_inuse_bytes":
			snap.HeapInuseBytes = val
		case "go_goroutines":
			snap.Goroutines = val
		}
		if strings.HasPrefix(name, "bifrost_usergate_") {
			snap.UserGateSeries++
			snap.UserGateCounters[name] += val
			if hasForbiddenCardinalityLabel(labels) {
				snap.HighCardinalityLeak = true
				if len(snap.LeakedLabelSamples) < 5 {
					snap.LeakedLabelSamples = append(snap.LeakedLabelSamples, line)
				}
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return MetricsSnapshot{}, err
	}
	return snap, nil
}

func parsePrometheusSample(line string) (name, labels string, val float64, ok bool) {
	// Split value (may be followed by optional timestamp).
	var rest string
	if idx := strings.IndexByte(line, '{'); idx >= 0 {
		endBrace := strings.LastIndexByte(line, '}')
		if endBrace <= idx {
			return "", "", 0, false
		}
		name = line[:idx]
		labels = line[idx+1 : endBrace]
		rest = strings.TrimSpace(line[endBrace+1:])
	} else {
		sp := strings.IndexAny(line, " \t")
		if sp <= 0 {
			return "", "", 0, false
		}
		name = line[:sp]
		rest = strings.TrimSpace(line[sp+1:])
	}
	if sp := strings.IndexAny(rest, " \t"); sp > 0 {
		rest = rest[:sp]
	}
	parsed, err := strconv.ParseFloat(rest, 64)
	if err != nil {
		return "", "", 0, false
	}
	return name, labels, parsed, true
}

func hasForbiddenCardinalityLabel(labels string) bool {
	if labels == "" {
		return false
	}
	return strings.Contains(labels, `user_id="`) ||
		strings.Contains(labels, `request_id="`) ||
		strings.Contains(labels, `api_key="`) ||
		strings.Contains(labels, `lease_id="`)
}
