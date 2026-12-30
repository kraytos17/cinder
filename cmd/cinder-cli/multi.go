package main

import (
	"fmt"
	"io"
	"time"

	"github.com/kraytos17/cinder/internal/client"
	"github.com/kraytos17/cinder/internal/net/protocol"
)

// runMultiGet fetches each requested key and prints one result per key.
func runMultiGet(dial func() (*client.Client, error),
	keys []string,
	stdout, stderr io.Writer,
) int {
	c, err := dial()
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 1
	}

	defer c.Close()
	items, err := c.MultiGet(keys)
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 1
	}

	failed := false
	for i, k := range keys {
		if items[i].Status == protocol.StatusOK {
			fmt.Fprintf(stdout, "%s: %s\n", k, items[i].Value)
		} else {
			fmt.Fprintf(stdout, "%s: %s\n", k, statusString(items[i].Status))
			failed = true
		}
	}
	if failed {
		return 1
	}
	return 0
}

// runMultiSet writes each key/value pair, optionally with a shared TTL,
// and prints one result per key.
func runMultiSet(
	dial func() (*client.Client, error),
	keys, values []string, ttlMs int,
	stdout, stderr io.Writer,
) int {
	c, err := dial()
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 1
	}

	defer c.Close()
	if ttlMs == 0 {
		kvs := make([]client.KV, len(keys))
		for i := range keys {
			kvs[i] = client.KV{Key: keys[i], Value: []byte(values[i])}
		}

		statuses, err := c.MultiSet(kvs)
		if err != nil {
			fmt.Fprintln(stderr, "error:", err)
			return 1
		}

		failed := false
		for i, st := range statuses {
			if st == protocol.StatusOK {
				fmt.Fprintf(stdout, "%s: OK\n", keys[i])
			} else {
				fmt.Fprintf(stdout, "%s: %s\n", keys[i], statusString(st))
				failed = true
			}
		}
		if failed {
			return 1
		}
		return 0
	}

	failed := false
	for i := range keys {
		req := protocol.Request{Opcode: protocol.OpSet, Key: []byte(keys[i]), Value: []byte(values[i])}
		if ttlMs > 0 {
			req.TTL = time.Duration(ttlMs) * time.Millisecond
		}

		res, err := c.Do(req)
		switch {
		case err != nil:
			fmt.Fprintf(stdout, "%s: %s\n", keys[i], err)
			failed = true
		case res.Status == protocol.StatusOK:
			fmt.Fprintf(stdout, "%s: OK\n", keys[i])
		default:
			fmt.Fprintf(stdout, "%s: %s\n", keys[i], statusString(res.Status))
			failed = true
		}
	}
	if failed {
		return 1
	}
	return 0
}
