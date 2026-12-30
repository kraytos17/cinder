package main

import (
	"fmt"
	"io"
	"time"

	"github.com/kraytos17/cinder/internal/client"
	"github.com/kraytos17/cinder/internal/net/protocol"
)

// runSingle executes one single-key command and formats its response.
func runSingle(
	dial func() (*client.Client, error),
	cmd, key, value string, ttlMs int,
	stdout, stderr io.Writer,
) int {
	var req protocol.Request
	switch cmd {
	case "get":
		req = protocol.Request{Opcode: protocol.OpGet, Key: []byte(key)}
	case "get-versioned":
		req = protocol.Request{Opcode: protocol.OpGetVersioned, Key: []byte(key)}
	case "set":
		req = protocol.Request{Opcode: protocol.OpSet, Key: []byte(key), Value: []byte(value)}
		if ttlMs > 0 {
			req.TTL = time.Duration(ttlMs) * time.Millisecond
		}
	case "del":
		req = protocol.Request{Opcode: protocol.OpDel, Key: []byte(key)}
	case "ping":
		req = protocol.Request{Opcode: protocol.OpPing}
	case "info":
		req = protocol.Request{Opcode: protocol.OpAdminInfo}
	case "cluster":
		req = protocol.Request{Opcode: protocol.OpAdminCluster}
	case "ring":
		req = protocol.Request{Opcode: protocol.OpAdminRing}
	}

	c, err := dial()
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 1
	}

	defer c.Close()
	res, err := c.Do(req)
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 1
	}
	if res.Status == protocol.StatusPermissionDenied {
		fmt.Fprintln(stderr, "error: permission denied")
		return 1
	}
	if cmd == "ping" {
		fmt.Fprintln(stdout, "pong")
		return 0
	}
	if res.Tombstone {
		fmt.Fprintln(stdout, "tombstone")
		fmt.Fprintln(stdout, "version:", res.Version)
		fmt.Fprintln(stdout, "writer:", res.WriterNodeHash)
		return 0
	}
	if res.HasValue {
		fmt.Fprintln(stdout, string(res.Value))
		if cmd == "get-versioned" {
			fmt.Fprintln(stdout, "version:", res.Version)
			fmt.Fprintln(stdout, "writer:", res.WriterNodeHash)
			if exp, ok := res.ExpiresAt.Time(); ok {
				fmt.Fprintln(stdout, "expires_at:", exp.Unix())
			}
		}
		return 0
	}

	fmt.Fprintln(stdout, statusString(res.Status))
	return 0
}

// runSetIfVersion runs setnx (version==0 && writer==0) or cas.
func runSetIfVersion(
	dial func() (*client.Client, error),
	key, value string, version, writer uint64, ttlMs int,
	stdout, stderr io.Writer,
) int {
	c, err := dial()
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 1
	}

	defer c.Close()
	res, err := c.SetIfVersion(key, []byte(value), version, writer, time.Duration(ttlMs)*time.Millisecond)
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 1
	}

	fmt.Fprintln(stdout, statusString(res.Status))
	if res.Status == protocol.StatusOK {
		fmt.Fprintln(stdout, "version:", res.Version)
		fmt.Fprintln(stdout, "writer:", res.WriterNodeHash)
		return 0
	}
	if res.Status == protocol.StatusPreconditionFailed {
		return 1
	}
	return 0
}

// runExpirePersist sets (ttlMs >= 0) or clears (ttlMs < 0) a key TTL.
func runExpirePersist(
	dial func() (*client.Client, error),
	key string, ttlMs int,
	stdout, stderr io.Writer,
) int {
	c, err := dial()
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 1
	}

	defer c.Close()
	var res protocol.Response
	if ttlMs < 0 {
		res, err = c.Persist(key)
	} else {
		res, err = c.Expire(key, time.Duration(ttlMs)*time.Millisecond)
	}
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 1
	}

	fmt.Fprintln(stdout, statusString(res.Status))
	return 0
}

// runTTL prints the remaining TTL in milliseconds.
func runTTL(
	dial func() (*client.Client, error),
	key string,
	stdout, stderr io.Writer,
) int {
	c, err := dial()
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 1
	}

	defer c.Close()
	remaining, status, err := c.TTL(key)
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 1
	}
	if status != protocol.StatusOK {
		fmt.Fprintln(stdout, statusString(status))
		return 0
	}

	fmt.Fprintln(stdout, remaining)
	return 0
}

// runScan pages through node-local keys with the prefix.
func runScan(
	dial func() (*client.Client, error),
	prefix string,
	stdout, stderr io.Writer,
) int {
	c, err := dial()
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 1
	}

	defer c.Close()
	cursor := ""
	for {
		next, keys, err := c.Scan(cursor, prefix, 100)
		if err != nil {
			fmt.Fprintln(stderr, "error:", err)
			return 1
		}
		for _, k := range keys {
			fmt.Fprintln(stdout, string(k))
		}
		if len(next) == 0 {
			return 0
		}
		cursor = string(next)
	}
}
