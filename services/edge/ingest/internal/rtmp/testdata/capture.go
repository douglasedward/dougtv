//go:build ignore

// Command capture records the first 1537 bytes (C0+C1) that a real RTMP
// client sends, so the handshake decoder can be tested against encoders
// rather than against assumptions.
//
// Usage:
//
//	go run capture.go obs_c0c1.bin
//
// then point the encoder at rtmp://localhost:1935/live and start
// streaming. The client will report a failure — that is expected, this
// tool hangs up after reading.
package main

import (
	"fmt"
	"io"
	"net"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: go run capture.go <output.bin>")
		os.Exit(2)
	}

	ln, err := net.Listen("tcp", ":1935")
	if err != nil {
		panic(err)
	}
	defer ln.Close()

	fmt.Println("listening on :1935 — start your encoder now")
	conn, err := ln.Accept()
	if err != nil {
		panic(err)
	}
	defer conn.Close()

	buf := make([]byte, 1537)
	if _, err := io.ReadFull(conn, buf); err != nil {
		panic(err)
	}
	if err := os.WriteFile(os.Args[1], buf, 0o644); err != nil {
		panic(err)
	}
	fmt.Printf("wrote %s: version=%d\n", os.Args[1], buf[0])
}
