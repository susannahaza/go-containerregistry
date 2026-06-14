package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"time"
)

// DefaultTransport is the transport configured with reasonable timeouts.
var DefaultTransport = &http.Transport{
	Proxy: http.ProxyFromEnvironment,
	DialContext: (&net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 5 * time.Second,
	}).DialContext,
	ForceAttemptHTTP2:     true,
	MaxIdleConns:          100,
	IdleConnTimeout:       90 * time.Second,
	TLSHandshakeTimeout:   5 * time.Second,
	ExpectContinueTimeout: 1 * time.Second,
	ResponseHeaderTimeout: 2 * time.Second, // Prevent indefinite hang waiting for response headers
}

// progressReader wraps a reader and ensures context cancellation is respected.
type progressReader struct {
	rc      io.ReadCloser
	updates chan<- int64
	ctx     context.Context
}

func (pr *progressReader) Read(p []byte) (int, error) {
	if err := pr.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := pr.rc.Read(p)
	if n > 0 {
		select {
		case pr.updates <- int64(n):
		case <-pr.ctx.Done():
			return n, pr.ctx.Err()
		}
	}
	return n, err
}

func (pr *progressReader) Close() error {
	return pr.rc.Close()
}

// UploadLayer simulates the layer upload process.
func UploadLayer(ctx context.Context, client *http.Client, url string, layerData io.ReadCloser, updates chan<- int64) error {
	pr := &progressReader{
		rc:      layerData,
		updates: updates,
		ctx:     ctx,
	}
	defer pr.Close()

	req, err := http.NewRequestWithContext(ctx, "POST", url, pr)
	if err != nil {
		return err
	}

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	return nil
}

func main() {
	fmt.Println("Running verification tests...")

	// 1. Get baseline goroutine count
	runtime.GC()
	initialGoroutines := runtime.NumGoroutine()

	// 2. Start mock registry server
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Read a few bytes of the payload
		buf := make([]byte, 1024)
		n, err := r.Body.Read(buf)
		if err != nil && err != io.EOF {
			return
		}
		_ = n

		// Abruptly close the connection using Hijack
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "webserver doesn't support hijacking", http.StatusInternalServerError)
			return
		}
		conn, _, err := hj.Hijack()
		if err != nil {
			return
		}
		// Close the connection immediately to simulate abrupt termination
		conn.Close()
	}))
	defer server.Close()

	// 3. Perform upload with a timeout context
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	client := &http.Client{
		Transport: DefaultTransport,
	}
	defer client.CloseIdleConnections()

	// Create a pipe to stream the layer payload
	pr, pw := io.Pipe()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer pw.Close()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				_, err := pw.Write([]byte("some layer payload chunk\n"))
				if err != nil {
					return
				}
				time.Sleep(50 * time.Millisecond)
			}
		}
	}()

	updates := make(chan int64)
	var updatesWg sync.WaitGroup
	updatesWg.Add(1)
	go func() {
		defer updatesWg.Done()
		for {
			select {
			case _, ok := <-updates:
				if !ok {
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	err := UploadLayer(ctx, client, server.URL, pr, updates)
	close(updates)
	wg.Wait()
	updatesWg.Wait()

	if err == nil {
		fmt.Println("FAIL: Expected upload to fail due to connection closure, but it succeeded")
		return
	}

	fmt.Printf("SUCCESS: Upload failed as expected with error: %v\n", err)

	// 4. Verify no goroutine leaks
	time.Sleep(500 * time.Millisecond) // Allow goroutines to clean up
	runtime.GC()
	finalGoroutines := runtime.NumGoroutine()
	leakCount := finalGoroutines - initialGoroutines

	// We allow a small threshold for HTTP server/client internal goroutines that might linger briefly
	if leakCount > 5 {
		fmt.Printf("FAIL: Goroutine leak detected. Initial: %d, Final: %d, Leak: %d\n", initialGoroutines, finalGoroutines, leakCount)
		// Print stack trace of running goroutines for debugging
		buf := make([]byte, 1024*1024)
		n := runtime.Stack(buf, true)
		fmt.Printf("%s\n", buf[:n])
		return
	}

	fmt.Printf("SUCCESS: No goroutine leaks detected. Initial: %d, Final: %d\n", initialGoroutines, finalGoroutines)
	fmt.Println("All tests passed successfully!")
}