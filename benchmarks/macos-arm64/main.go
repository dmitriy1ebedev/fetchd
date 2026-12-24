package main

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const version = "0.1.0"

var client = &http.Client{
	Transport: &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout:   30 * time.Second,
		ResponseHeaderTimeout: 60 * time.Second,
		IdleConnTimeout:       90 * time.Second,
	},
	Timeout: 6 * time.Hour,
}

func digest(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func verify(path, expected string, size int64) error {
	st, err := os.Stat(path)
	if err != nil {
		return err
	}
	if size >= 0 && st.Size() != size {
		return fmt.Errorf(
			"size mismatch: %d != %d",
			st.Size(), size)
	}
	if expected != "" {
		actual, err := digest(path)
		if err != nil {
			return err
		}
		if !strings.EqualFold(actual, expected) {
			return errors.New("SHA256 mismatch")
		}
	}
	return nil
}

type progress struct {
	current int64
	total   int64
	last    time.Time
}

func (p *progress) Write(b []byte) (int, error) {
	p.current += int64(len(b))
	if time.Since(p.last) >= 5*time.Second {
		if p.total > 0 {
			log.Printf(
				"PROGRESS %.2f%% (%d/%d bytes)",
				float64(p.current)*100/float64(p.total),
				p.current, p.total)
		} else {
			log.Printf("PROGRESS %d bytes", p.current)
		}
		p.last = time.Now()
	}
	return len(b), nil
}

func fetch(rawURL, dst, sha string, size int64) error {
	part := dst + ".part"

	if _, err := os.Stat(dst); err == nil {
		if sha == "" {
			return errors.New(
				"destination exists without trusted checksum")
		}
		if err := verify(dst, sha, size); err != nil {
			return err
		}
		log.Println("ALREADY VERIFIED")
		return nil
	}

	var offset int64
	if st, err := os.Stat(part); err == nil {
		offset = st.Size()
	}

	if sha != "" && verify(part, sha, size) == nil {
		return os.Rename(part, dst)
	}

	// Resume only when a trusted final checksum exists.
	if sha == "" || (size >= 0 && offset >= size) {
		offset = 0
	}

	req, err := http.NewRequest("GET", rawURL, nil)
	if err != nil {
		return err
	}

	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("User-Agent", "ai-fetch/"+version)

	if offset > 0 {
		req.Header.Set("Range",
			fmt.Sprintf("bytes=%d-", offset))
	}

	resp, err := client.Do(req)
	if err != nil {
		return errors.New("HTTP transport failed")
	}
	defer resp.Body.Close()

	flags := os.O_CREATE | os.O_WRONLY
	total := size

	switch resp.StatusCode {
	case http.StatusOK:
		offset = 0
		flags |= os.O_TRUNC

		if resp.ContentLength >= 0 {
			if size >= 0 && resp.ContentLength != size {
				return errors.New("unexpected Content-Length")
			}
			total = resp.ContentLength
		}

	case http.StatusPartialContent:
		var start, end, remoteTotal int64

		n, err := fmt.Sscanf(
			resp.Header.Get("Content-Range"),
			"bytes %d-%d/%d",
			&start, &end, &remoteTotal)

		if err != nil || n != 3 ||
			start != offset ||
			end < start ||
			end != remoteTotal-1 {
			return errors.New("invalid Content-Range")
		}

		if size >= 0 && remoteTotal != size {
			return errors.New("remote size changed")
		}

		if resp.ContentLength >= 0 &&
			resp.ContentLength != end-start+1 {
			return errors.New("invalid range length")
		}

		total = remoteTotal
		flags |= os.O_APPEND

	default:
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	out, err := os.OpenFile(part, flags, 0600)
	if err != nil {
		return err
	}

	p := &progress{
		current: offset,
		total:   total,
		last:    time.Now(),
	}

	log.Printf("DOWNLOAD offset=%d total=%d", offset, total)

	_, copyErr := io.Copy(
		io.MultiWriter(out, p), resp.Body)

	syncErr := out.Sync()
	closeErr := out.Close()

	if copyErr != nil {
		return copyErr
	}
	if syncErr != nil {
		return syncErr
	}
	if closeErr != nil {
		return closeErr
	}

	if err := verify(part, sha, total); err != nil {
		// Preserve the failed file for diagnosis.
		bad := part + ".bad-" +
			strconv.FormatInt(time.Now().UnixNano(), 10)

		if renameErr := os.Rename(part, bad); renameErr != nil {
			return renameErr
		}
		return err
	}

	actual, err := digest(part)
	if err != nil {
		return err
	}

	if err := os.Rename(part, dst); err != nil {
		return err
	}

	log.Printf("COMPLETE SHA256=%s", actual)
	if sha == "" {
		log.Println("Integrity: locally computed checksum only")
	} else {
		log.Println("Integrity: trusted SHA256 verified")
	}
	return nil
}

func run() error {
	if len(os.Args) < 2 {
		return errors.New("use: ai-fetch get or version")
	}

	if os.Args[1] == "version" {
		fmt.Println("ai-fetch", version)
		return nil
	}

	if os.Args[1] != "get" {
		return errors.New("unknown command")
	}

	fs := flag.NewFlagSet("get", flag.ContinueOnError)

	rawURL := fs.String("url", "", "HTTP/HTTPS URL")
	dst := fs.String("out", "", "destination file")
	sha := fs.String("sha256", "", "trusted SHA256")
	size := fs.Int64("size", -1, "expected size")
	retries := fs.Int("retries", 5, "attempts")

	if err := fs.Parse(os.Args[2:]); err != nil {
		return err
	}

	u, err := url.Parse(*rawURL)
	if err != nil || u.Host == "" ||
		u.User != nil ||
		(u.Scheme != "https" && u.Scheme != "http") {
		return errors.New("invalid HTTP/HTTPS URL")
	}

	if *dst == "" || *retries < 1 || *retries > 20 || *size < -1 {
		return errors.New("invalid arguments")
	}

	if *sha != "" {
		b, err := hex.DecodeString(*sha)
		if err != nil || len(b) != 32 {
			return errors.New("invalid SHA256")
		}
	}

	abs, err := filepath.Abs(*dst)
	if err != nil {
		return err
	}

	if err := os.MkdirAll(filepath.Dir(abs), 0700); err != nil {
		return err
	}

	lock, err := os.OpenFile(
		abs+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()

	if err := syscall.Flock(
		int(lock.Fd()),
		syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return errors.New("destination already locked")
	}

	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)

	for i := 1; i <= *retries; i++ {
		log.Printf("ATTEMPT %d/%d", i, *retries)

		err = fetch(*rawURL, abs, *sha, *size)
		if err == nil {
			return nil
		}

		log.Printf("FAILED: %v", err)

		if i < *retries {
			time.Sleep(time.Duration(i*5) * time.Second)
		}
	}

	return err
}

func main() {
	log.SetFlags(log.LstdFlags)
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
