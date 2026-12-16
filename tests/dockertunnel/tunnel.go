package dockertunnel

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	dockerSocketPath        = "/var/run/docker.sock"
	dockerInspectTimeout    = 3 * time.Second
	dockerListenTimeout     = 5 * time.Second
	tcpProbeTimeout         = 150 * time.Millisecond
	dockerFrameHeaderLen    = 8
	dockerFrameLenOffset    = 4
	dockerStdoutStream      = 1
	maxDockerResponseBytes  = 1 << 20
	dockerContainersBaseURL = "http://docker/containers/"
	dockerExecPathSuffix    = "/exec"
	dockerJSONPathSuffix    = "/json"
	dockerContentTypeHeader = "Content-Type"
	dockerContentTypeJSON   = "application/json"
	dockerExecStartBody     = `{"Detach":false,"Tty":false}`
	dockerExecStartReqFmt   = "POST /exec/%s/start HTTP/1.1\r\nHost: docker\r\nContent-Type: application/json\r\nConnection: Upgrade\r\nUpgrade: tcp\r\nContent-Length: %d\r\n\r\n%s"
	dockerStatusSwitching   = "101"
	dockerStatusOK          = "200"
	dockerNetcatBin         = "nc"
	loopbackHost            = "127.0.0.1"
	loopbackEphemeralAddr   = "127.0.0.1:0"
	networkTCP              = "tcp"
	networkUnix             = "unix"
	colonSep                = ":"
	envKeyValueSep          = "="
)

type dockerInspectResponse struct {
	Config struct {
		Env []string `json:"Env"`
	} `json:"Config"`
}

type dockerExecCreateRequest struct {
	Cmd          []string `json:"Cmd"`
	AttachStdin  bool     `json:"AttachStdin"`
	AttachStdout bool     `json:"AttachStdout"`
	AttachStderr bool     `json:"AttachStderr"`
	Tty          bool     `json:"Tty"`
}

type dockerExecCreateResponse struct {
	ID string `json:"Id"`
}

type tunnelEntry struct {
	ln     net.Listener
	conns  map[io.Closer]struct{}
	cancel context.CancelFunc
	addr   string
	wg     sync.WaitGroup
	mu     sync.Mutex
}

var (
	sharedMu      sync.Mutex
	sharedTunnels = make(map[string]*tunnelEntry)

	errEmptyDockerExecID = errors.New("docker exec create returned empty id")
)

func IsTCPReachable(parentCtx context.Context, addr string) bool {
	ctx, cancel := context.WithTimeout(parentCtx, tcpProbeTimeout)
	defer cancel()

	conn, err := new(net.Dialer{Timeout: tcpProbeTimeout}).DialContext(ctx, networkTCP, addr)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func Ensure(ctx context.Context, containerName, targetPort string) (string, error) {
	key := containerName + colonSep + targetPort

	sharedMu.Lock()
	if existing, ok := sharedTunnels[key]; ok {
		addr := existing.addr
		sharedMu.Unlock()
		return addr, nil
	}
	sharedMu.Unlock()

	entry, err := startTunnel(ctx, containerName, targetPort)
	if err != nil {
		return "", err
	}

	sharedMu.Lock()
	if existing, ok := sharedTunnels[key]; ok {
		addr := existing.addr
		sharedMu.Unlock()
		entry.close()
		return addr, nil
	}
	sharedTunnels[key] = entry
	sharedMu.Unlock()

	return entry.addr, nil
}

func CloseAll() {
	sharedMu.Lock()
	entries := slices.Collect(maps.Values(sharedTunnels))
	clear(sharedTunnels)
	sharedMu.Unlock()

	for _, entry := range entries {
		entry.close()
	}
}

func StartForTest(tb testing.TB, containerName, targetPort string) (string, error) {
	tb.Helper()

	entry, err := startTunnel(tb.Context(), containerName, targetPort)
	if err != nil {
		return "", err
	}
	tb.Cleanup(entry.close)
	return entry.addr, nil
}

func InspectEnv(parentCtx context.Context, containerName string) (map[string]string, error) {
	ctx, cancel := context.WithTimeout(parentCtx, dockerInspectTimeout)
	defer cancel()

	client := newDockerHTTPClient()
	defer client.CloseIdleConnections()

	endpoint := dockerContainersBaseURL + url.PathEscape(containerName) + dockerJSONPathSuffix
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		return nil, os.ErrNotExist
	}

	parsed := new(dockerInspectResponse)
	if decErr := jsonv2.UnmarshalRead(io.LimitReader(resp.Body, maxDockerResponseBytes), parsed); decErr != nil {
		return nil, decErr
	}

	out := make(map[string]string, len(parsed.Config.Env))
	for _, entry := range parsed.Config.Env {
		if k, v, ok := strings.Cut(entry, envKeyValueSep); ok {
			out[k] = v
		}
	}
	return out, nil
}

func startTunnel(parentCtx context.Context, containerName, targetPort string) (*tunnelEntry, error) {
	if _, err := os.Stat(dockerSocketPath); err != nil {
		return nil, err
	}

	listenCtx, listenCancel := context.WithTimeout(parentCtx, dockerListenTimeout)
	defer listenCancel()

	ln, err := new(net.ListenConfig).Listen(listenCtx, networkTCP, loopbackEphemeralAddr)
	if err != nil {
		return nil, err
	}

	bgCtx, cancel := context.WithCancel(context.WithoutCancel(parentCtx))
	entry := new(tunnelEntry{
		ln:     ln,
		addr:   ln.Addr().String(),
		conns:  make(map[io.Closer]struct{}),
		cancel: cancel,
	})
	entry.wg.Go(func() {
		entry.acceptLoop(bgCtx, containerName, targetPort)
	})
	return entry, nil
}

func (e *tunnelEntry) track(c io.Closer) {
	e.mu.Lock()
	e.conns[c] = struct{}{}
	e.mu.Unlock()
}

func (e *tunnelEntry) untrack(c io.Closer) {
	e.mu.Lock()
	delete(e.conns, c)
	e.mu.Unlock()
}

func (e *tunnelEntry) close() {
	e.cancel()
	_ = e.ln.Close()

	e.mu.Lock()
	conns := slices.Collect(maps.Keys(e.conns))
	clear(e.conns)
	e.mu.Unlock()

	for _, c := range conns {
		_ = c.Close()
	}
	e.wg.Wait()
}

func (e *tunnelEntry) acceptLoop(ctx context.Context, containerName, targetPort string) {
	for {
		clientConn, err := e.ln.Accept()
		if err != nil {
			return
		}
		e.wg.Go(func() {
			e.proxyConn(ctx, clientConn, containerName, targetPort)
		})
	}
}

func (e *tunnelEntry) proxyConn(ctx context.Context, clientConn net.Conn, containerName, targetPort string) {
	e.track(clientConn)
	defer func() {
		e.untrack(clientConn)
		_ = clientConn.Close()
	}()

	execID, err := createDockerExec(ctx, containerName, targetPort)
	if err != nil {
		return
	}

	dockerConn, br, err := startDockerExecStream(ctx, execID)
	if err != nil {
		return
	}
	e.track(dockerConn)
	defer func() {
		e.untrack(dockerConn)
		_ = dockerConn.Close()
	}()

	var copyWg sync.WaitGroup
	copyWg.Go(func() {
		_, _ = io.Copy(dockerConn, clientConn)
		if uc, ok := dockerConn.(*net.UnixConn); ok {
			_ = uc.CloseWrite()
		}
	})

	demuxDockerFrames(clientConn, br)
	_ = clientConn.Close()
	_ = dockerConn.Close()
	copyWg.Wait()
}

func createDockerExec(parentCtx context.Context, containerName, targetPort string) (string, error) {
	ctx, cancel := context.WithTimeout(parentCtx, dockerInspectTimeout)
	defer cancel()

	payload, err := jsonv2.Marshal(new(dockerExecCreateRequest{
		AttachStdin:  true,
		AttachStdout: true,
		AttachStderr: true,
		Tty:          false,
		Cmd:          []string{dockerNetcatBin, loopbackHost, targetPort},
	}))
	if err != nil {
		return "", err
	}

	client := newDockerHTTPClient()
	defer client.CloseIdleConnections()

	endpoint := dockerContainersBaseURL + url.PathEscape(containerName) + dockerExecPathSuffix
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	req.Header.Set(dockerContentTypeHeader, dockerContentTypeJSON)

	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("docker exec create failed: status %d", resp.StatusCode)
	}

	parsed := new(dockerExecCreateResponse)
	if unmarshalErr := jsonv2.UnmarshalRead(io.LimitReader(resp.Body, maxDockerResponseBytes), parsed); unmarshalErr != nil {
		return "", unmarshalErr
	}
	if parsed.ID == "" {
		return "", errEmptyDockerExecID
	}

	return parsed.ID, nil
}

func startDockerExecStream(parentCtx context.Context, execID string) (net.Conn, *bufio.Reader, error) {
	ctx, cancel := context.WithTimeout(parentCtx, dockerInspectTimeout)
	defer cancel()

	dockerConn, err := new(net.Dialer{Timeout: dockerInspectTimeout}).DialContext(ctx, networkUnix, dockerSocketPath)
	if err != nil {
		return nil, nil, err
	}

	rawReq := fmt.Sprintf(
		dockerExecStartReqFmt,
		url.PathEscape(execID),
		len(dockerExecStartBody),
		dockerExecStartBody,
	)

	if _, writeErr := io.WriteString(dockerConn, rawReq); writeErr != nil {
		_ = dockerConn.Close()
		return nil, nil, writeErr
	}

	br := bufio.NewReader(dockerConn)
	tp := textproto.NewReader(br)
	statusLine, err := tp.ReadLine()
	if err != nil {
		_ = dockerConn.Close()
		return nil, nil, err
	}
	if !strings.Contains(statusLine, dockerStatusSwitching) && !strings.Contains(statusLine, dockerStatusOK) {
		_ = dockerConn.Close()
		return nil, nil, fmt.Errorf("docker exec start failed: %s", statusLine)
	}
	if _, hdrErr := tp.ReadMIMEHeader(); hdrErr != nil {
		_ = dockerConn.Close()
		return nil, nil, hdrErr
	}

	return dockerConn, br, nil
}

func demuxDockerFrames(dst io.Writer, src io.Reader) {
	var hdr [dockerFrameHeaderLen]byte
	for {
		if _, err := io.ReadFull(src, hdr[:]); err != nil {
			return
		}
		frameLen := int64(binary.BigEndian.Uint32(hdr[dockerFrameLenOffset:dockerFrameHeaderLen]))
		if frameLen == 0 {
			continue
		}
		target := io.Discard
		if hdr[0] == dockerStdoutStream {
			target = dst
		}
		if _, err := io.CopyN(target, src, frameLen); err != nil {
			return
		}
	}
}

func newDockerHTTPClient() *http.Client {
	return new(http.Client{
		Transport: new(http.Transport{
			DialContext: func(dialCtx context.Context, _, _ string) (net.Conn, error) {
				return new(net.Dialer{Timeout: dockerInspectTimeout}).DialContext(dialCtx, networkUnix, dockerSocketPath)
			},
		}),
	})
}
