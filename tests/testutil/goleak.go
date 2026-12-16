package testutil

import (
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"go.uber.org/goleak"
	"golang.org/x/sys/unix"
)

const (
	exitCodeLeakFailure     = 1
	exitCodeLockFailure     = 1
	integrationLockFileName = "lateledger_integration_test.lock"
	integrationLockFilePerm = 0o600
	puddleHealthCheckFunc   = "github.com/jackc/puddle/v2.(*Pool).backgroundHealthCheck"
	pgxpoolHealthCheckFunc  = "github.com/jackc/pgx/v5/pgxpool.(*Pool).backgroundHealthCheck"
)

var (
	errInvalidLockDescriptor = errors.New("lock file descriptor exceeds int bounds")
	processLockHeld          atomic.Bool
)

func GoleakOptions(extra ...goleak.Option) []goleak.Option {
	return slices.Concat([]goleak.Option{
		goleak.IgnoreTopFunction(puddleHealthCheckFunc),
		goleak.IgnoreTopFunction(pgxpoolHealthCheckFunc),
	}, extra)
}

func VerifyIntegrationTestMain(m *testing.M, extra ...goleak.Option) {
	os.Exit(RunIntegrationTestMain(m, extra...))
}

func RunIntegrationTestMain(m *testing.M, extra ...goleak.Option) int {
	return runIntegrationWithRunner(m.Run, extra...)
}

func runIntegrationWithRunner(run func() int, extra ...goleak.Option) int {
	release, err := acquireFileLock(integrationLockFileName)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "integration lock: %v\n", err)
		return exitCodeLockFailure
	}
	processLockHeld.Store(true)
	defer func() {
		processLockHeld.Store(false)
		release()
	}()

	return runTestMain(run, extra...)
}

func runTestMain(run func() int, extra ...goleak.Option) int {
	return runTestMainWithCleanup(run, CloseSharedFixtures, extra...)
}

func runTestMainWithCleanup(run func() int, cleanup func(), extra ...goleak.Option) int {
	code := run()
	if cleanup != nil {
		cleanup()
	}
	if code == 0 {
		if err := goleak.Find(GoleakOptions(extra...)...); err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "goleak: Errors on successful test run: %v\n", err)
			return exitCodeLeakFailure
		}
	}

	return code
}

func acquireFileLock(fileName string) (func(), error) {
	tempRoot, err := os.OpenRoot(os.TempDir())
	if err != nil {
		return nil, fmt.Errorf("open temp root for lock %q: %w", fileName, err)
	}

	lockFile, err := tempRoot.OpenFile(fileName, os.O_CREATE|os.O_RDWR, integrationLockFilePerm)
	if err != nil {
		_ = tempRoot.Close()
		return nil, fmt.Errorf("open lock file %q: %w", fileName, err)
	}

	rawConn, err := lockFile.SyscallConn()
	if err != nil {
		_ = lockFile.Close()
		_ = tempRoot.Close()
		return nil, fmt.Errorf("syscall conn for lock %q: %w", fileName, err)
	}

	if flockErr := flockRawConn(rawConn, unix.LOCK_EX); flockErr != nil {
		_ = lockFile.Close()
		_ = tempRoot.Close()
		return nil, fmt.Errorf("acquire flock %q: %w", fileName, flockErr)
	}

	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			_ = flockRawConn(rawConn, unix.LOCK_UN)
			_ = lockFile.Close()
			_ = tempRoot.Close()
		})
	}

	return release, nil
}

func flockRawConn(rawConn syscall.RawConn, how int) error {
	var flockErr error
	ctrlErr := rawConn.Control(func(rawFd uintptr) {
		if rawFd > math.MaxInt {
			flockErr = errInvalidLockDescriptor
			return
		}
		fd := int(rawFd)
		for {
			flockErr = unix.Flock(fd, how)
			if !errors.Is(flockErr, unix.EINTR) {
				return
			}
		}
	})
	if ctrlErr != nil {
		return ctrlErr
	}

	return flockErr
}
