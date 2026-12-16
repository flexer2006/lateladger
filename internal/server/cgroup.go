//go:build linux

package server

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
)

const (
	CgroupMountPath      = "/sys/fs/cgroup"
	MemoryMaxFile        = "memory.max"
	DefaultMemoryMaxPath = CgroupMountPath + "/" + MemoryMaxFile

	envGoMemLimit           = "GOMEMLIMIT"
	cgroupMemoryUnlimited   = "max"
	defaultMemoryLimitRatio = 0.85
	queryCurrentMemoryLimit = -1
	unsetMemoryLimit        = -1
	cgroupIntBase           = 10
	cgroupIntBitSize        = 64
)

var ErrMemoryUnlimited = errors.New("cgroup memory limit is unlimited")

func ReadMemoryMax(path string) (int64, error) {
	clean := filepath.Clean(path)
	root, err := os.OpenRoot(filepath.Dir(clean))
	if err != nil {
		return unsetMemoryLimit, fmt.Errorf("read cgroup memory.max: %w", err)
	}
	data, readErr := root.ReadFile(filepath.Base(clean))
	closeErr := root.Close()
	if readErr != nil {
		return unsetMemoryLimit, fmt.Errorf("read cgroup memory.max: %w", readErr)
	}
	if closeErr != nil {
		return unsetMemoryLimit, fmt.Errorf("close cgroup root: %w", closeErr)
	}

	content := strings.TrimSpace(string(data))
	if content == cgroupMemoryUnlimited {
		return unsetMemoryLimit, ErrMemoryUnlimited
	}

	limit, parseErr := strconv.ParseInt(content, cgroupIntBase, cgroupIntBitSize)
	if parseErr != nil {
		return unsetMemoryLimit, fmt.Errorf("parse cgroup memory.max %q: %w", content, parseErr)
	}
	if limit <= 0 {
		return unsetMemoryLimit, fmt.Errorf("invalid non-positive cgroup memory limit: %d", limit)
	}

	return limit, nil
}

func CalibrateMemoryLimit() (int64, error) {
	return CalibrateMemoryLimitFrom(DefaultMemoryMaxPath, defaultMemoryLimitRatio)
}

func CalibrateMemoryLimitFrom(path string, ratio float64) (int64, error) {
	if os.Getenv(envGoMemLimit) != "" {
		return debug.SetMemoryLimit(queryCurrentMemoryLimit), nil
	}

	if !(ratio > 0.0 && ratio < 1.0) {
		ratio = defaultMemoryLimitRatio
	}

	limit, err := ReadMemoryMax(path)
	if err != nil {
		if errors.Is(err, ErrMemoryUnlimited) || errors.Is(err, os.ErrNotExist) {
			return debug.SetMemoryLimit(queryCurrentMemoryLimit), nil
		}
		return unsetMemoryLimit, err
	}

	targetLimit := int64(float64(limit) * ratio)
	debug.SetMemoryLimit(targetLimit)
	return targetLimit, nil
}
