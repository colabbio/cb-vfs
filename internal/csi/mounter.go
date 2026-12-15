package csi

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
)

// Mounter abstracts OS FUSE and bind-mount operations for testability.
type Mounter interface {
	EnsureGrantMount(ctx context.Context, grantID, configPath, mountPoint string) error
	TeardownGrantMount(grantID, mountPoint string) error
	BindMountReadOnly(source, target string) error
	Unmount(target string) error
	IsMounted(target string) (bool, error)
}

// OSMounter manages per-grant medvfs FUSE subprocesses and Linux bind mounts.
type OSMounter struct {
	mu       sync.Mutex
	medvfs   string
	cacheDir string
	procs    map[string]*exec.Cmd
}

// NewOSMounter creates a production OSMounter using the given medvfs binary path.
func NewOSMounter(medvfsBin, cacheRoot string) *OSMounter {
	if medvfsBin == "" {
		medvfsBin = "medvfs"
	}
	return &OSMounter{
		medvfs:   medvfsBin,
		cacheDir: cacheRoot,
		procs:    make(map[string]*exec.Cmd),
	}
}

func (m *OSMounter) EnsureGrantMount(ctx context.Context, grantID, configPath, mountPoint string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if mounted, _ := m.IsMounted(mountPoint); mounted {
		return nil
	}
	if err := os.MkdirAll(mountPoint, 0o755); err != nil {
		return fmt.Errorf("mkdir grant mount %s: %w", mountPoint, err)
	}
	grantCache := filepath.Join(m.cacheDir, grantID)
	if err := os.MkdirAll(grantCache, 0o750); err != nil {
		return fmt.Errorf("mkdir grant cache %s: %w", grantCache, err)
	}

	args := []string{"serve", "--fuse", "--mount-point", mountPoint, "--cache-dir", grantCache}
	if configPath != "" {
		args = append(args, "--config", configPath)
	}
	cmd := exec.CommandContext(ctx, m.medvfs, args...)
	cmd.Env = append(os.Environ(),
		"COLABBIO_GRANT_ID="+grantID,
		"COLABBIO_COHORT_GRANT_ID="+grantID,
	)
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start medvfs fuse for grant %s: %w", grantID, err)
	}
	m.procs[grantID] = cmd
	return nil
}

func (m *OSMounter) TeardownGrantMount(grantID, mountPoint string) error {
	m.mu.Lock()
	cmd := m.procs[grantID]
	delete(m.procs, grantID)
	m.mu.Unlock()

	_ = m.Unmount(mountPoint)
	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	}
	return nil
}

func (m *OSMounter) BindMountReadOnly(source, target string) error {
	if err := os.MkdirAll(target, 0o755); err != nil {
		return fmt.Errorf("mkdir target %s: %w", target, err)
	}
	if out, err := exec.Command("mount", "--bind", source, target).CombinedOutput(); err != nil {
		return fmt.Errorf("bind mount %s -> %s: %w (%s)", source, target, err, strings.TrimSpace(string(out)))
	}
	if out, err := exec.Command("mount", "-o", "remount,ro,bind", target).CombinedOutput(); err != nil {
		_ = m.Unmount(target)
		return fmt.Errorf("remount ro %s: %w (%s)", target, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (m *OSMounter) Unmount(target string) error {
	mounted, err := m.IsMounted(target)
	if err == nil && !mounted {
		return nil
	}
	if out, err := exec.Command("umount", target).CombinedOutput(); err != nil {
		return fmt.Errorf("umount %s: %w (%s)", target, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (m *OSMounter) IsMounted(target string) (bool, error) {
	f, err := os.Open("/proc/mounts")
	if err != nil {
		return false, err
	}
	defer f.Close()

	cleanTarget := filepath.Clean(target)
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 2 && filepath.Clean(fields[1]) == cleanTarget {
			return true, nil
		}
	}
	return false, scanner.Err()
}
