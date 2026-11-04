package sink

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"
	"unsafe"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/spool"
	"golang.org/x/sys/unix"
)

const syncFailureChildEnv = "SIPHON_TEST_SYNC_FAILURE_CHILD"

func TestFileSinkSyncFailure(t *testing.T) {
	if mode := os.Getenv(syncFailureChildEnv); mode != "" {
		testFileSinkSyncFailureChild(t, mode)
		return
	}
	for _, mode := range []string{"new", "existing"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFileSinkSyncFailure$")
			command.Env = append(os.Environ(), syncFailureChildEnv+"="+mode)
			output, err := command.CombinedOutput()
			if err != nil {
				t.Fatalf("fsync failure probe: %v\n%s", err, output)
			}
		})
	}
}

func testFileSinkSyncFailureChild(t *testing.T, mode string) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	writer, err := NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("payload")
	source := filepath.Join(t.TempDir(), "payload")
	if err := os.WriteFile(source, data, 0o600); err != nil {
		t.Fatal(err)
	}
	payload := spool.Payload{Path: source}
	if mode == "existing" {
		if _, err := writer.Write(context.Background(), envelope(), grantFor(data), payload); err != nil {
			t.Fatal(err)
		}
	}
	// Restrict only this disposable child thread. Real fsync syscalls fail with EIO.
	filters := []unix.SockFilter{
		{Code: unix.BPF_LD | unix.BPF_W | unix.BPF_ABS, K: 0},
		{Code: unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, K: uint32(unix.SYS_FSYNC), Jf: 1},
		{Code: unix.BPF_RET | unix.BPF_K, K: unix.SECCOMP_RET_ERRNO | uint32(unix.EIO)},
		{Code: unix.BPF_RET | unix.BPF_K, K: unix.SECCOMP_RET_ALLOW},
	}
	program := unix.SockFprog{Len: uint16(len(filters)), Filter: &filters[0]}
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		t.Fatal(err)
	}
	_, _, errno := unix.Syscall6(unix.SYS_PRCTL, unix.PR_SET_SECCOMP, unix.SECCOMP_MODE_FILTER, uintptr(unsafe.Pointer(&program)), 0, 0, 0)
	runtime.KeepAlive(program)
	if errno != 0 {
		t.Fatal(errno)
	}
	target, err := writer.Write(context.Background(), envelope(), grantFor(data), payload)
	if err == nil || target != "" {
		t.Fatalf("sync failure reported success: %q %v", target, err)
	}
}
