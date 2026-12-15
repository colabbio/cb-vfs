package csi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeMounter struct {
	grantMounts map[string]bool
	bindMounts  map[string]string
	ensureCalls int
	teardowns   int
}

func newFakeMounter() *fakeMounter {
	return &fakeMounter{
		grantMounts: make(map[string]bool),
		bindMounts:  make(map[string]string),
	}
}

func (f *fakeMounter) EnsureGrantMount(_ context.Context, grantID, _, mountPoint string) error {
	if !f.grantMounts[grantID] {
		f.grantMounts[grantID] = true
		f.ensureCalls++
	}
	return nil
}

func (f *fakeMounter) TeardownGrantMount(grantID, _ string) error {
	delete(f.grantMounts, grantID)
	f.teardowns++
	return nil
}

func (f *fakeMounter) BindMountReadOnly(source, target string) error {
	f.bindMounts[filepath.Clean(target)] = source
	return nil
}

func (f *fakeMounter) Unmount(target string) error {
	delete(f.bindMounts, filepath.Clean(target))
	return nil
}

func (f *fakeMounter) IsMounted(target string) (bool, error) {
	_, ok := f.bindMounts[filepath.Clean(target)]
	return ok, nil
}

func testCap() *csi.VolumeCapability {
	return &csi.VolumeCapability{
		AccessMode: &csi.VolumeCapability_AccessMode{
			Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY,
		},
	}
}

func TestIdentityAndNodeInfo(t *testing.T) {
	d := NewDriver(Config{NodeID: "cb-node-01", Mounter: newFakeMounter()})
	info, err := d.GetPluginInfo(context.Background(), &csi.GetPluginInfoRequest{})
	if err != nil || info.Name != DriverName {
		t.Fatalf("unexpected GetPluginInfo: %+v, err=%v", info, err)
	}
	nodeInfo, err := d.NodeGetInfo(context.Background(), &csi.NodeGetInfoRequest{})
	if err != nil || nodeInfo.NodeId != "cb-node-01" {
		t.Fatalf("unexpected NodeGetInfo: %+v, err=%v", nodeInfo, err)
	}
}

func TestNodePublishIdempotentAndRefCounting(t *testing.T) {
	fm := newFakeMounter()
	d := NewDriver(Config{
		NodeID:    "cb-node-01",
		MountRoot: "/var/lib/medvfs/grants",
		Mounter:   fm,
	})

	req1 := &csi.NodePublishVolumeRequest{
		VolumeId:         "vol-1",
		TargetPath:       "/var/lib/kubelet/pods/p1/mount",
		VolumeCapability: testCap(),
		Readonly:         true,
		VolumeContext:    map[string]string{"grantId": "GRANT-PRAD-01"},
	}
	req2 := &csi.NodePublishVolumeRequest{
		VolumeId:         "vol-2",
		TargetPath:       "/var/lib/kubelet/pods/p2/mount",
		VolumeCapability: testCap(),
		Readonly:         true,
		VolumeContext:    map[string]string{"grantId": "GRANT-PRAD-01"},
	}

	// Publish pod 1 twice (idempotency check)
	if _, err := d.NodePublishVolume(context.Background(), req1); err != nil {
		t.Fatalf("publish 1 failed: %v", err)
	}
	if _, err := d.NodePublishVolume(context.Background(), req1); err != nil {
		t.Fatalf("idempotent publish 1 failed: %v", err)
	}
	// Publish pod 2 sharing the same grantId
	if _, err := d.NodePublishVolume(context.Background(), req2); err != nil {
		t.Fatalf("publish 2 failed: %v", err)
	}
	if fm.ensureCalls != 1 {
		t.Fatalf("expected 1 shared FUSE grant mount, got %d", fm.ensureCalls)
	}

	// Unpublish pod 1 -> FUSE mount must remain active for pod 2
	if _, err := d.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId: "vol-1", TargetPath: req1.TargetPath,
	}); err != nil {
		t.Fatalf("unpublish 1 failed: %v", err)
	}
	if fm.teardowns != 0 {
		t.Fatalf("expected 0 teardowns while pod 2 active, got %d", fm.teardowns)
	}

	// Unpublish pod 2 -> FUSE mount must now tear down
	if _, err := d.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId: "vol-2", TargetPath: req2.TargetPath,
	}); err != nil {
		t.Fatalf("unpublish 2 failed: %v", err)
	}
	if fm.teardowns != 1 {
		t.Fatalf("expected 1 teardown after last pod unpublished, got %d", fm.teardowns)
	}
}

func TestNodePublishRejectsReadWriteAndUnauthorizedWorkload(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("resourceId") == "tenant-a/sa-study-a" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()

	d := NewDriver(Config{
		NodeID:       "cb-node-01",
		Mounter:      newFakeMounter(),
		ACLVerifyURL: srv.URL,
	})

	// Reject non-readonly
	_, err := d.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:         "vol-rw",
		TargetPath:       "/tmp/target",
		VolumeCapability: testCap(),
		Readonly:         false,
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for readonly=false, got %v", err)
	}

	// Reject spoofed tenant-b pod trying to mount tenant-a grant
	_, err = d.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:         "vol-spoof",
		TargetPath:       "/tmp/target",
		VolumeCapability: testCap(),
		Readonly:         true,
		VolumeContext: map[string]string{
			"grantId":                              "GRANT-A",
			"csi.storage.k8s.io/pod.namespace":     "tenant-b",
			"csi.storage.k8s.io/serviceaccount.name": "sa-evil",
		},
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for spoofed pod, got %v (err=%v)", status.Code(err), errors.Unwrap(err))
	}
}
