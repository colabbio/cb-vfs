package csi

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	DriverName    = "medvfs.colabbio.org"
	DriverVersion = "0.7.0"
)

// GrantVerifier authorizes whether a Pod's Kubernetes identity may mount a cohort grant.
type GrantVerifier func(ctx context.Context, grantID, podNamespace, serviceAccount string) error

// Config configures the MedVFS CSI Node Driver.
type Config struct {
	NodeID       string
	MountRoot    string
	Endpoint     string
	ACLVerifyURL string
	Mounter      Mounter
	VerifyGrant  GrantVerifier
	Logger       *zap.Logger
}

// Driver implements CSI IdentityServer and NodeServer for MedVFS (CB-SPEC-MEDVFS-CSI-068).
type Driver struct {
	csi.UnimplementedIdentityServer
	csi.UnimplementedNodeServer

	cfg        Config
	mu         sync.Mutex
	grantRefs  map[string]map[string]struct{} // grantID -> set of targetPaths
	targetToID map[string]string              // targetPath -> grantID
}

// NewDriver constructs a validated CSI Driver instance.
func NewDriver(cfg Config) *Driver {
	if cfg.Logger == nil {
		cfg.Logger = zap.NewNop()
	}
	if cfg.MountRoot == "" {
		cfg.MountRoot = "/var/lib/medvfs/grants"
	}
	if cfg.Mounter == nil {
		cfg.Mounter = NewOSMounter("medvfs", filepath.Join(cfg.MountRoot, ".cache"))
	}
	if cfg.VerifyGrant == nil && cfg.ACLVerifyURL != "" {
		cfg.VerifyGrant = httpGrantVerifier(cfg.ACLVerifyURL)
	}
	return &Driver{
		cfg:        cfg,
		grantRefs:  make(map[string]map[string]struct{}),
		targetToID: make(map[string]string),
	}
}

// Run starts the CSI gRPC server on a Unix domain socket until ctx is cancelled.
func (d *Driver) Run(ctx context.Context) error {
	sockPath := strings.TrimPrefix(d.cfg.Endpoint, "unix://")
	if err := os.MkdirAll(filepath.Dir(sockPath), 0o750); err != nil {
		return fmt.Errorf("mkdir csi socket dir: %w", err)
	}
	_ = os.Remove(sockPath)

	lis, err := net.Listen("unix", sockPath)
	if err != nil {
		return fmt.Errorf("listen %s: %w", sockPath, err)
	}
	srv := grpc.NewServer()
	csi.RegisterIdentityServer(srv, d)
	csi.RegisterNodeServer(srv, d)

	go func() {
		<-ctx.Done()
		srv.GracefulStop()
	}()
	d.cfg.Logger.Info("MedVFS CSI driver listening", zap.String("endpoint", d.cfg.Endpoint), zap.String("nodeId", d.cfg.NodeID))
	return srv.Serve(lis)
}

func (d *Driver) GetPluginInfo(context.Context, *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	return &csi.GetPluginInfoResponse{
		Name:          DriverName,
		VendorVersion: DriverVersion,
	}, nil
}

func (d *Driver) GetPluginCapabilities(context.Context, *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	return &csi.GetPluginCapabilitiesResponse{}, nil
}

func (d *Driver) Probe(context.Context, *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	return &csi.ProbeResponse{}, nil
}

func (d *Driver) NodeGetInfo(context.Context, *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	if d.cfg.NodeID == "" {
		return nil, status.Error(codes.Internal, "nodeID is not configured")
	}
	return &csi.NodeGetInfoResponse{NodeId: d.cfg.NodeID}, nil
}

func (d *Driver) NodeGetCapabilities(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	return &csi.NodeGetCapabilitiesResponse{}, nil
}

func (d *Driver) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	if req.GetTargetPath() == "" {
		return nil, status.Error(codes.InvalidArgument, "target_path is required")
	}
	if req.GetVolumeCapability() == nil {
		return nil, status.Error(codes.InvalidArgument, "volume_capability is required")
	}
	if !req.GetReadonly() {
		return nil, status.Error(codes.InvalidArgument, "medvfs CSI only supports readOnly mounts")
	}

	vctx := req.GetVolumeContext()
	grantID := firstNonEmpty(vctx["grantId"], vctx["cohortGrantId"], req.GetVolumeId())
	podNS := vctx["csi.storage.k8s.io/pod.namespace"]
	podSA := vctx["csi.storage.k8s.io/serviceaccount.name"]
	configPath := vctx["config"]

	if d.cfg.VerifyGrant != nil {
		if err := d.cfg.VerifyGrant(ctx, grantID, podNS, podSA); err != nil {
			return nil, status.Errorf(codes.PermissionDenied, "workload (%s/%s) not authorized for grant %s: %v", podNS, podSA, grantID, err)
		}
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	target := filepath.Clean(req.GetTargetPath())
	if mounted, _ := d.cfg.Mounter.IsMounted(target); mounted {
		return &csi.NodePublishVolumeResponse{}, nil
	}

	grantMount := filepath.Join(d.cfg.MountRoot, grantID)
	if err := d.cfg.Mounter.EnsureGrantMount(ctx, grantID, configPath, grantMount); err != nil {
		return nil, status.Errorf(codes.Internal, "ensure grant mount: %v", err)
	}
	if err := d.cfg.Mounter.BindMountReadOnly(grantMount, target); err != nil {
		return nil, status.Errorf(codes.Internal, "bind mount to target: %v", err)
	}

	if d.grantRefs[grantID] == nil {
		d.grantRefs[grantID] = make(map[string]struct{})
	}
	d.grantRefs[grantID][target] = struct{}{}
	d.targetToID[target] = grantID
	return &csi.NodePublishVolumeResponse{}, nil
}

func (d *Driver) NodeUnpublishVolume(_ context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	if req.GetTargetPath() == "" {
		return nil, status.Error(codes.InvalidArgument, "target_path is required")
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	target := filepath.Clean(req.GetTargetPath())
	if err := d.cfg.Mounter.Unmount(target); err != nil {
		return nil, status.Errorf(codes.Internal, "unmount target: %v", err)
	}

	grantID := d.targetToID[target]
	delete(d.targetToID, target)
	if grantID != "" {
		delete(d.grantRefs[grantID], target)
		if len(d.grantRefs[grantID]) == 0 {
			delete(d.grantRefs, grantID)
			grantMount := filepath.Join(d.cfg.MountRoot, grantID)
			if err := d.cfg.Mounter.TeardownGrantMount(grantID, grantMount); err != nil {
				return nil, status.Errorf(codes.Internal, "teardown grant mount: %v", err)
			}
		}
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

func httpGrantVerifier(baseURL string) GrantVerifier {
	client := &http.Client{Timeout: 3 * time.Second}
	return func(ctx context.Context, grantID, podNamespace, serviceAccount string) error {
		u, err := url.Parse(strings.TrimRight(baseURL, "/") + "/internal/v1/acl/verify")
		if err != nil {
			return err
		}
		q := u.Query()
		q.Set("grantId", grantID)
		q.Set("modality", "vfs")
		q.Set("resourceId", podNamespace+"/"+serviceAccount)
		u.RawQuery = q.Encode()

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("ACL endpoint returned HTTP %d", resp.StatusCode)
		}
		return nil
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
