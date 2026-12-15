package main

import (
	"os"
	"os/signal"
	"syscall"

	"github.com/colabbio/medvfs/internal/csi"
	"github.com/spf13/cobra"
)

func cmdCsi() *cobra.Command {
	var (
		csiAddress   string
		nodeID       string
		mountRoot    string
		aclVerifyURL string
	)

	cmd := &cobra.Command{
		Use:   "csi",
		Short: "Run MedVFS as a Kubernetes CSI Node Plugin (medvfs.colabbio.org)",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()

			drv := csi.NewDriver(csi.Config{
				NodeID:       nodeID,
				MountRoot:    mountRoot,
				Endpoint:     csiAddress,
				ACLVerifyURL: aclVerifyURL,
				Logger:       log,
			})
			return drv.Run(ctx)
		},
	}

	cmd.Flags().StringVar(&csiAddress, "csi-address", "/csi/csi.sock", "CSI Unix domain socket path")
	cmd.Flags().StringVar(&nodeID, "node-id", os.Getenv("NODE_ID"), "Kubernetes node name")
	cmd.Flags().StringVar(&mountRoot, "mount-root", "/var/lib/medvfs/grants", "Root directory for per-grant FUSE mounts")
	cmd.Flags().StringVar(&aclVerifyURL, "acl-verify-url", os.Getenv("COLABBIO_ACL_VERIFY_URL"), "Optional cb-svc-ai base URL for podInfoOnMount grant authorization")
	return cmd
}
