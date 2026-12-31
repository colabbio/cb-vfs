package config

import (
	"fmt"
	"net/url"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// WritePolicyConfig controls hospital IT Deny-by-Default writeback permissions
// for cb-egress-sync sinks (CB-SPEC-MEDVFS-SINKS-045 §4.1).
type WritePolicyConfig struct {
	Enabled        bool     `yaml:"enabled"`
	WritableScopes []string `yaml:"writable_scopes,omitempty"`
	TargetSchema   string   `yaml:"target_schema,omitempty"`
	SinkSecretRef  string   `yaml:"sink_secret_ref,omitempty"`
}

// ProxyAuthSpec models the Layer-L1 auth block in proxy.v1alpha1.schema.json.
type ProxyAuthSpec struct {
	Type      string `yaml:"type"`
	SecretRef string `yaml:"secret_ref,omitempty"`
}

// ProxyUpstreamBlock models the external/hospital upstream block in proxy.v1alpha1.schema.json.
type ProxyUpstreamBlock struct {
	URL       string         `yaml:"url,omitempty"`
	WebURL    string         `yaml:"webUrl,omitempty"`
	WadoRsURL string         `yaml:"wadoRsUrl,omitempty"`
	QidoRsURL string         `yaml:"qidoRsUrl,omitempty"`
	JdbcURL   string         `yaml:"jdbcUrl,omitempty"`
	Auth      *ProxyAuthSpec `yaml:"auth,omitempty"`
}

// ProxyProtocolSpec describes a single Layer-L1 protocol block in proxies.yaml.
type ProxyProtocolSpec struct {
	Mode         string              `yaml:"mode"` // proxy | hybrid-staging | local
	ProxyService string              `yaml:"proxyService,omitempty"`
	InternalURL  string              `yaml:"internal_url,omitempty"`
	InternalDSN  string              `yaml:"internal_dsn,omitempty"`
	Upstream     *ProxyUpstreamBlock `yaml:"upstream,omitempty"`
	Auth         *ProxyAuthSpec      `yaml:"auth,omitempty"`
	WritePolicy  *WritePolicyConfig  `yaml:"write_policy,omitempty"`
}

// ProxyManifest models the Layer-L1 ClinicalProxyConfig / NodeProxyConfig manifest (proxies.yaml).
type ProxyManifest struct {
	APIVersion string `yaml:"apiVersion,omitempty"`
	Kind       string `yaml:"kind,omitempty"`
	Metadata   struct {
		Name          string `yaml:"name,omitempty"`
		Tenant        string `yaml:"tenant,omitempty"`
		NodeID        string `yaml:"node_id,omitempty"`
		CohortGrantID string `yaml:"cohortGrantId,omitempty"`
	} `yaml:"metadata,omitempty"`
	Spec struct {
		FHIR      *ProxyProtocolSpec           `yaml:"fhir,omitempty"`
		DICOM     *ProxyProtocolSpec           `yaml:"dicom,omitempty"`
		OMERO     *ProxyProtocolSpec           `yaml:"omero,omitempty"`
		OMOP      *ProxyProtocolSpec           `yaml:"omop,omitempty"`
		Upstreams map[string]ProxyProtocolSpec `yaml:"upstreams,omitempty"`
	} `yaml:"spec,omitempty"`
	Upstreams map[string]ProxyProtocolSpec `yaml:"upstreams,omitempty"`
}

// LookupProtocol returns the Layer-L1 protocol configuration for fhir, dicom, omero, or omop.
func (pm *ProxyManifest) LookupProtocol(proto string) (*ProxyProtocolSpec, bool) {
	if pm == nil {
		return nil, false
	}
	if pm.Spec.Upstreams != nil {
		if p, ok := pm.Spec.Upstreams[proto]; ok {
			cp := p
			return &cp, true
		}
	}
	if pm.Upstreams != nil {
		if p, ok := pm.Upstreams[proto]; ok {
			cp := p
			return &cp, true
		}
	}
	switch proto {
	case "fhir":
		if pm.Spec.FHIR != nil {
			return pm.Spec.FHIR, true
		}
	case "dicom":
		if pm.Spec.DICOM != nil {
			return pm.Spec.DICOM, true
		}
	case "omero":
		if pm.Spec.OMERO != nil {
			return pm.Spec.OMERO, true
		}
	case "omop":
		if pm.Spec.OMOP != nil {
			return pm.Spec.OMOP, true
		}
	}
	return nil, false
}

// LoadProxyManifest reads and parses a proxies.yaml file if path is non-empty and exists.
func LoadProxyManifest(path string) (*ProxyManifest, error) {
	effective := strings.TrimSpace(path)
	if effective == "" {
		effective = strings.TrimSpace(os.Getenv("COLABBIO_PROXY_CONFIG_PATH"))
	}
	if effective == "" {
		return nil, nil
	}
	data, err := os.ReadFile(effective)
	if err != nil {
		if path == "" && os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading proxies config %q: %w", effective, err)
	}
	var pm ProxyManifest
	if err := yaml.Unmarshal([]byte(os.ExpandEnv(string(data))), &pm); err != nil {
		return nil, fmt.Errorf("parsing proxies config %q: %w", effective, err)
	}
	return &pm, nil
}

// ResolveUpstreamRefs binds all Layer-L2 sources declaring upstream_ref ("proxy://<proto>")
// to concrete internal cluster endpoints/DSNs and injects Hop-1 Study JWT + Cohort Grant credentials
// (CB-SPEC-LAYERED-CONFIG-037 & CB-SPEC-CRED-022).
func ResolveUpstreamRefs(cfg *VFSConfig, proxyCfg *ProxyManifest) error {
	if cfg == nil {
		return nil
	}

	studyToken := strings.TrimSpace(os.Getenv("COLABBIO_STUDY_TOKEN"))
	grantID := resolveEffectiveGrantID(proxyCfg)

	for i := range cfg.Sources {
		src := &cfg.Sources[i]
		ref := strings.TrimSpace(src.UpstreamRef)
		if ref == "" {
			continue
		}

		if src.Endpoint != "" || src.DSN != "" || src.DSNSecret != "" {
			return fmt.Errorf("source %q: upstream_ref (%q) cannot be combined with explicit endpoint, dsn, or dsn_secret", src.ID, ref)
		}
		if src.Auth != nil && strings.TrimSpace(src.Auth.SecretRef) != "" {
			return fmt.Errorf("source %q: upstream_ref (%q) must not declare Hop-2 auth.secret_ref in vfs.yaml", src.ID, ref)
		}

		proto, err := parseProxyScheme(ref)
		if err != nil {
			return fmt.Errorf("source %q: %w", src.ID, err)
		}
		if err := validateAdapterMatchesProtocol(src.Type, proto); err != nil {
			return fmt.Errorf("source %q: %w", src.ID, err)
		}

		// If an explicit proxies.yaml was loaded, verify the protocol exists in it.
		var protoSpec *ProxyProtocolSpec
		if proxyCfg != nil {
			ps, ok := proxyCfg.LookupProtocol(proto)
			if !ok {
				return fmt.Errorf("source %q: upstream_ref %q not found in loaded proxies.yaml", src.ID, ref)
			}
			protoSpec = ps
		}

		effectiveGrant := grantID
		if src.Auth != nil && strings.TrimSpace(src.Auth.GrantID) != "" {
			effectiveGrant = strings.TrimSpace(src.Auth.GrantID)
		}
		authType := resolveEffectiveProxyAuthType(protoSpec)

		if proto == "omop" {
			if authType == "none" {
				src.DSN = resolveInternalOmopDSN(protoSpec, "")
			} else {
				src.DSN = resolveInternalOmopDSN(protoSpec, effectiveGrant)
			}
			continue
		}

		endpoint, dicomWebPath := resolveInternalHTTPEndpointAndPath(proto, protoSpec)
		src.Endpoint = endpoint
		if proto == "dicom" && (strings.HasPrefix(endpoint, "http://") || strings.HasPrefix(endpoint, "https://")) {
			if src.Orthanc == nil {
				src.Orthanc = &OrthancQueryConfig{}
			}
			if dicomWebPath != "" && strings.TrimSpace(src.Orthanc.DICOMwebPath) == "" {
				src.Orthanc.DICOMwebPath = dicomWebPath
			}
		}

		if authType == "none" {
			src.Auth = &AuthConfig{
				Type:                 "none",
				PropagateCohortGrant: false,
			}
			continue
		}

		token := studyToken
		if token == "" {
			token = "dev-token"
		}
		src.Auth = &AuthConfig{
			Type:                 "bearer",
			Token:                token,
			PropagateCohortGrant: true,
			GrantID:              effectiveGrant,
		}
	}
	return nil
}

func resolveEffectiveGrantID(proxyCfg *ProxyManifest) string {
	if v := strings.TrimSpace(os.Getenv("COLABBIO_GRANT_ID")); v != "" {
		return v
	}
	// Fallback for federated-training-job.yaml compatibility (COLABBIO_COHORT_GRANT_ID)
	if v := strings.TrimSpace(os.Getenv("COLABBIO_COHORT_GRANT_ID")); v != "" {
		return v
	}
	if proxyCfg != nil && strings.TrimSpace(proxyCfg.Metadata.CohortGrantID) != "" {
		return strings.TrimSpace(proxyCfg.Metadata.CohortGrantID)
	}
	return ""
}

func parseProxyScheme(ref string) (string, error) {
	const prefix = "proxy://"
	if !strings.HasPrefix(ref, prefix) {
		return "", fmt.Errorf("invalid upstream_ref %q: expected scheme proxy://(fhir|dicom|omero|omop)", ref)
	}
	rest := strings.TrimPrefix(ref, prefix)
	parts := strings.SplitN(rest, "/", 2)
	proto := strings.ToLower(strings.TrimSpace(parts[0]))
	switch proto {
	case "fhir", "dicom", "omero", "omop":
		return proto, nil
	default:
		return "", fmt.Errorf("unsupported proxy protocol %q in upstream_ref %q (supported: fhir, dicom, omero, omop)", proto, ref)
	}
}

func validateAdapterMatchesProtocol(adapterType, proto string) error {
	switch proto {
	case "fhir":
		if adapterType != "fhir" {
			return fmt.Errorf("upstream_ref proxy://fhir requires source type \"fhir\" (got %q)", adapterType)
		}
	case "omero":
		if adapterType != "omero" {
			return fmt.Errorf("upstream_ref proxy://omero requires source type \"omero\" (got %q)", adapterType)
		}
	case "dicom":
		if adapterType != "orthanc" && adapterType != "dicom" {
			return fmt.Errorf("upstream_ref proxy://dicom requires source type \"orthanc\" or \"dicom\" (got %q)", adapterType)
		}
	case "omop":
		if adapterType != "omop" && adapterType != "sql" {
			return fmt.Errorf("upstream_ref proxy://omop requires source type \"omop\" or \"sql\" (got %q)", adapterType)
		}
	}
	return nil
}

func resolveEffectiveProxyAuthType(spec *ProxyProtocolSpec) string {
	if spec == nil {
		return ""
	}
	if spec.Upstream != nil && spec.Upstream.Auth != nil && strings.TrimSpace(spec.Upstream.Auth.Type) != "" {
		return strings.ToLower(strings.TrimSpace(spec.Upstream.Auth.Type))
	}
	if spec.Auth != nil && strings.TrimSpace(spec.Auth.Type) != "" {
		return strings.ToLower(strings.TrimSpace(spec.Auth.Type))
	}
	return ""
}

func splitDICOMwebURL(rawURL string) (baseEndpoint string, dicomWebPath string) {
	trimmed := strings.TrimRight(strings.TrimSpace(rawURL), "/")
	u, err := url.Parse(trimmed)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return trimmed, ""
	}
	baseEndpoint = u.Scheme + "://" + u.Host
	if u.Path != "" && u.Path != "/" {
		dicomWebPath = u.Path
	}
	return baseEndpoint, dicomWebPath
}

func resolveInternalHTTPEndpoint(proto string, spec *ProxyProtocolSpec) string {
	ep, _ := resolveInternalHTTPEndpointAndPath(proto, spec)
	return ep
}

func resolveInternalHTTPEndpointAndPath(proto string, spec *ProxyProtocolSpec) (string, string) {
	// Tier 1a: Explicit internal_url or proxyService in proxies.yaml
	if spec != nil {
		if strings.TrimSpace(spec.InternalURL) != "" {
			if proto == "dicom" {
				return splitDICOMwebURL(spec.InternalURL)
			}
			return strings.TrimRight(strings.TrimSpace(spec.InternalURL), "/"), ""
		}
		if strings.TrimSpace(spec.ProxyService) != "" {
			svc := strings.TrimSpace(spec.ProxyService)
			if !strings.HasPrefix(svc, "http://") && !strings.HasPrefix(svc, "https://") {
				svc = "http://" + svc
			}
			if proto == "fhir" && !strings.HasSuffix(svc, "/fhir") {
				svc = strings.TrimRight(svc, "/") + "/fhir"
			}
			return svc, ""
		}
		// Tier 1b: Direct upstream block in proxies.yaml (e.g. Public Commons IDR OMERO / NCI IDC DICOMweb)
		if spec.Upstream != nil && spec.Mode != "local" {
			if proto == "dicom" {
				dicomURL := strings.TrimSpace(spec.Upstream.QidoRsURL)
				if dicomURL == "" {
					dicomURL = strings.TrimSpace(spec.Upstream.WadoRsURL)
				}
				if dicomURL == "" {
					dicomURL = strings.TrimSpace(spec.Upstream.URL)
				}
				if dicomURL != "" {
					return splitDICOMwebURL(dicomURL)
				}
			} else if strings.TrimSpace(spec.Upstream.URL) != "" {
				return strings.TrimRight(strings.TrimSpace(spec.Upstream.URL), "/"), ""
			}
		}
	}

	// Tier 2: Orchestrator-injected environment variable
	envKey := "COLABBIO_UPSTREAM_" + strings.ToUpper(proto) + "_URL"
	if v := strings.TrimSpace(os.Getenv(envKey)); v != "" {
		if proto == "dicom" && strings.Contains(strings.TrimPrefix(strings.TrimPrefix(v, "https://"), "http://"), "/") {
			return splitDICOMwebURL(v)
		}
		return strings.TrimRight(v, "/"), ""
	}

	// Tier 3: Invariant in-cluster Kubernetes Service DNS convention
	switch proto {
	case "fhir":
		return "http://cb-fhir:8080/fhir", ""
	case "dicom":
		return "http://cb-orthanc:8042", ""
	case "omero":
		return "http://cb-omero:4080", ""
	default:
		return "http://cb-" + proto + ":8080", ""
	}
}

func resolveInternalOmopDSN(spec *ProxyProtocolSpec, grantID string) string {
	baseDSN := "postgres://cb_study_runner@cb-omop-db:5432/omop_cdm?sslmode=prefer"
	if spec != nil && strings.TrimSpace(spec.InternalDSN) != "" {
		baseDSN = strings.TrimSpace(spec.InternalDSN)
	} else if spec != nil && spec.Upstream != nil && strings.TrimSpace(spec.Upstream.JdbcURL) != "" {
		baseDSN = strings.TrimPrefix(strings.TrimSpace(spec.Upstream.JdbcURL), "jdbc:")
	} else if envDSN := strings.TrimSpace(os.Getenv("COLABBIO_UPSTREAM_OMOP_DSN")); envDSN != "" {
		baseDSN = envDSN
	}

	if grantID == "" {
		return baseDSN
	}
	return appendGrantIDOptionToDSN(baseDSN, grantID)
}

func appendGrantIDOptionToDSN(dsn, grantID string) string {
	optVal := "-c app.current_grant_id=" + grantID
	u, err := url.Parse(dsn)
	if err != nil || u.Scheme == "" {
		sep := "?"
		if strings.Contains(dsn, "?") {
			sep = "&"
		}
		return dsn + sep + "options=" + url.QueryEscape(optVal)
	}
	q := u.Query()
	existing := q.Get("options")
	if existing != "" {
		q.Set("options", existing+" "+optVal)
	} else {
		q.Set("options", optVal)
	}
	u.RawQuery = q.Encode()
	return u.String()
}
