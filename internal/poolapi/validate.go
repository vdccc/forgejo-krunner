package poolapi

import (
	"errors"
	"regexp"

	"github.com/vdccc/forgejo-krunner/internal/profile"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/api/validate/content"
)

var (
	poolName    = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,38}[a-z0-9])?$`)
	runnerLabel = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)

	errPoolName     = errors.New("metadata.name must be a lowercase DNS label of at most 40 characters")
	errRunnerLabel  = errors.New("invalid runs-on label")
	errImage        = errors.New("image must be a named image pinned by SHA-256 digest")
	errLimit        = errors.New("maxConcurrent must be between 1 and 64")
	errBuilder      = errors.New("buildkitPool must be a valid pool name")
	errShards       = errors.New("shards must be between 1 and 16")
	errSlots        = errors.New("slotsPerShard must be between 1 and 16")
	errStorage      = errors.New("storageSize must be a positive quantity")
	errStorageClass = errors.New("storageClassName must be a DNS subdomain")
	errRetention    = errors.New("cacheRetention must be Retain or Delete")
)

// Validate applies defaults to a freshly decoded pool. Only a successful result
// is suitable for dispatch. Never pass a shared cache entry.
func (p *RunnerPool) Validate() error {
	s := &p.Spec
	switch {
	case !poolName.MatchString(p.Name):
		return errPoolName
	case !runnerLabel.MatchString(s.Label):
		return errRunnerLabel
	case !profile.ValidImageDigest(s.Image):
		return errImage
	case s.MaxConcurrent < 1 || s.MaxConcurrent > 64:
		return errLimit
	case s.BuildKitPool != "" && !poolName.MatchString(s.BuildKitPool):
		return errBuilder
	}
	if s.TimeoutSeconds == 0 {
		s.TimeoutSeconds = profile.DefaultTimeoutSeconds
	}
	if err := profile.ValidateTimeout(s.TimeoutSeconds); err != nil {
		return err
	}
	return profile.PrepareRunner(&s.Job, &s.Runner, &s.Plugin)
}

// Validate defaults an owned builder pool before resource reconciliation.
func (p *BuildKitPool) Validate() error {
	s := &p.Spec
	switch {
	case !poolName.MatchString(p.Name):
		return errPoolName
	case s.Shards < 1 || s.Shards > 16:
		return errShards
	case s.SlotsPerShard < 1 || s.SlotsPerShard > 16:
		return errSlots
	case s.StorageClassName != "" && len(content.IsDNS1123Subdomain(s.StorageClassName)) != 0:
		return errStorageClass
	}
	if q, err := resource.ParseQuantity(s.StorageSize); err != nil || q.Sign() <= 0 {
		return errStorage
	}
	switch s.CacheRetention {
	case "":
		s.CacheRetention = "Retain"
	case "Retain", "Delete":
	default:
		return errRetention
	}
	return profile.PrepareBuilder(&s.Resources, &s.NodeSelector, s.Tolerations)
}
