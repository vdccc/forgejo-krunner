package profile

import (
	"errors"
	"fmt"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const DefaultTimeoutSeconds int64 = 2700

var (
	errTimeout       = errors.New("timeoutSeconds must be between 60 and 86400")
	errVolumeSize    = errors.New("workspaceSize and tmpSize must be positive")
	errVolumeLimit   = errors.New("workspaceSize plus tmpSize exceeds ephemeral-storage limit")
	errArchitectures = errors.New("job and runner architectures must match")
)

func ValidateTimeout(seconds int64) error {
	if seconds < 60 || seconds > 86400 {
		return errTimeout
	}
	return nil
}

// ApplyDefaults fills missing fields in place on an owned, decoded job profile.
func (j *Job) ApplyDefaults() {
	applyResources(&j.Resources, jobDefaults)
	j.NodeSelector = applyPlacement(j.NodeSelector, j.Tolerations)
	if j.WorkspaceSize == nil {
		j.WorkspaceSize = new(resource.MustParse("1Gi"))
	}
	if j.TmpSize == nil {
		j.TmpSize = new(resource.MustParse("256Mi"))
	}
}

// Validate checks a complete launch profile without silently defaulting a
// truncated configuration passed to the plugin.
func (j Job) Validate() error {
	if err := validateResources(j.Resources, jobDefaults); err != nil {
		return err
	}
	if j.WorkspaceSize == nil || j.WorkspaceSize.Sign() <= 0 || j.TmpSize == nil || j.TmpSize.Sign() <= 0 {
		return errVolumeSize
	}
	total := j.WorkspaceSize.DeepCopy()
	total.Add(*j.TmpSize)
	if total.Cmp(j.Resources.Limits[v1.ResourceEphemeralStorage]) > 0 {
		return errVolumeLimit
	}
	return validatePlacement(j.NodeSelector, j.Tolerations)
}

// PrepareRunner defaults and validates all three components together. The
// plugin shares the runner Pod's placement and must launch compatible jobs.
func PrepareRunner(job *Job, runner *Runner, plugin *Plugin) error {
	job.ApplyDefaults()
	if err := job.Validate(); err != nil {
		return fmt.Errorf("job: %w", err)
	}
	applyResources(&runner.Resources, runnerDefaults)
	if err := validateResources(runner.Resources, runnerDefaults); err != nil {
		return fmt.Errorf("runner: %w", err)
	}
	runner.NodeSelector = applyPlacement(runner.NodeSelector, runner.Tolerations)
	if err := validatePlacement(runner.NodeSelector, runner.Tolerations); err != nil {
		return fmt.Errorf("runner: %w", err)
	}
	if job.NodeSelector[v1.LabelArchStable] != runner.NodeSelector[v1.LabelArchStable] {
		return errArchitectures
	}

	applyResources(&plugin.Resources, pluginDefaults)
	if err := validateResources(plugin.Resources, pluginDefaults); err != nil {
		return fmt.Errorf("plugin: %w", err)
	}
	return nil
}

// PrepareBuilder applies in-place defaults to the builder spec's owned fields.
func PrepareBuilder(r *v1.ResourceRequirements, selector *map[string]string, tolerations []v1.Toleration) error {
	applyResources(r, builderDefaults)
	if err := validateResources(*r, builderDefaults); err != nil {
		return err
	}
	*selector = applyPlacement(*selector, tolerations)
	return validatePlacement(*selector, tolerations)
}
