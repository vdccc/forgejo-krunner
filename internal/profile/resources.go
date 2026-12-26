package profile

import (
	"errors"
	"fmt"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

var (
	jobDefaults     = resources("250m", "256Mi", "1Gi", "1", "1Gi", "2Gi")
	runnerDefaults  = resources("100m", "128Mi", "", "1", "512Mi", "")
	pluginDefaults  = resources("50m", "64Mi", "", "500m", "256Mi", "")
	builderDefaults = resources("250m", "512Mi", "", "2", "3Gi", "")

	errUnsupportedResource = errors.New("only cpu, memory and ephemeral-storage are supported")
	errMissingResources    = errors.New("incomplete resource requests or limits")
)

func resources(cpu, memory, disk, maxCPU, maxMemory, maxDisk string) v1.ResourceRequirements {
	list := func(cpu, memory, disk string) v1.ResourceList {
		out := v1.ResourceList{
			v1.ResourceCPU:    resource.MustParse(cpu),
			v1.ResourceMemory: resource.MustParse(memory),
		}
		if disk != "" {
			out[v1.ResourceEphemeralStorage] = resource.MustParse(disk)
		}
		return out
	}
	return v1.ResourceRequirements{Requests: list(cpu, memory, disk), Limits: list(maxCPU, maxMemory, maxDisk)}
}

// The controller and Runner have the same baseline. Return a private copy for
// callers applying controller-specific overrides.
func ControllerResources() v1.ResourceRequirements {
	return *runnerDefaults.DeepCopy()
}

func applyResources(r *v1.ResourceRequirements, defaults v1.ResourceRequirements) {
	r.Requests = fillMissing(r.Requests, defaults.Requests)
	r.Limits = fillMissing(r.Limits, defaults.Limits)
}

func fillMissing(list, defaults v1.ResourceList) v1.ResourceList {
	if list == nil {
		return defaults.DeepCopy()
	}
	for key, value := range defaults {
		if _, present := list[key]; !present {
			list[key] = value.DeepCopy()
		}
	}
	return list
}

func validateResources(r v1.ResourceRequirements, defaults v1.ResourceRequirements) error {
	if len(r.Claims) != 0 {
		return errUnsupportedResource
	}
	if err := validateList(r.Requests, defaults.Requests); err != nil {
		return fmt.Errorf("requests: %w", err)
	}
	if err := validateList(r.Limits, defaults.Limits); err != nil {
		return fmt.Errorf("limits: %w", err)
	}
	for key, request := range r.Requests {
		if limit, ok := r.Limits[key]; ok && request.Cmp(limit) > 0 {
			return fmt.Errorf("%s request exceeds limit", key)
		}
	}
	return nil
}

func validateList(list, required v1.ResourceList) error {
	for key := range required {
		if _, ok := list[key]; !ok {
			return errMissingResources
		}
	}
	for key, value := range list {
		switch key {
		case v1.ResourceCPU, v1.ResourceMemory, v1.ResourceEphemeralStorage:
		default:
			return errUnsupportedResource
		}
		if value.Sign() <= 0 {
			return fmt.Errorf("%s must be positive", key)
		}
	}
	return nil
}
