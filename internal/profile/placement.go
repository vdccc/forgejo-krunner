package profile

import (
	"errors"
	"fmt"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/validate/content"
)

var (
	errInvalidPlatform   = errors.New("nodeSelector must specify Linux and an architecture")
	errInvalidLabel      = errors.New("invalid Kubernetes label key or value")
	errInvalidToleration = errors.New("invalid taint toleration")
	errTolerationLimit   = errors.New("at most 64 tolerations are allowed")
)

func applyPlacement(selector map[string]string, tolerations []v1.Toleration) map[string]string {
	if selector == nil {
		selector = make(map[string]string, 2)
	}
	if _, ok := selector[v1.LabelOSStable]; !ok {
		selector[v1.LabelOSStable] = "linux"
	}
	if _, ok := selector[v1.LabelArchStable]; !ok {
		selector[v1.LabelArchStable] = "amd64"
	}
	for i := range tolerations {
		if tolerations[i].Operator == "" {
			tolerations[i].Operator = v1.TolerationOpEqual
		}
	}
	return selector
}

func validatePlacement(selector map[string]string, tolerations []v1.Toleration) error {
	if len(tolerations) > 64 {
		return errTolerationLimit
	}
	if selector[v1.LabelOSStable] != "linux" || selector[v1.LabelArchStable] == "" {
		return errInvalidPlatform
	}
	for key, value := range selector {
		if len(content.IsLabelKey(key)) != 0 || len(content.IsLabelValue(value)) != 0 {
			return fmt.Errorf("nodeSelector: %w", errInvalidLabel)
		}
	}
	for i, t := range tolerations {
		if err := validateToleration(t); err != nil {
			return fmt.Errorf("tolerations[%d]: %w", i, err)
		}
	}
	return nil
}

func validateToleration(t v1.Toleration) error {
	if t.Key != "" && len(content.IsLabelKey(t.Key)) != 0 {
		return errInvalidLabel
	}
	switch t.Operator {
	case v1.TolerationOpEqual:
		if t.Key == "" || len(content.IsLabelValue(t.Value)) != 0 {
			return errInvalidLabel
		}
	case v1.TolerationOpExists:
		if t.Value != "" {
			return errInvalidToleration
		}
	default:
		return errInvalidToleration
	}
	switch t.Effect {
	case "", v1.TaintEffectNoSchedule, v1.TaintEffectPreferNoSchedule, v1.TaintEffectNoExecute:
	default:
		return errInvalidToleration
	}
	if t.TolerationSeconds != nil && (t.Effect != v1.TaintEffectNoExecute || *t.TolerationSeconds < 0) {
		return errInvalidToleration
	}
	return nil
}
