// Package v1alpha1 defines the Forgejo KRunner provisioning API.
//
// +kubebuilder:object:generate=true
// +groupName=krunner.vdccc.github.io
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

//go:generate controller-gen object paths=.
//go:generate controller-gen crd paths=. output:crd:artifacts:config=../../charts/forgejo-krunner-operator/crds

const GroupName = "krunner.vdccc.github.io"

var GroupVersion = schema.GroupVersion{Group: GroupName, Version: "v1alpha1"}

func AddToScheme(s *runtime.Scheme) error {
	s.AddKnownTypes(GroupVersion, &ForgejoInstance{}, &ForgejoInstanceList{}, &ForgejoRunner{}, &ForgejoRunnerList{})
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}
