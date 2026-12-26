package poolapi

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/util/yaml"
)

type schemaField struct {
	Required   []string               `json:"required"`
	Default    json.RawMessage        `json:"default"`
	Properties map[string]schemaField `json:"properties"`
}

func specSchema(t *testing.T, plural string) schemaField {
	t.Helper()
	path := filepath.Join("..", "..", "charts", "forgejo-krunner", "crds", Group+"_"+plural+".yaml")
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	var crd struct {
		Spec struct {
			Versions []struct {
				Name   string `json:"name"`
				Schema struct {
					OpenAPI schemaField `json:"openAPIV3Schema"`
				} `json:"schema"`
			} `json:"versions"`
		} `json:"spec"`
	}
	if err := yaml.NewYAMLToJSONDecoder(f).Decode(&crd); err != nil {
		t.Fatal(err)
	}
	for _, v := range crd.Spec.Versions {
		if v.Name == Version && slices.Contains(v.Schema.OpenAPI.Required, "spec") {
			return v.Schema.OpenAPI.Properties["spec"]
		}
	}
	t.Fatalf("no %s schema requiring spec", Version)
	return schemaField{}
}

// Nested defaults only apply when the parent object exists or also defaults.
func (s schemaField) fill(t *testing.T, object map[string]any) {
	t.Helper()
	for key, field := range s.Properties {
		value, set := object[key]
		if !set && field.Default != nil {
			if err := json.Unmarshal(field.Default, &value); err != nil {
				t.Fatal(err)
			}
			object[key] = value
		}
		if nested, ok := value.(map[string]any); ok {
			field.fill(t, nested)
		}
	}
}

func compareDefaults[T RunnerPoolSpec | BuildKitPoolSpec](t *testing.T, schema schemaField, raw string, effective T) {
	t.Helper()
	var fields map[string]any
	if err := json.Unmarshal([]byte(raw), &fields); err != nil {
		t.Fatal(err)
	}
	schema.fill(t, fields)
	data, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	var admitted T
	if err := json.Unmarshal(data, &admitted); err != nil {
		t.Fatal(err)
	}
	if !equality.Semantic.DeepEqual(admitted, effective) {
		t.Errorf("pool defaults differ: CRD %s, Go %+v", data, effective)
	}
}

func TestRunnerDefaultsMatchAdmission(t *testing.T) {
	schema := specSchema(t, RunnerPoolGVR.Resource)
	for _, overrides := range []string{
		"",
		`,"job":{"resources":{"requests":{"cpu":"600m"}},"tmpSize":"512Mi"},
		"plugin":{"resources":{"limits":{"ephemeral-storage":"2Gi"}}},"timeoutSeconds":60`,
	} {
		raw := `{"label":"ubuntu", "image":"` + jobImage + `", "maxConcurrent":64` + overrides + `}`
		p := runnerPool()
		if err := json.Unmarshal([]byte(raw), &p.Spec); err != nil {
			t.Fatal(err)
		}
		if err := p.Validate(); err != nil {
			t.Fatal(err)
		}
		compareDefaults(t, schema, raw, p.Spec)
	}
}

func TestBuilderDefaultsMatchAdmission(t *testing.T) {
	schema := specSchema(t, BuildKitPoolGVR.Resource)
	for _, overrides := range []string{"", `,"resources":{"limits":{"cpu":"4"}},"cacheRetention":"Delete"`} {
		raw := `{"shards":16,"slotsPerShard":16,"storageSize":"32Gi"` + overrides + `}`
		p := builderPool()
		if err := json.Unmarshal([]byte(raw), &p.Spec); err != nil {
			t.Fatal(err)
		}
		if err := p.Validate(); err != nil {
			t.Fatal(err)
		}
		compareDefaults(t, schema, raw, p.Spec)
	}
}
