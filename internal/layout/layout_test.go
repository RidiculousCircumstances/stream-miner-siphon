package layout

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestResolveDatasetComponents(t *testing.T) {
	policy := Settings{Template: "{source_key}/{dataset_name}", Conflict: Replace}
	source := "feed-source"
	got, err := policy.Resolve(filepath.Join("output", "results"), &source, "8499450280")
	if err != nil || !reflect.DeepEqual(got, []string{"feed-source", "8499450280"}) {
		t.Fatalf("dataset path = %q, %v", got, err)
	}
	if _, err := policy.Resolve("output", nil, "8499450280"); err == nil {
		t.Fatal("missing source key was accepted")
	}
	for _, invalid := range []string{"", "../another", "one/two", "/absolute", `windows\path`, ".hidden", "trailing.", strings.Repeat("a", 256)} {
		if _, err := policy.Resolve("output", &source, invalid); err == nil {
			t.Fatalf("accepted invalid component %q", invalid)
		}
	}
	if _, err := policy.Resolve(strings.Repeat("a", 1023), &source, "dataset"); err == nil {
		t.Fatal("accepted an overlong final path")
	}
}

func TestValidateTemplateRequiresLiteralComponents(t *testing.T) {
	for _, invalid := range []string{"/{dataset_name}", "../{dataset_name}", "{source_key}", "{dataset_name}/", "{dataset_name}/${cmd}", "prefix-{dataset_name}"} {
		if err := (Settings{Template: invalid}).Validate(); err == nil {
			t.Fatalf("accepted invalid template %q", invalid)
		}
	}
	if err := (Settings{Conflict: Replace}).Validate(); err == nil {
		t.Fatal("enabled replacement for the legacy layout")
	}
}
