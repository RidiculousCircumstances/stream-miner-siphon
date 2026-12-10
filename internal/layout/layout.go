package layout

import (
	"fmt"
	"path/filepath"
	"strings"
)

const (
	Reject        = "reject"
	Replace       = "replace"
	Private       = "private"
	Group         = "group"
	SourceKey     = "{source_key}"
	DatasetName   = "{dataset_name}"
	maxComponents = 16
	maxPathBytes  = 1023
)

type Settings struct {
	Template string `json:"template" yaml:"template"`
	Conflict string `json:"conflict" yaml:"conflict"`
	Access   string `json:"access" yaml:"access"`
}

func (s Settings) Configured() bool { return s.Template != "" }
func (s Settings) Shared() bool     { return s.Access == Group }

func (s Settings) Validate() error {
	if s.Access != "" && s.Access != Private && s.Access != Group {
		return fmt.Errorf("output access must be private or group")
	}
	if !s.Configured() {
		if s.Conflict != "" && s.Conflict != Reject {
			return fmt.Errorf("replace requires a configured directory path")
		}
		return nil
	}
	if s.Conflict != "" && s.Conflict != Reject && s.Conflict != Replace {
		return fmt.Errorf("existing result handling must be reject or replace")
	}
	parts := strings.Split(s.Template, "/")
	if len(parts) > maxComponents || len(s.Template) > maxPathBytes {
		return fmt.Errorf("directory path template exceeds its length limit")
	}
	hasName := false
	for _, part := range parts {
		switch part {
		case DatasetName:
			hasName = true
		case SourceKey:
		default:
			if !validComponent(part) {
				return fmt.Errorf("invalid directory template component")
			}
		}
	}
	if !hasName {
		return fmt.Errorf("directory template must contain {dataset_name}")
	}
	return nil
}

func (s Settings) Resolve(root string, sourceKey *string, datasetName string) ([]string, error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	if !s.Configured() {
		return nil, fmt.Errorf("directory path template is not configured")
	}
	parts := strings.Split(s.Template, "/")
	for i, part := range parts {
		switch part {
		case SourceKey:
			if sourceKey == nil || *sourceKey == "" {
				return nil, fmt.Errorf("Dataset has no source_key")
			}
			parts[i] = *sourceKey
		case DatasetName:
			parts[i] = datasetName
		}
		if !validComponent(parts[i]) {
			return nil, fmt.Errorf("Dataset path component is invalid")
		}
	}
	if len(filepath.Join(append([]string{root}, parts...)...)) > maxPathBytes {
		return nil, fmt.Errorf("result path exceeds 1023 bytes")
	}
	return parts, nil
}

func validComponent(name string) bool {
	if len(name) == 0 || len(name) > 255 || strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".") {
		return false
	}
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("-_.", r)) {
			return false
		}
	}
	return true
}
