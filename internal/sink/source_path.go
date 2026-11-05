package sink

import (
	"fmt"
	"net/url"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	noSourceDirectory = "no-source"
	sourcePrefix      = "source-"
	sourcePartPrefix  = "source-part-"
	sourceChunkBytes  = 180
)

// SourcePathSegments preserves the opaque key, including slashes and Unicode.
func SourcePathSegments(key *string) ([]string, error) {
	if key == nil {
		return []string{noSourceDirectory}, nil
	}
	if *key == "" || !utf8.ValidString(*key) {
		return nil, fmt.Errorf("source key must be nonempty UTF-8")
	}
	encoded := url.PathEscape(*key)
	var parts []string
	prefix := sourcePrefix
	for len(encoded) > 0 {
		n := min(len(encoded), sourceChunkBytes)
		parts = append(parts, prefix+encoded[:n])
		encoded = encoded[n:]
		prefix = sourcePartPrefix
	}
	return parts, nil
}

func DecodeSourcePath(parts []string) (*string, error) {
	if slices.Equal(parts, []string{noSourceDirectory}) {
		return nil, nil
	}
	var encoded strings.Builder
	for index, part := range parts {
		prefix := sourcePartPrefix
		if index == 0 {
			prefix = sourcePrefix
		}
		value, ok := strings.CutPrefix(part, prefix)
		if !ok || value == "" {
			return nil, fmt.Errorf("invalid source path component")
		}
		encoded.WriteString(value)
	}
	key, err := url.PathUnescape(encoded.String())
	if err != nil {
		return nil, fmt.Errorf("decode source path: %w", err)
	}
	canonical, err := SourcePathSegments(&key)
	if err != nil || !slices.Equal(canonical, parts) {
		return nil, fmt.Errorf("source path is not canonical")
	}
	return &key, nil
}
