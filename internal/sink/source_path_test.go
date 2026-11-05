package sink

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestSourcePathRoundTrip(t *testing.T) {
	for _, key := range []string{"site-a", "no-source", "part-foo", "../x/y?z=%", "a+b", strings.Repeat("猫", 160)} {
		parts, err := SourcePathSegments(&key)
		if err != nil {
			t.Fatal(err)
		}
		for _, part := range parts {
			if len(part) > sourceChunkBytes+len(sourcePartPrefix) || filepath.Base(part) != part {
				t.Fatalf("unsafe filesystem component: %q", part)
			}
		}
		decoded, err := DecodeSourcePath(parts)
		if err != nil || decoded == nil || *decoded != key {
			t.Fatalf("round trip failed: %v %v", decoded, err)
		}
	}
	key := "site-a"
	parts, _ := SourcePathSegments(&key)
	if len(parts) != 1 || parts[0] != "source-site-a" {
		t.Fatalf("unexpected layout: %v", parts)
	}
}

func TestSourcePathAbsentAndInvalid(t *testing.T) {
	parts, err := SourcePathSegments(nil)
	if err != nil || len(parts) != 1 || parts[0] != noSourceDirectory {
		t.Fatalf("unexpected absent key: %v %v", parts, err)
	}
	if key, err := DecodeSourcePath(parts); err != nil || key != nil {
		t.Fatalf("unexpected absent round trip: %v %v", key, err)
	}
	for _, parts := range [][]string{nil, {"source-"}, {"source-a", "source-part-"}, {"source-%2f"}, {"../source-a"}} {
		if _, err := DecodeSourcePath(parts); err == nil {
			t.Fatalf("accepted malformed path: %v", parts)
		}
	}
	for _, key := range []string{"", string([]byte{0xff})} {
		if _, err := SourcePathSegments(&key); err == nil {
			t.Fatal("accepted invalid key")
		}
	}
}
