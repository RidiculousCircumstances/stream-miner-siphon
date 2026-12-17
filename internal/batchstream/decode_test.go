package batchstream

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"testing"
)

type receiver struct {
	complete []int
	buffers  map[int]*bytes.Buffer
	aborted  bool
	refused  []int
}

func (r *receiver) Open(id int) (io.Writer, error) {
	b := &bytes.Buffer{}
	r.buffers[id] = b
	return b, nil
}
func (r *receiver) Complete(id int) error         { r.complete = append(r.complete, id); return nil }
func (r *receiver) Refuse(id int, _ string) error { r.refused = append(r.refused, id); return nil }
func (r *receiver) Abort(error)                   { r.aborted = true }
func frame(kind byte, body []byte) []byte {
	header := make([]byte, 5)
	header[0] = kind
	binary.BigEndian.PutUint32(header[1:], uint32(len(body)))
	return append(header, body...)
}
func meta(kind byte, value map[string]any) []byte {
	raw, _ := json.Marshal(value)
	return frame(kind, raw)
}
func fixture(count int) ([]byte, map[int]Expected) {
	raw := []byte(Magic)
	expected := map[int]Expected{}
	for id := 1; id <= count; id++ {
		body := bytes.Repeat([]byte{byte(id)}, 64)
		digest := sha256.Sum256(body)
		sha := hex.EncodeToString(digest[:])
		expected[id] = Expected{int64(len(body)), sha}
		raw = append(raw, meta(Begin, map[string]any{"delivery_id": id, "size_bytes": len(body), "sha256": sha})...)
		raw = append(raw, frame(Data, body)...)
		raw = append(raw, meta(BodyEnd, map[string]any{"delivery_id": id})...)
		raw = append(raw, meta(End, map[string]any{"delivery_id": id})...)
	}
	raw = append(raw, meta(Finished, map[string]any{"count": count})...)
	return raw, expected
}
func TestTruncationInsideNineteenthObjectRetainsFirstEighteen(t *testing.T) {
	raw, expected := fixture(32)
	nineteenth := frame(Data, bytes.Repeat([]byte{19}, 64))
	cut := bytes.Index(raw, nineteenth) + 5 + 17
	if cut < 22 {
		t.Fatal("missing nineteenth fixture body")
	}
	r := &receiver{buffers: map[int]*bytes.Buffer{}}
	if err := Decode(bytes.NewReader(raw[:cut]), expected, r); err == nil {
		t.Fatal("truncated stream accepted")
	}
	if len(r.complete) != 18 || !r.aborted {
		t.Fatalf("completions=%v aborted=%v", r.complete, r.aborted)
	}
}
func TestCompleteBatchAndMalformedBoundaries(t *testing.T) {
	raw, expected := fixture(2)
	r := &receiver{buffers: map[int]*bytes.Buffer{}}
	if err := Decode(bytes.NewReader(raw), expected, r); err != nil || len(r.complete) != 2 {
		t.Fatalf("err=%v completed=%v", err, r.complete)
	}
	cases := map[string][]byte{
		"magic":      append([]byte("NOPEBAT1"), raw[len(Magic):]...),
		"oversized":  append([]byte(Magic), []byte{Data, 255, 255, 255, 255}...),
		"unknown":    append([]byte(Magic), meta(99, map[string]any{"delivery_id": 1})...),
		"extra":      append(append([]byte(nil), raw...), 0),
		"foreign":    append([]byte(Magic), meta(Begin, map[string]any{"delivery_id": 3, "size_bytes": 64, "sha256": expected[1].SHA256})...),
		"unverified": append([]byte(Magic), meta(End, map[string]any{"delivery_id": 1})...),
		"incomplete": append([]byte(Magic), meta(Finished, map[string]any{"count": 2})...),
	}
	corrupted := append([]byte(nil), raw...)
	where := bytes.Index(corrupted, bytes.Repeat([]byte{1}, 64))
	corrupted[where] = 9
	cases["checksum"] = corrupted
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			r := &receiver{buffers: map[int]*bytes.Buffer{}}
			if err := Decode(bytes.NewReader(body), expected, r); err == nil || !r.aborted {
				t.Fatal("invalid batch accepted")
			}
		})
	}
}

func TestRefusedPartialObjectDoesNotBlockLaterVerifiedCompletion(t *testing.T) {
	full, expected := fixture(2)
	second := meta(Begin, map[string]any{"delivery_id": 2, "size_bytes": 64, "sha256": expected[2].SHA256})
	suffix := full[bytes.Index(full, second):]
	raw := append([]byte(Magic), meta(Begin, map[string]any{"delivery_id": 1, "size_bytes": 64, "sha256": expected[1].SHA256})...)
	raw = append(raw, frame(Data, bytes.Repeat([]byte{1}, 17))...)
	partial := append([]byte(nil), raw...)
	raw = append(raw, meta(Refused, map[string]any{"delivery_id": 1, "reason_code": "export_object_storage_unavailable"})...)
	raw = append(raw, suffix...)
	r := &receiver{buffers: map[int]*bytes.Buffer{}}
	if err := Decode(bytes.NewReader(raw), expected, r); err != nil {
		t.Fatal(err)
	}
	if len(r.complete) != 1 || r.complete[0] != 2 || len(r.refused) != 1 || r.refused[0] != 1 || r.aborted {
		t.Fatalf("outcomes: %+v", r)
	}
	foreign := append(partial, meta(Refused, map[string]any{"delivery_id": 2, "reason_code": "export_object_storage_unavailable"})...)
	if err := Decode(bytes.NewReader(foreign), expected, &receiver{buffers: map[int]*bytes.Buffer{}}); err == nil {
		t.Fatal("refusal interrupted another object's body")
	}
}
