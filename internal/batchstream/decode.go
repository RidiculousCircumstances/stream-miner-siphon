// Package batchstream decodes bounded Export bodies and verified completions.
package batchstream

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
)

const (
	Version           = 2
	Magic             = "SMEXBAT2"
	MediaType         = "application/vnd.stream-miner.export-batch-v2"
	MaxItems          = 32
	MaxBytes    int64 = 32 * 1024 * 1024
	MaxMetadata       = 16 * 1024
	MaxData           = 256 * 1024
	Begin       byte  = 1
	Data        byte  = 2
	End         byte  = 3
	Refused     byte  = 4
	Finished    byte  = 5
	BodyEnd     byte  = 6
)

type Expected struct {
	Size   int64
	SHA256 string
}
type Receiver interface {
	Open(int) (io.Writer, error)
	Complete(int) error
	Refuse(int, string) error
	Abort(error)
}
type metadata struct {
	DeliveryID int    `json:"delivery_id"`
	SizeBytes  int64  `json:"size_bytes"`
	SHA256     string `json:"sha256"`
	ReasonCode string `json:"reason_code"`
	Count      int    `json:"count"`
}
type object struct {
	writer             io.Writer
	digest             hash.Hash
	size               int64
	bodyDone, terminal bool
}

// Decode releases an object only after its matching verified End. Earlier
// completions retain their outcomes if a later body is truncated.
func Decode(input io.Reader, expected map[int]Expected, receiver Receiver) (err error) {
	defer func() {
		if err != nil {
			receiver.Abort(err)
		}
	}()
	if len(expected) == 0 || len(expected) > MaxItems {
		return fmt.Errorf("invalid expected batch count")
	}
	var total int64
	for id, item := range expected {
		if len(item.SHA256) != sha256.Size*2 {
			return fmt.Errorf("invalid expected batch checksum length")
		}
		digest, e := hex.DecodeString(item.SHA256)
		if id <= 0 || item.Size < 0 || item.Size > MaxBytes || e != nil || len(digest) != sha256.Size {
			return fmt.Errorf("invalid expected batch object")
		}
		total += item.Size
		if total > MaxBytes {
			return fmt.Errorf("batch byte budget exceeded")
		}
	}
	magic := make([]byte, len(Magic))
	if _, err = io.ReadFull(input, magic); err != nil {
		return err
	}
	if string(magic) != Magic {
		return fmt.Errorf("unsupported batch protocol")
	}
	objects := make(map[int]*object, len(expected))
	current := 0
	var header [5]byte
	buffer := make([]byte, MaxData)
	for {
		if _, err = io.ReadFull(input, header[:]); err != nil {
			return err
		}
		kind, length := header[0], uint64(binary.BigEndian.Uint32(header[1:]))
		if kind == Data {
			item := objects[current]
			if current == 0 || item == nil || length == 0 || length > MaxData || int64(length) > expected[current].Size-item.size {
				return fmt.Errorf("invalid batch data frame")
			}
			data := buffer[:int(length)]
			if _, err = io.ReadFull(input, data); err != nil {
				return err
			}
			if _, err = item.digest.Write(data); err != nil {
				return err
			}
			n, e := item.writer.Write(data)
			if e != nil {
				return e
			}
			if n != len(data) {
				return io.ErrShortWrite
			}
			item.size += int64(n)
			continue
		}
		if length == 0 || length > MaxMetadata {
			return fmt.Errorf("invalid batch metadata length")
		}
		raw := buffer[:int(length)]
		if _, err = io.ReadFull(input, raw); err != nil {
			return err
		}
		var meta metadata
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if err = decoder.Decode(&meta); err != nil {
			return err
		}
		var trailing any
		if e := decoder.Decode(&trailing); e != io.EOF {
			return fmt.Errorf("trailing batch metadata")
		}
		want, known := expected[meta.DeliveryID]
		item := objects[meta.DeliveryID]
		switch kind {
		case Begin:
			if current != 0 || !known || item != nil || meta.SizeBytes != want.Size || meta.SHA256 != want.SHA256 {
				return fmt.Errorf("unexpected batch object")
			}
			writer, e := receiver.Open(meta.DeliveryID)
			if e != nil {
				return e
			}
			objects[meta.DeliveryID] = &object{writer: writer, digest: sha256.New()}
			current = meta.DeliveryID
		case BodyEnd:
			if current != meta.DeliveryID || item == nil || item.size != want.Size || hex.EncodeToString(item.digest.Sum(nil)) != want.SHA256 {
				return fmt.Errorf("batch body integrity failure")
			}
			item.bodyDone = true
			current = 0
		case End:
			if current != 0 || item == nil || !item.bodyDone || item.terminal {
				return fmt.Errorf("unexpected batch completion")
			}
			if err = receiver.Complete(meta.DeliveryID); err != nil {
				return err
			}
			item.terminal = true
		case Refused:
			if !known || meta.ReasonCode == "" || (current != 0 && current != meta.DeliveryID) ||
				(item != nil && (item.terminal || (!item.bodyDone && current != meta.DeliveryID))) {
				return fmt.Errorf("unexpected batch refusal")
			}
			// A terminal refusal may close the current incomplete body. It never
			// promotes those bytes to verified completion or sink acceptance.
			if current == meta.DeliveryID {
				current = 0
			}
			if err = receiver.Refuse(meta.DeliveryID, meta.ReasonCode); err != nil {
				return err
			}
			if item == nil {
				item = &object{}
				objects[meta.DeliveryID] = item
			}
			item.terminal = true
		case Finished:
			if current != 0 || meta.Count != len(expected) || len(objects) != len(expected) {
				return fmt.Errorf("incomplete batch manifest")
			}
			for _, o := range objects {
				if !o.terminal {
					return fmt.Errorf("batch omitted terminal outcome")
				}
			}
			var extra [1]byte
			n, e := input.Read(extra[:])
			if n != 0 || e != io.EOF {
				return fmt.Errorf("trailing batch data")
			}
			return nil
		default:
			return fmt.Errorf("unknown batch frame kind")
		}
	}
}
