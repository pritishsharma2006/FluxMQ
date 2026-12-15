package broker

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
)

const (
	metadataVersion = 1
	metadataFile    = "metadata.json"
	maxMetadataSize = 1024
	// MaxPartitions bounds the number of eagerly opened partitions per topic.
	MaxPartitions = 64
)

// Lowercase ASCII gives Linux and Windows the same namespace. No extensions,
// separators, trailing dots, whitespace or Windows device names are allowed.
var (
	topicName   = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
	deviceName  = regexp.MustCompile(`^(con|prn|aux|nul|com[0-9]|lpt[0-9])$`)
	stagingName = regexp.MustCompile(`^\.creating-[0-9]+$`)
)

// Topic is a snapshot of versioned metadata, safe for callers to modify.
type Topic struct {
	Version        int    `json:"version"`
	Name           string `json:"name"`
	PartitionCount int    `json:"partition_count"`
}

func validateName(name string) error {
	if !topicName.MatchString(name) || deviceName.MatchString(name) {
		return fmt.Errorf("%w: %q", ErrInvalidName, name)
	}
	return nil
}

func (t Topic) validate() error {
	if t.Version != metadataVersion {
		return fmt.Errorf("unsupported topic metadata version %d", t.Version)
	}
	if err := validateName(t.Name); err != nil {
		return err
	}
	if t.PartitionCount < 1 || t.PartitionCount > MaxPartitions {
		return fmt.Errorf("%w: expected 1..%d, got %d", ErrInvalidCount, MaxPartitions, t.PartitionCount)
	}
	return nil
}

func partitionDir(id int) string { return fmt.Sprintf("partition-%06d", id) }

func writeMetadata(dir string, t Topic) error {
	f, err := os.OpenFile(filepath.Join(dir, metadataFile), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err = json.NewEncoder(f).Encode(t); err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

// The standard struct decoder accepts duplicate and case-insensitive keys.
// Require each exact field once, in any order, and a single JSON object.
func readMetadata(path string) (Topic, error) {
	var t Topic
	f, err := os.Open(path)
	if err != nil {
		return t, err
	}
	data, err := io.ReadAll(io.LimitReader(f, maxMetadataSize+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return t, err
	}
	if len(data) > maxMetadataSize {
		return t, errors.New("topic metadata too large")
	}
	d := json.NewDecoder(bytes.NewReader(data))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return t, errors.New("expected topic metadata object")
	}
	fields := map[string]any{"version": &t.Version, "name": &t.Name, "partition_count": &t.PartitionCount}
	for d.More() {
		tok, err := d.Token()
		if err != nil {
			return t, err
		}
		key, _ := tok.(string)
		dst, ok := fields[key]
		if !ok {
			return t, fmt.Errorf("unexpected or duplicate metadata field %q", key)
		}
		delete(fields, key)
		if err := d.Decode(dst); err != nil {
			return t, err
		}
	}
	if tok, err := d.Token(); err != nil || tok != json.Delim('}') || len(fields) != 0 {
		return t, errors.New("incomplete topic metadata")
	}
	if _, err := d.Token(); err != io.EOF {
		return t, errors.New("trailing topic metadata")
	}
	return t, t.validate()
}

// Validate exact directory spelling even on case-insensitive filesystems.
// OpenPartition initializes an empty directory, so require the first log
// before delegating validation and recovery of the remaining files to storage.
func inspectTopic(dir, name string) (Topic, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return Topic{}, err
	}
	if len(entries) == 0 || entries[0].Name() != metadataFile || !entries[0].Type().IsRegular() {
		return Topic{}, errors.New("missing regular metadata.json or unexpected entry")
	}
	t, err := readMetadata(filepath.Join(dir, metadataFile))
	if err != nil {
		return Topic{}, err
	}
	if t.Name != name || len(entries)-1 != t.PartitionCount {
		return Topic{}, errors.New("metadata disagrees with topic directory")
	}
	for id, e := range entries[1:] {
		if !e.IsDir() || e.Name() != partitionDir(id) {
			return Topic{}, fmt.Errorf("expected directory %s, got %q", partitionDir(id), e.Name())
		}
		path := filepath.Join(dir, e.Name(), "00000000000000000000.log")
		info, err := os.Lstat(path)
		if err != nil {
			return Topic{}, err
		}
		if !info.Mode().IsRegular() {
			return Topic{}, fmt.Errorf("expected regular log %s", path)
		}
	}
	return t, nil
}
