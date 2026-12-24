package integration

// The integrations control keeps: integrations.json in the store's own
// folder of control's data folder, written whole by rename, as tools.json
// is. The command opens that folder once, as an os.Root, and hands it to
// Open; the store opens no path of its own, so every file it touches is in
// that folder (the stores of cmd/agentbus/layers_test.go). Each add and
// remove is recorded by the API (integration.added, integration.removed)
// before it answers.

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"sort"
	"sync"
)

// FileName is the file in the store's folder that holds the integrations.
const FileName = "integrations.json"

// fileMode is the file's mode, and its temp's: the person's alone, as
// os.CreateTemp made it before the store had a folder of its own.
const fileMode = 0o600

// MaxIntegrations bounds how many are kept.
const MaxIntegrations = 50

// Errors.
var (
	ErrExists   = errors.New("integration: one of that name is kept already")
	ErrNotFound = errors.New("integration: no such integration")
	ErrFull     = errors.New("integration: too many integrations")
	ErrUnread   = errors.New("integration: " + FileName + " cannot be read")
	ErrUnsaved  = errors.New("integration: the integrations could not be saved")
)

// Store keeps the integrations. A nil root keeps them in memory, for tests.
type Store struct {
	root *os.Root
	mu   sync.Mutex
	list []Record // by name
}

type file struct {
	Integrations []Record `json:"integrations"`
}

// Open reads the store in root, the store's folder, which the command
// opened; a missing file is none kept, and a damaged one is ErrUnread. The
// store keeps root and never closes it: the service uses it while it runs.
func Open(root *os.Root) (*Store, error) {
	s := &Store{root: root}
	if root == nil {
		return s, nil
	}
	b, err := root.ReadFile(FileName)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return s, nil
	case err != nil:
		return nil, ErrUnread
	}
	var f file
	if json.Unmarshal(b, &f) != nil {
		return nil, ErrUnread
	}
	s.list = f.Integrations
	sort.Slice(s.list, func(i, j int) bool { return s.list[i].Name < s.list[j].Name })
	return s, nil
}

// List is every integration, by name.
func (s *Store) List() []Record {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Record(nil), s.list...)
}

// Get is the integration named name.
func (s *Store) Get(name string) (Record, bool) {
	if s == nil {
		return Record{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.list {
		if r.Name == name {
			return r, true
		}
	}
	return Record{}, false
}

// Add keeps r, then runs done with the store still held and the list as it
// is now, so a change and what follows it (its event, the tools served) are
// one step. A done that fails undoes the add. done must not call the store.
func (s *Store) Add(r Record, done func([]Record) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, x := range s.list {
		if x.Name == r.Name {
			return ErrExists
		}
	}
	if len(s.list) >= MaxIntegrations {
		return ErrFull
	}
	old := s.list
	next := append(append([]Record(nil), old...), r)
	sort.Slice(next, func(i, j int) bool { return next[i].Name < next[j].Name })
	if err := s.save(next); err != nil {
		return err
	}
	s.list = next
	if done != nil {
		if err := done(append([]Record(nil), s.list...)); err != nil {
			if s.save(old) == nil {
				s.list = old
			}
			return err
		}
	}
	return nil
}

// Remove forgets the integration named name, then runs done as Add does.
func (s *Store) Remove(name string, done func([]Record) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.list
	var next []Record
	for _, x := range old {
		if x.Name != name {
			next = append(next, x)
		}
	}
	if len(next) == len(old) {
		return ErrNotFound
	}
	if err := s.save(next); err != nil {
		return err
	}
	s.list = next
	if done != nil {
		if err := done(append([]Record(nil), s.list...)); err != nil {
			if s.save(old) == nil {
				s.list = old
			}
			return err
		}
	}
	return nil
}

// Bind binds the integration named name to version of its secret
// (Record.SecretVersion), as a person sets the secret again while it is
// kept: its destination is the same. None of that name is no error, nor is
// one that takes no secret, which is left as it is.
func (s *Store) Bind(name, version string) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	next := append([]Record(nil), s.list...)
	found := false
	for i := range next {
		if next[i].Name == name && next[i].Secret != "" {
			next[i].SecretVersion, found = version, true
		}
	}
	if !found {
		return nil
	}
	if err := s.save(next); err != nil {
		return err
	}
	s.list = next
	return nil
}

// save writes list whole, by rename, in the store's folder.
func (s *Store) save(list []Record) error {
	if s.root == nil {
		return nil
	}
	if list == nil {
		list = []Record{}
	}
	b, err := json.MarshalIndent(file{Integrations: list}, "", "  ")
	if err != nil {
		return ErrUnsaved
	}
	tmp, name, err := s.temp()
	if err != nil {
		return ErrUnsaved
	}
	_, werr := tmp.Write(b)
	cerr := tmp.Close()
	if werr != nil || cerr != nil || s.root.Rename(name, FileName) != nil {
		_ = s.root.Remove(name)
		return ErrUnsaved
	}
	return nil
}

// temp makes a new file for save in the store's folder, named as
// os.CreateTemp names one (".integrations-" and random digits) and made
// only if no file has that name, which os.Root has no call for.
func (s *Store) temp() (*os.File, string, error) {
	for range 10000 {
		var r [8]byte
		_, _ = rand.Read(r[:])
		name := ".integrations-" + hex.EncodeToString(r[:])
		f, err := s.root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, fileMode)
		if errors.Is(err, fs.ErrExist) {
			continue
		}
		return f, name, err
	}
	return nil, "", fs.ErrExist
}
