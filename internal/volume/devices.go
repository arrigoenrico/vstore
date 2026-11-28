package volume

import "sort"

// Trim discards a range (NBD TRIM / WRITE_ZEROES); it reads back as zeroes.
func (v *Volume) Trim(off, length int64) error { return v.Discard(off, length) }

// Volumes lists volume names.
func (m *Manager) Volumes() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.vols))
	for n := range m.vols {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// LiveVolume is a handle that always resolves to the volume's current
// instance, so exported devices keep working across RestoreFromCloud.
type LiveVolume struct {
	m    *Manager
	name string
}

// LiveTarget is the read-only view of a volume's target virtual disk. It
// deliberately has no WriteAt/Trim, so NBD exports it read-only.
type LiveTarget struct{ l LiveVolume }

func (m *Manager) Live(name string) (LiveVolume, LiveTarget, error) {
	if _, err := m.Volume(name); err != nil {
		return LiveVolume{}, LiveTarget{}, err
	}
	l := LiveVolume{m: m, name: name}
	return l, LiveTarget{l: l}, nil
}

func (l LiveVolume) get() (*Volume, error) { return l.m.Volume(l.name) }

func (l LiveVolume) ReadAt(p []byte, off int64) (int, error) {
	v, err := l.get()
	if err != nil {
		return 0, err
	}
	return v.ReadAt(p, off)
}

func (l LiveVolume) WriteAt(p []byte, off int64) (int, error) {
	v, err := l.get()
	if err != nil {
		return 0, err
	}
	return v.WriteAt(p, off)
}

func (l LiveVolume) Size() int64 {
	v, err := l.get()
	if err != nil {
		return 0
	}
	return v.Size()
}

func (l LiveVolume) Flush() error {
	v, err := l.get()
	if err != nil {
		return err
	}
	return v.Flush()
}

func (l LiveVolume) Trim(off, n int64) error {
	v, err := l.get()
	if err != nil {
		return err
	}
	return v.Trim(off, n)
}

// ReadAt on a LiveTarget reads the target virtual disk (lags the source by
// the async copy; WaitTarget makes it current).
func (t LiveTarget) ReadAt(p []byte, off int64) (int, error) {
	v, err := t.l.get()
	if err != nil {
		return 0, err
	}
	return v.Target().ReadAt(p, off)
}

func (t LiveTarget) Size() int64 {
	v, err := t.l.get()
	if err != nil {
		return 0
	}
	return v.Target().Size()
}
