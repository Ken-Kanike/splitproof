package node

import (
	"github.com/Ken-Kanike/splitproof/internal/metrics"
	"github.com/Ken-Kanike/splitproof/internal/wal"
)

// disk counts how often the node has to wait for its disk.
type disk struct {
	wal.FS
	syncs metrics.Counter
}

func (d *disk) Create(name string) (wal.File, error) { return d.counted(d.FS.Create(name)) }

func (d *disk) OpenAppend(name string, size int64) (wal.File, error) {
	return d.counted(d.FS.OpenAppend(name, size))
}

func (d *disk) SyncDir() error {
	d.syncs.Inc()
	return d.FS.SyncDir()
}

func (d *disk) counted(f wal.File, err error) (wal.File, error) {
	if err != nil {
		return nil, err
	}
	return &file{File: f, syncs: &d.syncs}, nil
}

type file struct {
	wal.File
	syncs *metrics.Counter
}

func (f *file) Sync() error {
	f.syncs.Inc()
	return f.File.Sync()
}
