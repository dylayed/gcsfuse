// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package fs_test

import (
	"os"
	"strings"
	"syscall"
	"testing"

	"github.com/googlecloudplatform/gcsfuse/v3/cfg"
	"github.com/googlecloudplatform/gcsfuse/v3/internal/fs"
	"github.com/googlecloudplatform/gcsfuse/v3/internal/storage/fake"
	"github.com/googlecloudplatform/gcsfuse/v3/internal/storage/gcs"
	"github.com/googlecloudplatform/gcsfuse/v3/internal/storage/storageutil"
	"github.com/googlecloudplatform/gcsfuse/v3/metrics"
	"github.com/googlecloudplatform/gcsfuse/v3/tracing"
	"github.com/jacobsa/fuse/fuseops"
	"github.com/jacobsa/fuse/fuseutil"
	"github.com/jacobsa/timeutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/context"
)

// newQuotaFS builds a filesystem backed by a single fake bucket with quota
// configured by the caller, reusing the shared fakeBucketManager (the same
// helper the rest of the fs tests use). newQuotaFSWithOnlyDir scopes the bucket
// to an --only-dir prefix, exercising the cold-start scan over a prefix.
func newQuotaFS(t *testing.T, bucket gcs.Bucket, configure func(*cfg.Config)) fuseutil.FileSystem {
	t.Helper()
	return newQuotaFSWithOnlyDir(t, bucket, "", configure)
}

func newQuotaFSWithOnlyDir(t *testing.T, bucket gcs.Bucket, onlyDir string, configure func(*cfg.Config)) fuseutil.FileSystem {
	t.Helper()

	config := &cfg.Config{
		EnableNewReader: true,
		FileCache: cfg.FileCacheConfig{
			MaxSizeMb: -1,
		},
		MetadataCache: cfg.MetadataCacheConfig{
			MetadataPrefetchMaxWorkers: 1,
			StatCacheMaxSizeMb:         33,
			TypeCacheMaxSizeMb:         4,
		},
		Read: cfg.ReadConfig{
			GlobalMaxBlocks: 1,
		},
		Write: cfg.WriteConfig{
			GlobalMaxBlocks: 1,
		},
	}
	configure(config)

	rawFS, err := fs.NewFileSystem(context.Background(), &fs.ServerConfig{
		CacheClock: timeutil.RealClock(),
		BucketManager: &fakeBucketManager{
			buckets:                  map[string]gcs.Bucket{bucket.Name(): bucket},
			appendThreshold:          0,
			chunkTransferTimeoutSecs: 10,
			tmpObjectPrefix:          ".gcsfuse_tmp/",
			onlyDir:                  onlyDir,
		},
		BucketName:   bucket.Name(),
		NewConfig:    config,
		MetricHandle: metrics.NewNoopMetrics(),
		TraceHandle:  tracing.NewNoopTracer(),
		Uid:          uint32(os.Getuid()),
		Gid:          uint32(os.Getgid()),
		FilePerms:    0644,
		DirPerms:     0755,
	})
	require.NoError(t, err)
	return rawFS
}

func TestLogicalQuotaOnlyDirScopesColdStartScan(t *testing.T) {
	ctx := context.Background()
	bucket := fake.NewFakeBucket(timeutil.RealClock(), "bucket", gcs.BucketType{})
	_, err := storageutil.CreateObject(ctx, bucket, "quota-prefix/existing", make([]byte, 4<<20))
	require.NoError(t, err)
	_, err = storageutil.CreateObject(ctx, bucket, "outside-prefix/ignored", make([]byte, 4<<20))
	require.NoError(t, err)

	fs := newQuotaFSWithOnlyDir(t, bucket, "quota-prefix", func(config *cfg.Config) {
		config.FileSystem.ExperimentalMaxSizeMb = 5
	})

	stat := &fuseops.StatFSOp{}
	require.NoError(t, fs.StatFS(ctx, stat))
	assert.Equal(t, uint64(40), stat.Blocks)
	assert.Equal(t, uint64(8), stat.BlocksFree)

	create := &fuseops.CreateFileOp{
		Parent:    fuseops.RootInodeID,
		Name:      "new",
		OpenFlags: syscall.O_WRONLY,
	}
	require.NoError(t, fs.CreateFile(ctx, create))
	require.NoError(t, fs.WriteFile(ctx, &fuseops.WriteFileOp{
		Inode:  create.Entry.Child,
		Handle: create.Handle,
		Data:   make([]byte, 1<<20),
	}))
	require.NoError(t, fs.StatFS(ctx, stat))
	assert.Equal(t, uint64(0), stat.BlocksFree)
}

func TestLogicalQuotaSizeLimit(t *testing.T) {
	ctx := context.Background()
	bucket := fake.NewFakeBucket(timeutil.RealClock(), "bucket", gcs.BucketType{})
	_, err := storageutil.CreateObject(ctx, bucket, "existing", make([]byte, 4<<20))
	require.NoError(t, err)
	fs := newQuotaFS(t, bucket, func(config *cfg.Config) {
		config.FileSystem.ExperimentalMaxSizeMb = 5
	})

	stat := &fuseops.StatFSOp{}
	require.NoError(t, fs.StatFS(ctx, stat))
	assert.Equal(t, uint64(40), stat.Blocks)
	assert.Equal(t, uint64(8), stat.BlocksFree)

	create := &fuseops.CreateFileOp{
		Parent:    fuseops.RootInodeID,
		Name:      "new",
		OpenFlags: syscall.O_WRONLY,
	}
	require.NoError(t, fs.CreateFile(ctx, create))

	err = fs.WriteFile(ctx, &fuseops.WriteFileOp{
		Inode:  create.Entry.Child,
		Handle: create.Handle,
		Data:   make([]byte, 2<<20),
	})
	assert.ErrorIs(t, err, syscall.ENOSPC)

	require.NoError(t, fs.WriteFile(ctx, &fuseops.WriteFileOp{
		Inode:  create.Entry.Child,
		Handle: create.Handle,
		Data:   make([]byte, 1<<20),
	}))
	require.NoError(t, fs.StatFS(ctx, stat))
	assert.Equal(t, uint64(0), stat.BlocksFree)

	require.NoError(t, fs.Unlink(ctx, &fuseops.UnlinkOp{
		Parent: fuseops.RootInodeID,
		Name:   "new",
	}))
	require.NoError(t, fs.StatFS(ctx, stat))
	assert.Equal(t, uint64(8), stat.BlocksFree)
}

func TestLogicalQuotaInitialOverLimitAllowsDeleteRecovery(t *testing.T) {
	ctx := context.Background()
	bucket := fake.NewFakeBucket(timeutil.RealClock(), "bucket", gcs.BucketType{})
	_, err := storageutil.CreateObject(ctx, bucket, "too-large", make([]byte, 6<<20))
	require.NoError(t, err)
	fs := newQuotaFS(t, bucket, func(config *cfg.Config) {
		config.FileSystem.ExperimentalMaxSizeMb = 5
	})

	stat := &fuseops.StatFSOp{}
	require.NoError(t, fs.StatFS(ctx, stat))
	assert.Equal(t, uint64(0), stat.BlocksFree)

	create := &fuseops.CreateFileOp{
		Parent:    fuseops.RootInodeID,
		Name:      "new",
		OpenFlags: syscall.O_WRONLY,
	}
	require.NoError(t, fs.CreateFile(ctx, create))
	err = fs.WriteFile(ctx, &fuseops.WriteFileOp{
		Inode:  create.Entry.Child,
		Handle: create.Handle,
		Data:   []byte("x"),
	})
	assert.ErrorIs(t, err, syscall.ENOSPC)

	require.NoError(t, fs.Unlink(ctx, &fuseops.UnlinkOp{
		Parent: fuseops.RootInodeID,
		Name:   "too-large",
	}))
	require.NoError(t, fs.StatFS(ctx, stat))
	assert.Equal(t, uint64(40), stat.BlocksFree)
}

func TestLogicalQuotaRenameOverExistingReleasesDestination(t *testing.T) {
	ctx := context.Background()
	bucket := fake.NewFakeBucket(timeutil.RealClock(), "bucket", gcs.BucketType{})
	_, err := storageutil.CreateObject(ctx, bucket, "src", make([]byte, 1<<20))
	require.NoError(t, err)
	_, err = storageutil.CreateObject(ctx, bucket, "dst", make([]byte, 4<<20))
	require.NoError(t, err)
	fs := newQuotaFS(t, bucket, func(config *cfg.Config) {
		config.FileSystem.ExperimentalMaxSizeMb = 5
	})

	stat := &fuseops.StatFSOp{}
	require.NoError(t, fs.StatFS(ctx, stat))
	assert.Equal(t, uint64(0), stat.BlocksFree)

	require.NoError(t, fs.Rename(ctx, &fuseops.RenameOp{
		OldParent: fuseops.RootInodeID,
		OldName:   "src",
		NewParent: fuseops.RootInodeID,
		NewName:   "dst",
	}))
	require.NoError(t, fs.StatFS(ctx, stat))
	assert.Equal(t, uint64(32), stat.BlocksFree)
}

func TestLogicalQuotaFileLimit(t *testing.T) {
	ctx := context.Background()
	bucket := fake.NewFakeBucket(timeutil.RealClock(), "bucket", gcs.BucketType{})
	_, err := storageutil.CreateObject(ctx, bucket, "existing", []byte("data"))
	require.NoError(t, err)
	fs := newQuotaFS(t, bucket, func(config *cfg.Config) {
		config.FileSystem.ExperimentalMaxFileCount = 2
	})

	first := &fuseops.CreateFileOp{
		Parent:    fuseops.RootInodeID,
		Name:      "first",
		OpenFlags: syscall.O_WRONLY,
	}
	require.NoError(t, fs.CreateFile(ctx, first))

	err = fs.CreateFile(ctx, &fuseops.CreateFileOp{
		Parent:    fuseops.RootInodeID,
		Name:      "second",
		OpenFlags: syscall.O_WRONLY,
	})
	assert.ErrorIs(t, err, syscall.ENOSPC)

	require.NoError(t, fs.Unlink(ctx, &fuseops.UnlinkOp{
		Parent: fuseops.RootInodeID,
		Name:   "first",
	}))
	require.NoError(t, fs.CreateFile(ctx, &fuseops.CreateFileOp{
		Parent:    fuseops.RootInodeID,
		Name:      "third",
		OpenFlags: syscall.O_WRONLY,
	}))
}

// TestLogicalQuotaSymlinkCreationAndRename exercises the standard-symlink quota
// path: creating a symlink charges one file slot and len(target) bytes, a
// rename moves the accounting (totals unchanged), and a symlink whose target
// exceeds the size limit is rejected before it reaches GCS.
func TestLogicalQuotaSymlinkCreationAndRename(t *testing.T) {
	ctx := context.Background()
	bucket := fake.NewFakeBucket(timeutil.RealClock(), "bucket", gcs.BucketType{})
	fs := newQuotaFS(t, bucket, func(config *cfg.Config) {
		config.EnableStandardSymlinks = true
		config.FileSystem.ExperimentalMaxSizeMb = 1
		config.FileSystem.ExperimentalMaxFileCount = 2
	})

	require.NoError(t, fs.CreateSymlink(ctx, &fuseops.CreateSymlinkOp{
		Parent: fuseops.RootInodeID,
		Name:   "link",
		Target: strings.Repeat("x", 512),
	}))

	stat := &fuseops.StatFSOp{}
	require.NoError(t, fs.StatFS(ctx, stat))
	assert.Equal(t, uint64(8), stat.Blocks) // 1 MiB / 128 KiB
	assert.Equal(t, uint64(7), stat.BlocksFree)
	assert.Equal(t, uint64(1), stat.InodesFree) // 2 max - 1 symlink

	// Rename moves the entry; totals are unchanged.
	require.NoError(t, fs.Rename(ctx, &fuseops.RenameOp{
		OldParent: fuseops.RootInodeID,
		OldName:   "link",
		NewParent: fuseops.RootInodeID,
		NewName:   "link2",
	}))
	require.NoError(t, fs.StatFS(ctx, stat))
	assert.Equal(t, uint64(7), stat.BlocksFree)
	assert.Equal(t, uint64(1), stat.InodesFree)

	// A target larger than the whole size limit is rejected at reservation time.
	err := fs.CreateSymlink(ctx, &fuseops.CreateSymlinkOp{
		Parent: fuseops.RootInodeID,
		Name:   "too-big",
		Target: strings.Repeat("y", 2<<20),
	})
	assert.ErrorIs(t, err, syscall.ENOSPC)

	// The failed reservation rolled back its file slot; one slot is still free.
	require.NoError(t, fs.StatFS(ctx, stat))
	assert.Equal(t, uint64(1), stat.InodesFree)
}
