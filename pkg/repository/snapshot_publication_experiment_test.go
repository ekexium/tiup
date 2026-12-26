package repository

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/pingcap/tiup/pkg/repository/v1manifest"
	"github.com/stretchr/testify/require"
)

// Investigation experiment: the HTTP server always exposes a complete generation.
// Switching both files atomically between client requests requires neither CDN
// staleness nor partial writes to reproduce the production error.
func TestSnapshotPublicationExperiment(t *testing.T) {
	for _, mode := range []string{"stable_old", "switch_after_timestamp", "stable_new"} {
		t.Run(mode, func(t *testing.T) {
			local := v1manifest.NewMockManifests()
			priv := setNewRoot(t, local)
			var timestamps, snapshots [2]string
			for generation := 0; generation < 2; generation++ {
				snap := snapshotManifest()
				snap.Version += uint(generation)
				snapshots[generation] = serialize(t, snap, priv)
				ts := timestampManifest()
				ts.Version += uint(generation)
				ts.Meta[v1manifest.ManifestURLSnapshot] = v1manifest.FileHash{
					Hashes: map[string]string{v1manifest.SHA256: hash(snapshots[generation])},
					Length: uint(len(snapshots[generation])),
				}
				timestamps[generation] = serialize(t, ts, priv)
			}
			var mu sync.Mutex
			current := 0
			if mode == "stable_new" {
				current = 1
			}
			timestampRequests := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Cache-Control", "no-store")
				switch r.URL.Path {
				case v1manifest.ManifestURLTimestamp:
					timestampRequests++
					_, _ = w.Write([]byte(timestamps[current]))
					// Atomic publication of both new files, after choosing the old response.
					if mode == "switch_after_timestamp" {
						current = 1
					}
				case v1manifest.ManifestURLSnapshot:
					_, _ = w.Write([]byte(snapshots[current]))
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			mirror := NewMirror(server.URL, MirrorOptions{})
			require.NoError(t, mirror.Open())
			defer mirror.Close()
			repo := NewV1Repo(mirror, Options{}, local)
			snap, err := repo.updateLocalSnapshot()
			if mode != "switch_after_timestamp" {
				require.NoError(t, err)
				require.Equal(t, uint(42+current), snap.Version)
				return
			}
			require.ErrorContains(t, err, "validation failed for /snapshot.json: sha256 checksum mismatch")
			require.ErrorContains(t, err, "expect: "+hash(snapshots[0])+", got: "+hash(snapshots[1]))
			t.Logf("atomic publication between requests reproduces: %v", err)
			// The server is now entirely stable, but this repository retains old timestamp.
			_, err = repo.updateLocalSnapshot()
			require.ErrorContains(t, err, "sha256 checksum mismatch")
			mu.Lock()
			count := timestampRequests
			mu.Unlock()
			require.Equal(t, 1, count)
			t.Log("plain retry still fails after server stabilizes; timestamp was not re-fetched")
			repo.PurgeTimestamp()
			snap, err = repo.updateLocalSnapshot()
			require.NoError(t, err)
			require.Equal(t, uint(43), snap.Version)
			mu.Lock()
			count = timestampRequests
			mu.Unlock()
			require.Equal(t, 2, count)
			t.Log("refresh timestamp then retry succeeds, with signature and SHA256 checks retained")
		})
	}
}
