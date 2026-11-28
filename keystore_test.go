// Copyright 2023 - MinIO, Inc. All rights reserved.
// Use of this source code is governed by the AGPLv3
// license that can be found in the LICENSE file.

package kes

import (
	"context"
	"crypto/rand"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/minio/kes/internal/crypto"
	"github.com/minio/kms-go/kes"
)

func newTestKeyCache(store KeyStore) *keyCache {
	return &keyCache{
		store: store,
		stop:  func() {},
	}
}

func newTestKey(t *testing.T) crypto.KeyVersion {
	t.Helper()

	key, err := crypto.GenerateSecretKey(crypto.AES256, rand.Reader)
	if err != nil {
		t.Fatalf("Failed to generate secret key: %v", err)
	}
	hmacKey, err := crypto.GenerateHMACKey(crypto.SHA256, rand.Reader)
	if err != nil {
		t.Fatalf("Failed to generate HMAC key: %v", err)
	}
	return crypto.KeyVersion{Key: key, HMACKey: hmacKey}
}

// TestKeyCacheConcurrentDeleteGet verifies that once Delete
// reports success, no concurrent or subsequent Get returns the
// deleted key.
func TestKeyCacheConcurrentDeleteGet(t *testing.T) {
	ctx := context.Background()
	c := newTestKeyCache(delayedStore{KeyStore: &MemKeyStore{}, delay: time.Millisecond})
	defer c.Close()

	const name = "my-key"
	key := newTestKey(t)

	for i := 0; i < 50; i++ {
		if err := c.Create(ctx, name, key); err != nil {
			t.Fatalf("Iteration %d: failed to create key: %v", i, err)
		}

		// The cache is empty. The readers miss the cache and fetch
		// the key from the key store while Delete runs concurrently.
		var wg sync.WaitGroup
		for j := 0; j < 8; j++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				// A Get may observe the key or ErrKeyNotFound,
				// but never another error.
				if _, err := c.Get(ctx, name); err != nil && !errors.Is(err, kes.ErrKeyNotFound) {
					t.Errorf("Get failed with: %v", err)
				}
			}()
		}

		runtime.Gosched() // let the readers run into the delete
		if err := c.Delete(ctx, name); err != nil {
			t.Fatalf("Iteration %d: failed to delete key: %v", i, err)
		}
		wg.Wait()

		// Once Delete succeeded, the key must be gone - from the
		// key store and from the cache.
		if _, err := c.Get(ctx, name); !errors.Is(err, kes.ErrKeyNotFound) {
			t.Fatalf("Iteration %d: Get after Delete returned %v, expected ErrKeyNotFound", i, err)
		}
	}
}

// TestKeyCacheDeleteNotFoundPurgesCache verifies that Delete
// removes a stale cached copy even if the key store reports
// kes.ErrKeyNotFound.
func TestKeyCacheDeleteNotFoundPurgesCache(t *testing.T) {
	ctx := context.Background()
	store := &MemKeyStore{}
	c := newTestKeyCache(store)
	defer c.Close()

	const name = "my-key"
	if err := c.Create(ctx, name, newTestKey(t)); err != nil {
		t.Fatalf("Failed to create key: %v", err)
	}
	if _, err := c.Get(ctx, name); err != nil { // populate the cache
		t.Fatalf("Failed to get key: %v", err)
	}

	// Delete the key directly at the key store, e.g. by another
	// KES instance. The cached copy is now stale.
	if err := store.Delete(ctx, name); err != nil {
		t.Fatalf("Failed to delete key from store: %v", err)
	}

	if err := c.Delete(ctx, name); !errors.Is(err, kes.ErrKeyNotFound) {
		t.Fatalf("Delete returned %v, expected ErrKeyNotFound", err)
	}
	if _, ok := c.cache.Get(name); ok {
		t.Fatal("Stale cache entry not removed after Delete returned ErrKeyNotFound")
	}
	if _, err := c.Get(ctx, name); !errors.Is(err, kes.ErrKeyNotFound) {
		t.Fatalf("Get after Delete returned %v, expected ErrKeyNotFound", err)
	}
}

// TestKeyCacheDeleteFailureKeepsKey verifies that a failed backend
// delete, e.g. because the key store is not reachable, does not
// purge the cached copy. The key remains available.
func TestKeyCacheDeleteFailureKeepsKey(t *testing.T) {
	ctx := context.Background()
	c := newTestKeyCache(failDeleteStore{KeyStore: &MemKeyStore{}})
	defer c.Close()

	const name = "my-key"
	key := newTestKey(t)
	if err := c.Create(ctx, name, key); err != nil {
		t.Fatalf("Failed to create key: %v", err)
	}
	if _, err := c.Get(ctx, name); err != nil { // populate the cache
		t.Fatalf("Failed to get key: %v", err)
	}

	if err := c.Delete(ctx, name); err == nil {
		t.Fatal("Delete should have failed")
	}
	if _, err := c.Get(ctx, name); err != nil {
		t.Fatalf("Get after failed Delete returned %v, expected the key", err)
	}
}

// failDeleteStore is a KeyStore that fails any Delete operation.
type failDeleteStore struct {
	KeyStore
	err error
}

func (s failDeleteStore) Delete(context.Context, string) error {
	if s.err != nil {
		return s.err
	}
	return errors.New("keystore is offline")
}

// delayedStore is a KeyStore that delays Get operations. It
// widens the window in which a concurrent Delete can interleave
// with a Get fetching a key from the key store.
type delayedStore struct {
	KeyStore
	delay time.Duration
}

func (s delayedStore) Get(ctx context.Context, name string) ([]byte, error) {
	time.Sleep(s.delay)
	return s.KeyStore.Get(ctx, name)
}
