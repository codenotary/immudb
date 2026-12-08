/*
Copyright 2026 Codenotary Inc. All rights reserved.

SPDX-License-Identifier: BUSL-1.1
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://mariadb.com/bsl11/

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package store

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/codenotary/immudb/embedded/appendable"
	"github.com/codenotary/immudb/embedded/appendable/mocked"
	"github.com/codenotary/immudb/embedded/digest"
	"github.com/codenotary/immudb/embedded/logger"
	"github.com/stretchr/testify/require"
)

func commitN(t *testing.T, st *ImmuStore, n int) []*TxHeader {
	hdrs := make([]*TxHeader, n)
	for i := 0; i < n; i++ {
		tx, err := st.NewWriteOnlyTx(context.Background())
		require.NoError(t, err)
		require.NoError(t, tx.Set([]byte(fmt.Sprintf("key%d", i)), nil, []byte(fmt.Sprintf("value%d", i))))
		hdrs[i], err = tx.Commit(context.Background())
		require.NoError(t, err)
	}
	return hdrs
}

func TestHashAlgorithmEmptyStoreAlh(t *testing.T) {
	forEachAlgorithm(t, func(t *testing.T, alg digest.Algorithm) {
		st, err := Open(t.TempDir(), DefaultOptions().WithHashAlgorithm(alg))
		require.NoError(t, err)
		defer immustoreClose(t, st)

		require.Equal(t, alg, st.HashAlgorithm())

		_, alh := st.CommittedAlh()
		require.Equal(t, alg.Sum(nil), alh)
		require.Len(t, alh.Bytes(), alg.Size())
	})
}

func TestHashAlgorithmDigestSizesOnDisk(t *testing.T) {
	forEachAlgorithm(t, func(t *testing.T, alg digest.Algorithm) {
		dir := t.TempDir()

		st, err := Open(dir, DefaultOptions().WithHashAlgorithm(alg))
		require.NoError(t, err)

		hdrs := commitN(t, st, 3)
		for _, hdr := range hdrs {
			require.True(t, hdr.hasAlgorithm(alg))
			require.Equal(t, alg, hdr.Alh().Algorithm())
		}
		require.NoError(t, st.Close())

		st, err = Open(dir, DefaultOptions().WithHashAlgorithm(alg))
		require.NoError(t, err)
		defer immustoreClose(t, st)

		require.Equal(t, offsetSize+lszSize+alg.Size(), st.cLogEntrySize)

		cLogSize, err := st.cLog.Size()
		require.NoError(t, err)
		require.Equal(t, int64(3*st.cLogEntrySize), cLogSize)

		_, root, err := st.aht.Root()
		require.NoError(t, err)
		require.Equal(t, alg, root.Algorithm())

		txID, alh := st.CommittedAlh()
		require.Equal(t, uint64(3), txID)
		require.Equal(t, hdrs[2].Alh(), alh)

		valRef, err := st.Get(context.Background(), []byte("key1"))
		require.NoError(t, err)
		require.Equal(t, alg.Sum([]byte("value1")), valRef.HVal())
	})
}

func TestHashAlgorithmPreallocatedReopen(t *testing.T) {
	forEachAlgorithm(t, func(t *testing.T, alg digest.Algorithm) {
		dir := t.TempDir()
		opts := DefaultOptions().WithHashAlgorithm(alg).WithPreallocFiles(true).WithEmbeddedValues(true)

		st, err := Open(dir, opts)
		require.NoError(t, err)
		hdrs := commitN(t, st, 5)
		require.NoError(t, st.Close())

		st, err = Open(dir, opts)
		require.NoError(t, err)
		defer immustoreClose(t, st)

		txID, alh := st.CommittedAlh()
		require.Equal(t, uint64(5), txID)
		require.Equal(t, hdrs[4].Alh(), alh)

		commitN(t, st, 1)
		require.Equal(t, uint64(6), st.TxCount())
	})
}

func TestHashAlgorithmStoredValueWins(t *testing.T) {
	dir := t.TempDir()

	st, err := Open(dir, DefaultOptions().WithHashAlgorithm(digest.SHA512))
	require.NoError(t, err)
	commitN(t, st, 2)
	require.NoError(t, st.Close())

	log := logger.NewMemoryLoggerWithLevel(logger.LogWarn)
	st, err = Open(dir, DefaultOptions().WithLogger(log))
	require.NoError(t, err)
	defer immustoreClose(t, st)

	require.Equal(t, digest.SHA512, st.HashAlgorithm())

	warned := false
	for _, l := range log.GetLogs() {
		warned = warned || strings.Contains(l, "HashAlgorithm option (sha256) ignored; using stored value (sha512)")
	}
	require.True(t, warned)

	_, alh := st.CommittedAlh()
	require.Equal(t, digest.SHA512, alh.Algorithm())
	commitN(t, st, 1)
}

func TestHashAlgorithmMetadata(t *testing.T) {
	sha256Dir := t.TempDir()
	st, err := Open(sha256Dir, DefaultOptions())
	require.NoError(t, err)
	md := appendable.NewMetadata(st.cLog.Metadata())
	require.NoError(t, st.Close())

	v, ok := md.GetInt(metaVersion)
	require.True(t, ok)
	require.Equal(t, Version, v)
	_, ok = md.GetInt(metaStoreVersion)
	require.False(t, ok)
	_, ok = md.Get(metaHashAlgorithm)
	require.False(t, ok)

	st, err = Open(t.TempDir(), DefaultOptions().WithHashAlgorithm(digest.SHA384))
	require.NoError(t, err)
	md = appendable.NewMetadata(st.cLog.Metadata())
	require.NoError(t, st.Close())

	_, ok = md.GetInt(metaVersion)
	require.False(t, ok, "legacy version key must be absent so older binaries refuse the store")
	v, ok = md.GetInt(metaStoreVersion)
	require.True(t, ok)
	require.Equal(t, hashAlgorithmVersion, v)
	name, ok := md.Get(metaHashAlgorithm)
	require.True(t, ok)
	require.Equal(t, "sha384", string(name))
}

func TestHashAlgorithmUnknownVersionRejected(t *testing.T) {
	baseMetadata := func() *appendable.Metadata {
		md := appendable.NewMetadata(nil)
		md.PutInt(metaFileSize, 1)
		md.PutInt(metaMaxTxEntries, 4)
		md.PutInt(metaMaxKeyLen, 8)
		md.PutInt(metaMaxValueLen, 16)
		md.PutBool(metaEmbeddedValues, true)
		md.PutBool(metaPreallocFiles, false)
		return md
	}

	for _, c := range []struct {
		name string
		md   func() []byte
		err  error
	}{
		{"legacy key above known version", func() []byte {
			md := baseMetadata()
			md.PutInt(metaVersion, Version+1)
			return md.Bytes()
		}, ErrNewerVersionOrCorruptedData},
		{"store version above known version", func() []byte {
			md := baseMetadata()
			md.PutInt(metaStoreVersion, hashAlgorithmVersion+1)
			md.Put(metaHashAlgorithm, []byte("sha512"))
			return md.Bytes()
		}, ErrNewerVersionOrCorruptedData},
		{"unknown hash algorithm", func() []byte {
			md := baseMetadata()
			md.PutInt(metaStoreVersion, hashAlgorithmVersion)
			md.Put(metaHashAlgorithm, []byte("md5"))
			return md.Bytes()
		}, ErrCorruptedCLog},
		{"missing hash algorithm", func() []byte {
			md := baseMetadata()
			md.PutInt(metaStoreVersion, hashAlgorithmVersion)
			return md.Bytes()
		}, ErrCorruptedCLog},
	} {
		t.Run(c.name, func(t *testing.T) {
			txLog := &mocked.MockedAppendable{}
			cLog := &mocked.MockedAppendable{MetadataFn: c.md}

			_, err := OpenWith(t.TempDir(), nil, txLog, cLog, DefaultOptions().WithEmbeddedValues(true))
			require.ErrorIs(t, err, c.err)
		})
	}
}

func TestHashAlgorithmReplicateAcrossAlgorithmsFails(t *testing.T) {
	src, err := Open(t.TempDir(), DefaultOptions())
	require.NoError(t, err)
	defer immustoreClose(t, src)

	dst, err := Open(t.TempDir(), DefaultOptions().WithHashAlgorithm(digest.SHA512))
	require.NoError(t, err)
	defer immustoreClose(t, dst)

	hdrs := commitN(t, src, 1)

	exported, err := src.ExportTx(hdrs[0].ID, false, false, tempTxHolder(t, src))
	require.NoError(t, err)

	_, err = dst.ReplicateTx(context.Background(), exported, false, false)
	require.ErrorIs(t, err, ErrIllegalArguments)
	require.ErrorContains(t, err, "sha512")
	require.Zero(t, dst.TxCount())

	err = dst.ReadTx(1, false, tempTxHolder(t, src))
	require.ErrorIs(t, err, ErrTxNotFound)
}

func TestHashAlgorithmTxHolderMismatch(t *testing.T) {
	st, err := Open(t.TempDir(), DefaultOptions().WithHashAlgorithm(digest.SHA512))
	require.NoError(t, err)
	defer immustoreClose(t, st)

	commitN(t, st, 1)

	err = st.ReadTx(1, false, NewTx(st.MaxTxEntries(), st.MaxKeyLen(), digest.SHA256))
	require.ErrorIs(t, err, ErrIllegalArguments)
}

func TestHashAlgorithmVerificationMismatch(t *testing.T) {
	st, err := Open(t.TempDir(), DefaultOptions().WithHashAlgorithm(digest.SHA512))
	require.NoError(t, err)
	defer immustoreClose(t, st)

	hdrs := commitN(t, st, 5)
	source, target := hdrs[1], hdrs[4]
	sourceAlh, targetAlh := source.Alh(), target.Alh()

	sha256Of := func(d digest.Digest) digest.Digest { return digest.SHA256.Load(d.Bytes()) }

	lproof, err := st.LinearProof(source.ID, target.ID)
	require.NoError(t, err)
	require.True(t, VerifyLinearProof(lproof, source.ID, target.ID, sourceAlh, targetAlh))
	require.False(t, VerifyLinearProof(lproof, source.ID, target.ID, sourceAlh, sha256Of(targetAlh)))

	lproof.Terms[1] = sha256Of(lproof.Terms[1])
	require.False(t, VerifyLinearProof(lproof, source.ID, target.ID, sourceAlh, targetAlh))

	dproof, err := st.DualProof(source, target)
	require.NoError(t, err)
	require.True(t, VerifyDualProof(dproof, source.ID, target.ID, sourceAlh, targetAlh))
	require.False(t, VerifyDualProof(dproof, source.ID, target.ID, sha256Of(sourceAlh), targetAlh))

	mixedHdr := *dproof.TargetTxHeader
	mixedHdr.PrevAlh = sha256Of(mixedHdr.PrevAlh)
	dproof.TargetTxHeader = &mixedHdr
	require.False(t, VerifyDualProof(dproof, source.ID, target.ID, sourceAlh, targetAlh))

	dproofV2, err := st.DualProofV2(source, target)
	require.NoError(t, err)
	require.NoError(t, VerifyDualProofV2(dproofV2, source.ID, target.ID, sourceAlh, targetAlh))
	require.Error(t, VerifyDualProofV2(dproofV2, source.ID, target.ID, sourceAlh, sha256Of(targetAlh)))

	tx := tempTxHolder(t, st)
	require.NoError(t, st.ReadTx(target.ID, false, tx))

	proof, err := tx.Proof([]byte("key4"))
	require.NoError(t, err)

	entry := &EntrySpec{Key: []byte("key4"), Value: []byte("value4")}

	entryDigest, err := EntrySpecDigestFor(tx.header.Version, digest.SHA512)
	require.NoError(t, err)
	require.True(t, VerifyInclusion(proof, entryDigest(entry), tx.header.Eh))

	entryDigest, err = EntrySpecDigestFor(tx.header.Version, digest.SHA256)
	require.NoError(t, err)
	require.False(t, VerifyInclusion(proof, entryDigest(entry), tx.header.Eh))

	_, err = EntrySpecDigestFor(tx.header.Version, digest.Algorithm(99))
	require.ErrorIs(t, err, digest.ErrUnknownAlgorithm)
}

func TestTxHeaderReadFromAlgorithm(t *testing.T) {
	forEachAlgorithm(t, func(t *testing.T, alg digest.Algorithm) {
		hdr := &TxHeader{
			ID:       2,
			Ts:       3,
			BlTxID:   1,
			BlRoot:   alg.Sum([]byte{1}),
			PrevAlh:  alg.Sum([]byte{2}),
			Version:  1,
			NEntries: 1,
			Eh:       alg.Sum([]byte{3}),
		}

		bs, err := hdr.Bytes()
		require.NoError(t, err)

		var read TxHeader
		require.NoError(t, read.ReadFrom(bs, alg))
		require.Equal(t, hdr.Alh(), read.Alh())

		for _, other := range []digest.Algorithm{digest.SHA256, digest.SHA384, digest.SHA512} {
			if other != alg {
				require.Error(t, new(TxHeader).ReadFrom(bs, other))
			}
		}

		hdr.PrevAlh = zeroDigest(otherAlgorithm(alg))
		_, err = hdr.Bytes()
		require.ErrorIs(t, err, ErrIllegalArguments)
	})
}

func otherAlgorithm(alg digest.Algorithm) digest.Algorithm {
	if alg == digest.SHA256 {
		return digest.SHA512
	}
	return digest.SHA256
}
