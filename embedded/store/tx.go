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
	"bytes"
	"encoding/binary"
	"fmt"
	"io"

	"github.com/codenotary/immudb/embedded/appendable"
	"github.com/codenotary/immudb/embedded/digest"
	"github.com/codenotary/immudb/embedded/htree"
)

type Tx struct {
	alg digest.Algorithm

	header *TxHeader

	entries []*TxEntry

	htree *htree.HTree
}

type TxHeader struct {
	ID      uint64
	Ts      int64
	BlTxID  uint64
	BlRoot  digest.Digest
	PrevAlh digest.Digest

	Version int

	Metadata *TxMetadata

	NEntries int
	Eh       digest.Digest
}

func NewTx(nentries int, maxKeyLen int, alg digest.Algorithm) *Tx {
	entries := make([]*TxEntry, nentries)

	keyBuffer := make([]byte, maxKeyLen*nentries)
	entriesBuffer := make([]TxEntry, nentries)
	for i := 0; i < nentries; i++ {
		entries[i] = &entriesBuffer[i]
		entries[i].k = keyBuffer[:maxKeyLen]
		keyBuffer = keyBuffer[maxKeyLen:]
	}

	header := &TxHeader{NEntries: len(entries)}

	return NewTxWithEntries(header, entries, alg)
}

func NewTxWithEntries(header *TxHeader, entries []*TxEntry, alg digest.Algorithm) *Tx {
	htree, _ := htree.New(len(entries), alg)

	return &Tx{
		alg:     alg,
		header:  header,
		entries: entries,
		htree:   htree,
	}
}

func (tx *Tx) Header() *TxHeader {
	var txmd *TxMetadata

	if tx.header.Metadata == nil {
		txmd = NewTxMetadata()
	} else {
		txmd = tx.header.Metadata
	}
	return &TxHeader{
		ID:      tx.header.ID,
		Ts:      tx.header.Ts,
		BlTxID:  tx.header.BlTxID,
		BlRoot:  tx.header.BlRoot,
		PrevAlh: tx.header.PrevAlh,

		Version: tx.header.Version,

		Metadata: txmd,

		NEntries: tx.header.NEntries,
		Eh:       tx.header.Eh,
	}
}

func (hdr *TxHeader) Bytes() ([]byte, error) {
	if !hdr.hasAlgorithm(hdr.Eh.Algorithm()) {
		return nil, fmt.Errorf("%w: tx header digests use different hash algorithms", ErrIllegalArguments)
	}

	// ID + PrevAlh + Ts + Version + MDLen + MD + NEntries + Eh + BlTxID + BlRoot
	var b [txIDSize + digest.MaxSize + tsSize + sszSize + (sszSize + maxTxMetadataLen) + lszSize + digest.MaxSize + txIDSize + digest.MaxSize]byte
	i := 0

	binary.BigEndian.PutUint64(b[i:], hdr.ID)
	i += txIDSize

	i += hdr.PrevAlh.CopyTo(b[i:])

	binary.BigEndian.PutUint64(b[i:], uint64(hdr.Ts))
	i += tsSize

	binary.BigEndian.PutUint16(b[i:], uint16(hdr.Version))
	i += sszSize

	switch hdr.Version {
	case 0:
		{
			if hdr.Metadata != nil && len(hdr.Metadata.Bytes()) > 0 {
				return nil, ErrMetadataUnsupported
			}

			binary.BigEndian.PutUint16(b[i:], uint16(hdr.NEntries))
			i += sszSize
		}
	case 1:
		{
			var mdbs []byte

			if hdr.Metadata != nil {
				mdbs = hdr.Metadata.Bytes()
			}

			binary.BigEndian.PutUint16(b[i:], uint16(len(mdbs)))
			i += sszSize

			copy(b[i:], mdbs)
			i += len(mdbs)

			binary.BigEndian.PutUint32(b[i:], uint32(hdr.NEntries))
			i += lszSize
		}
	default:
		{
			return nil, fmt.Errorf("%w for version %d", ErrUnsupportedTxHeaderVersion, hdr.Version)
		}
	}

	// following records are currently common in versions 0 and 1
	i += hdr.Eh.CopyTo(b[i:])

	binary.BigEndian.PutUint64(b[i:], hdr.BlTxID)
	i += txIDSize

	i += hdr.BlRoot.CopyTo(b[i:])

	return b[:i], nil
}

// hasAlgorithm reports whether every digest of the header was produced by alg.
func (hdr *TxHeader) hasAlgorithm(alg digest.Algorithm) bool {
	return hdr.PrevAlh.Algorithm() == alg && hdr.Eh.Algorithm() == alg && hdr.BlRoot.Algorithm() == alg
}

// ReadFrom parses a header serialised by Bytes whose digests were produced by alg.
func (hdr *TxHeader) ReadFrom(b []byte, alg digest.Algorithm) error {
	dSize := alg.Size()
	if dSize == 0 {
		return fmt.Errorf("%w: %w", ErrIllegalArguments, digest.ErrUnknownAlgorithm)
	}

	// Minimum length with version record
	if len(b) < txIDSize+dSize+tsSize+2*sszSize+dSize+txIDSize+dSize {
		return ErrIllegalArguments
	}

	i := 0

	hdr.ID = binary.BigEndian.Uint64(b[i:])
	i += txIDSize

	if hdr.ID < 1 {
		return fmt.Errorf("%w: invalid tx ID", ErrIllegalArguments)
	}

	hdr.PrevAlh = alg.Load(b[i:])
	i += dSize

	hdr.Ts = int64(binary.BigEndian.Uint64(b[i:]))
	i += tsSize

	hdr.Version = int(binary.BigEndian.Uint16(b[i:]))
	i += sszSize

	switch hdr.Version {
	case 0:
		{

			hdr.NEntries = int(binary.BigEndian.Uint16(b[i:]))
			i += sszSize
		}
	case 1:
		{
			// version includes metadata record and a greater max number of entries

			mdLen := int(binary.BigEndian.Uint16(b[i:]))
			i += sszSize

			// nentries follows metadata
			if len(b) < i+mdLen+lszSize+dSize+txIDSize+dSize || mdLen > maxTxMetadataLen {
				return ErrCorruptedData
			}

			if mdLen > 0 {
				hdr.Metadata = NewTxMetadata()

				err := hdr.Metadata.ReadFrom(b[i : i+mdLen])
				if err != nil {
					return err
				}
				i += mdLen
			}

			hdr.NEntries = int(binary.BigEndian.Uint32(b[i:]))
			i += lszSize
		}
	default:
		{
			return ErrNewerVersionOrCorruptedData
		}
	}

	if hdr.NEntries < 1 {
		return fmt.Errorf("%w: invalid number of entries", ErrIllegalArguments)
	}

	// following records are currently common in versions 0 and 1
	hdr.Eh = alg.Load(b[i:])
	i += dSize

	hdr.BlTxID = binary.BigEndian.Uint64(b[i:])
	i += txIDSize

	if hdr.BlTxID >= hdr.ID {
		return fmt.Errorf("%w: invalid BlTxID", ErrIllegalArguments)
	}

	hdr.BlRoot = alg.Load(b[i:])
	i += dSize

	if i != len(b) {
		return fmt.Errorf("%w: tx header length %d does not match %s digests", ErrIllegalArguments, len(b), alg)
	}

	return nil
}

func (hdr *TxHeader) innerHash() digest.Digest {
	// ts + version + (mdLen + md)? + nentries + eH + blTxID + blRoot
	var b [tsSize + sszSize + (sszSize + maxTxMetadataLen) + lszSize + digest.MaxSize + txIDSize + digest.MaxSize]byte
	i := 0

	binary.BigEndian.PutUint64(b[i:], uint64(hdr.Ts))
	i += tsSize

	binary.BigEndian.PutUint16(b[i:], uint16(hdr.Version))
	i += sszSize

	switch hdr.Version {
	case 0:
		{
			binary.BigEndian.PutUint16(b[i:], uint16(hdr.NEntries))
			i += sszSize
		}
	case 1:
		{
			var mdbs []byte

			if hdr.Metadata != nil {
				mdbs = hdr.Metadata.Bytes()
			}

			binary.BigEndian.PutUint16(b[i:], uint16(len(mdbs)))
			i += sszSize

			copy(b[i:], mdbs)
			i += len(mdbs)

			binary.BigEndian.PutUint32(b[i:], uint32(hdr.NEntries))
			i += lszSize
		}
	default:
		{
			panic(fmt.Errorf("missing tx hash calculation method for version %d", hdr.Version))
		}
	}

	// following records are currently common in versions 0 and 1

	i += hdr.Eh.CopyTo(b[i:])

	binary.BigEndian.PutUint64(b[i:], hdr.BlTxID)
	i += txIDSize

	i += hdr.BlRoot.CopyTo(b[i:])

	// hash(ts + version + (mdLen + md) + nentries + eH + blTxID + blRoot)
	return hdr.Eh.Algorithm().Sum(b[:i])
}

// Alh calculates the Accumulative Linear Hash up to this transaction
// Alh is calculated as hash(txID + prevAlh + hash(ts + nentries + eH + blTxID + blRoot))
// Inner hash is calculated so to reduce the length of linear proofs
// The hash algorithm is the one of Eh; verifiers must check the other digests match it.
func (hdr *TxHeader) Alh() digest.Digest {
	// hash(txID + prevAlh + innerHash)
	return advanceLinearHash(hdr.PrevAlh, hdr.ID, hdr.innerHash())
}

func (hdr *TxHeader) TxEntryDigest() (TxEntryDigest, error) {
	switch hdr.Version {
	case 0:
		return TxEntryDigest_v1_1, nil
	case 1:
		return TxEntryDigest_v1_2, nil
	}

	return nil, ErrCorruptedTxDataUnknownHeaderVersion
}

func (tx *Tx) BuildHashTree() error {
	digests := make([]digest.Digest, tx.header.NEntries)

	txEntryDigest, err := tx.header.TxEntryDigest()
	if err != nil {
		return err
	}

	for i, e := range tx.Entries() {
		err = txEntryDigest(e, &digests[i])
		if err != nil {
			return err
		}
	}

	err = tx.htree.BuildWith(digests)
	if err != nil {
		return err
	}

	tx.header.Eh = tx.htree.Root()

	return nil
}

func (tx *Tx) Entries() []*TxEntry {
	return tx.entries[:tx.header.NEntries]
}

func (tx *Tx) IndexOf(key []byte) (int, error) {
	for i, e := range tx.Entries() {
		if bytes.Equal(e.key(), key) {
			return i, nil
		}
	}
	return 0, ErrKeyNotFound
}

func (tx *Tx) EntryOf(key []byte) (*TxEntry, error) {
	for _, e := range tx.Entries() {
		if bytes.Equal(e.key(), key) {
			return e, nil
		}
	}
	return nil, ErrKeyNotFound
}

func (tx *Tx) Proof(key []byte) (*htree.InclusionProof, error) {
	kindex, err := tx.IndexOf(key)
	if err != nil {
		return nil, err
	}

	return tx.htree.InclusionProof(kindex)
}

func (tx *Tx) readFrom(r *appendable.Reader, skipIntegrityCheck bool) error {
	tdr := &txDataReader{r: r, alg: tx.alg, skipIntegrityCheck: skipIntegrityCheck}

	header, err := tdr.readHeader(len(tx.entries))
	if err != nil {
		return err
	}

	tx.header = header

	for i := 0; i < header.NEntries; i++ {
		err = tdr.readEntry(tx.entries[i])
		if err != nil {
			return err
		}
	}

	err = tdr.buildAndValidateHtree(tx.htree)
	if err != nil {
		return err
	}

	return nil
}

type txDataReader struct {
	r                  *appendable.Reader
	alg                digest.Algorithm
	h                  *TxHeader
	digests            []digest.Digest
	digestFunc         TxEntryDigest
	skipIntegrityCheck bool
}

func (t *txDataReader) readHeader(maxEntries int) (*TxHeader, error) {
	header := &TxHeader{}

	id, err := t.r.ReadUint64()
	if err != nil {
		return nil, err
	}
	if id == 0 {
		// underlying file may be preallocated
		return nil, io.EOF
	}

	header.ID = id

	ts, err := t.r.ReadUint64()
	if err != nil {
		return nil, err
	}
	header.Ts = int64(ts)

	blTxID, err := t.r.ReadUint64()
	if err != nil {
		return nil, err
	}
	header.BlTxID = blTxID

	err = t.readDigest(&header.BlRoot)
	if err != nil {
		return nil, err
	}

	err = t.readDigest(&header.PrevAlh)
	if err != nil {
		return nil, err
	}

	version, err := t.r.ReadUint16()
	if err != nil {
		return nil, err
	}
	header.Version = int(version)

	switch header.Version {
	case 0:
		{
			nentries, err := t.r.ReadUint16()
			if err != nil {
				return nil, err
			}
			header.NEntries = int(nentries)
		}
	case 1:
		{
			mdLen, err := t.r.ReadUint16()
			if err != nil {
				return nil, err
			}

			if mdLen > maxTxMetadataLen {
				return nil, ErrCorruptedData
			}

			var txmd *TxMetadata

			if mdLen > 0 {
				var mdBs [maxTxMetadataLen]byte

				_, err = t.r.Read(mdBs[:mdLen])
				if err != nil {
					return nil, err
				}

				txmd = NewTxMetadata()

				err = txmd.ReadFrom(mdBs[:mdLen])
				if err != nil {
					return nil, err
				}
			}

			header.Metadata = txmd

			nentries, err := t.r.ReadUint32()
			if err != nil {
				return nil, err
			}
			header.NEntries = int(nentries)
		}
	default:
		{
			return nil, fmt.Errorf("%w %d", ErrCorruptedTxDataUnknownHeaderVersion, header.Version)
		}
	}

	if header.NEntries > maxEntries {
		return nil, ErrCorruptedTxDataMaxTxEntriesExceeded
	}

	t.h = header

	if !t.skipIntegrityCheck {
		t.digestFunc, err = header.TxEntryDigest()
		if err != nil {
			return nil, err
		}

		t.digests = make([]digest.Digest, 0, header.NEntries)
	}

	return header, nil
}

func (t *txDataReader) readEntry(entry *TxEntry) error {
	// md is stored before key to ensure backward compatibility
	mdLen, err := t.r.ReadUint16()
	if err != nil {
		return err
	}

	var kvmd *KVMetadata

	if mdLen > 0 {
		mdbs := make([]byte, mdLen)

		_, err = t.r.Read(mdbs)
		if err != nil {
			return err
		}

		kvmd = newReadOnlyKVMetadata()

		err = kvmd.unsafeReadFrom(mdbs)
		if err != nil {
			return err
		}
	}

	entry.md = kvmd

	kLen, err := t.r.ReadUint16()
	if err != nil {
		return err
	}
	entry.kLen = int(kLen)

	if entry.kLen > len(entry.k) {
		return ErrCorruptedTxDataMaxKeyLenExceeded
	}

	_, err = t.r.Read(entry.k[:kLen])
	if err != nil {
		return err
	}

	vLen, err := t.r.ReadUint32()
	if err != nil {
		return err
	}
	entry.vLen = int(vLen)

	vOff, err := t.r.ReadUint64()
	if err != nil {
		return err
	}
	entry.vOff = int64(vOff)

	err = t.readDigest(&entry.hVal)
	if err != nil {
		return err
	}

	entry.readonly = true

	if !t.skipIntegrityCheck {
		t.digests = append(t.digests, digest.Digest{})

		err := t.digestFunc(entry, &t.digests[len(t.digests)-1])
		if err != nil {
			t.digests = t.digests[:len(t.digests)-1]
			return err
		}
	}

	return nil
}

func (t *txDataReader) readDigest(d *digest.Digest) error {
	var b [digest.MaxSize]byte
	n := t.alg.Size()
	_, err := t.r.Read(b[:n])
	*d = t.alg.Load(b[:n])
	return err
}

func (t *txDataReader) buildAndValidateHtree(htree *htree.HTree) error {
	// it's better to consume alh from appendable even if it's not validated
	// as seuqential tx reading can be done
	var alh digest.Digest
	err := t.readDigest(&alh)
	if err != nil {
		return err
	}

	if t.skipIntegrityCheck {
		return nil
	}

	err = htree.BuildWith(t.digests)
	if err != nil {
		return err
	}

	t.h.Eh = htree.Root()

	if t.h.Alh() != alh {
		return fmt.Errorf("%w: ALH mismatch at tx %d", ErrCorruptedTxData, t.h.ID)
	}

	return nil
}

type TxEntry struct {
	k        []byte
	kLen     int
	md       *KVMetadata
	vLen     int
	hVal     digest.Digest
	vOff     int64
	readonly bool
}

func NewTxEntry(key []byte, md *KVMetadata, vLen int, hVal digest.Digest, vOff int64) *TxEntry {
	e := &TxEntry{
		k:    make([]byte, len(key)),
		kLen: len(key),
		md:   md,
		vLen: vLen,
		hVal: hVal,
		vOff: vOff,
	}

	copy(e.k, key)

	return e
}

func (e *TxEntry) setKey(key []byte) {
	e.kLen = len(key)
	copy(e.k, key)
}

func (e *TxEntry) key() []byte {
	return e.k[:e.kLen]
}

func (e *TxEntry) Key() []byte {
	k := make([]byte, e.kLen)
	copy(k, e.k[:e.kLen])
	return k
}

func (e *TxEntry) Metadata() *KVMetadata {
	return e.md
}

func (e *TxEntry) HVal() digest.Digest {
	return e.hVal
}

func (e *TxEntry) VOff() int64 {
	return e.vOff
}

func (e *TxEntry) VLen() int {
	return e.vLen
}

// TxEntryDigest writes the digest of e into dst.
type TxEntryDigest func(e *TxEntry, dst *digest.Digest) error

func TxEntryDigest_v1_1(e *TxEntry, dst *digest.Digest) error {
	if e.md != nil && len(e.md.Bytes()) > 0 {
		return ErrMetadataUnsupported
	}

	b := make([]byte, e.kLen+e.hVal.Size())

	copy(b[:], e.k[:e.kLen])
	e.hVal.CopyTo(b[e.kLen:])

	e.hVal.Algorithm().SumInto(dst, b)
	return nil
}

func TxEntryDigest_v1_2(e *TxEntry, dst *digest.Digest) error {
	var mdbs []byte

	if e.md != nil {
		mdbs = e.md.Bytes()
	}

	mdLen := len(mdbs)

	b := make([]byte, sszSize+mdLen+sszSize+e.kLen+e.hVal.Size())
	i := 0

	binary.BigEndian.PutUint16(b[i:], uint16(mdLen))
	i += sszSize

	copy(b[i:], mdbs)
	i += mdLen

	binary.BigEndian.PutUint16(b[i:], uint16(e.kLen))
	i += sszSize

	copy(b[i:], e.k[:e.kLen])
	i += e.kLen

	i += e.hVal.CopyTo(b[i:])

	e.hVal.Algorithm().SumInto(dst, b[:i])
	return nil
}
