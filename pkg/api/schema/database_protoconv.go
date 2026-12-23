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

package schema

import (
	"fmt"
	"time"

	"github.com/codenotary/immudb/embedded/digest"
	"github.com/codenotary/immudb/embedded/htree"
	"github.com/codenotary/immudb/embedded/store"
)

func TxToProto(tx *store.Tx) *Tx {
	entries := make([]*TxEntry, len(tx.Entries()))

	for i, e := range tx.Entries() {
		entries[i] = TxEntryToProto(e)
	}

	return &Tx{
		Header:  TxHeaderToProto(tx.Header()),
		Entries: entries,
	}
}

func TxEntryToProto(e *store.TxEntry) *TxEntry {
	hValue := e.HVal()

	return &TxEntry{
		Key:      e.Key(),
		Metadata: KVMetadataToProto(e.Metadata()),
		HValue:   hValue.Bytes(),
		VLen:     int32(e.VLen()),
	}
}

func KVMetadataToProto(md *store.KVMetadata) *KVMetadata {
	if md == nil {
		return nil
	}

	kvmd := &KVMetadata{
		Deleted:      md.Deleted(),
		NonIndexable: md.NonIndexable(),
	}

	if md.IsExpirable() {
		expTime, _ := md.ExpirationTime()
		kvmd.Expiration = &Expiration{ExpiresAt: expTime.Unix()}
	}

	return kvmd
}

func TxFromProto(stx *Tx) (*store.Tx, error) {
	header, err := TxHeaderFromProto(stx.Header)
	if err != nil {
		return nil, err
	}

	entries := make([]*store.TxEntry, len(stx.Entries))

	for i, e := range stx.Entries {
		hVal, err := DigestFromProto(e.HValue)
		if err != nil {
			return nil, err
		}
		entries[i] = store.NewTxEntry(e.Key, KVMetadataFromProto(e.Metadata), int(e.VLen), hVal, 0)
	}

	tx := store.NewTxWithEntries(header, entries, header.Eh.Algorithm())

	tx.BuildHashTree()

	return tx, nil
}

func KVMetadataFromProto(md *KVMetadata) *store.KVMetadata {
	if md == nil {
		return nil
	}

	kvmd := store.NewKVMetadata()

	kvmd.AsDeleted(md.Deleted)

	if md.Expiration != nil {
		kvmd.ExpiresAt(time.Unix(md.Expiration.ExpiresAt, 0))
	}

	kvmd.AsNonIndexable(md.NonIndexable)

	return kvmd
}

func InclusionProofToProto(iproof *htree.InclusionProof) *InclusionProof {
	return &InclusionProof{
		Leaf:  int32(iproof.Leaf),
		Width: int32(iproof.Width),
		Terms: DigestsToProto(iproof.Terms),
	}
}

func InclusionProofFromProto(iproof *InclusionProof) (*htree.InclusionProof, error) {
	terms, err := DigestsFromProto(iproof.Terms)
	if err != nil {
		return nil, err
	}

	return &htree.InclusionProof{
		Leaf:  int(iproof.Leaf),
		Width: int(iproof.Width),
		Terms: terms,
	}, nil
}

func DualProofToProto(dualProof *store.DualProof) *DualProof {
	return &DualProof{
		SourceTxHeader:     TxHeaderToProto(dualProof.SourceTxHeader),
		TargetTxHeader:     TxHeaderToProto(dualProof.TargetTxHeader),
		InclusionProof:     DigestsToProto(dualProof.InclusionProof),
		ConsistencyProof:   DigestsToProto(dualProof.ConsistencyProof),
		TargetBlTxAlh:      dualProof.TargetBlTxAlh.Bytes(),
		LastInclusionProof: DigestsToProto(dualProof.LastInclusionProof),
		LinearProof:        LinearProofToProto(dualProof.LinearProof),
		LinearAdvanceProof: LinearAdvanceProofToProto(dualProof.LinearAdvanceProof),
	}
}

func DualProofV2ToProto(dualProof *store.DualProofV2) *DualProofV2 {
	return &DualProofV2{
		SourceTxHeader:   TxHeaderToProto(dualProof.SourceTxHeader),
		TargetTxHeader:   TxHeaderToProto(dualProof.TargetTxHeader),
		InclusionProof:   DigestsToProto(dualProof.InclusionProof),
		ConsistencyProof: DigestsToProto(dualProof.ConsistencyProof),
	}
}

func TxHeaderToProto(hdr *store.TxHeader) *TxHeader {
	if hdr == nil {
		return nil
	}

	return &TxHeader{
		Id:       hdr.ID,
		PrevAlh:  hdr.PrevAlh.Bytes(),
		Ts:       hdr.Ts,
		Version:  int32(hdr.Version),
		Metadata: TxMetadataToProto(hdr.Metadata),
		Nentries: int32(hdr.NEntries),
		EH:       hdr.Eh.Bytes(),
		BlTxId:   hdr.BlTxID,
		BlRoot:   hdr.BlRoot.Bytes(),
	}
}

func TxMetadataToProto(md *store.TxMetadata) *TxMetadata {
	if md == nil {
		return nil
	}

	txmd := &TxMetadata{}
	if md.HasTruncatedTxID() {
		txID, _ := md.GetTruncatedTxID()
		txmd.TruncatedTxID = txID
	}

	txmd.Extra = md.Extra()

	return txmd
}

func LinearProofToProto(linearProof *store.LinearProof) *LinearProof {
	return &LinearProof{
		SourceTxId: linearProof.SourceTxID,
		TargetTxId: linearProof.TargetTxID,
		Terms:      DigestsToProto(linearProof.Terms),
	}
}

func LinearAdvanceProofToProto(proof *store.LinearAdvanceProof) *LinearAdvanceProof {
	if proof == nil {
		return nil
	}

	inclusionProofs := make([]*InclusionProof, len(proof.InclusionProofs))
	for i, p := range proof.InclusionProofs {
		inclusionProofs[i] = &InclusionProof{
			Terms: DigestsToProto(p),
		}
	}

	return &LinearAdvanceProof{
		LinearProofTerms: DigestsToProto(proof.LinearProofTerms),
		InclusionProofs:  inclusionProofs,
	}
}

func DualProofFromProto(dproof *DualProof) (*store.DualProof, error) {
	p := &store.DualProof{}
	var err error

	if p.SourceTxHeader, err = TxHeaderFromProto(dproof.SourceTxHeader); err != nil {
		return nil, err
	}
	if p.TargetTxHeader, err = TxHeaderFromProto(dproof.TargetTxHeader); err != nil {
		return nil, err
	}
	if p.InclusionProof, err = DigestsFromProto(dproof.InclusionProof); err != nil {
		return nil, err
	}
	if p.ConsistencyProof, err = DigestsFromProto(dproof.ConsistencyProof); err != nil {
		return nil, err
	}
	if p.TargetBlTxAlh, err = DigestFromProto(dproof.TargetBlTxAlh); err != nil {
		return nil, err
	}
	if p.LastInclusionProof, err = DigestsFromProto(dproof.LastInclusionProof); err != nil {
		return nil, err
	}
	if p.LinearProof, err = LinearProofFromProto(dproof.LinearProof); err != nil {
		return nil, err
	}
	if p.LinearAdvanceProof, err = LinearAdvanceProofFromProto(dproof.LinearAdvanceProof); err != nil {
		return nil, err
	}

	return p, nil
}

func DualProofV2FromProto(dproof *DualProofV2) (*store.DualProofV2, error) {
	p := &store.DualProofV2{}
	var err error

	if p.SourceTxHeader, err = TxHeaderFromProto(dproof.SourceTxHeader); err != nil {
		return nil, err
	}
	if p.TargetTxHeader, err = TxHeaderFromProto(dproof.TargetTxHeader); err != nil {
		return nil, err
	}
	if p.InclusionProof, err = DigestsFromProto(dproof.InclusionProof); err != nil {
		return nil, err
	}
	if p.ConsistencyProof, err = DigestsFromProto(dproof.ConsistencyProof); err != nil {
		return nil, err
	}

	return p, nil
}

func TxHeaderFromProto(hdr *TxHeader) (*store.TxHeader, error) {
	h := &store.TxHeader{
		ID:       hdr.Id,
		Ts:       hdr.Ts,
		Version:  int(hdr.Version),
		Metadata: TxMetadataFromProto(hdr.Metadata),
		NEntries: int(hdr.Nentries),
		BlTxID:   hdr.BlTxId,
	}
	var err error

	if h.PrevAlh, err = DigestFromProto(hdr.PrevAlh); err != nil {
		return nil, err
	}
	if h.Eh, err = DigestFromProto(hdr.EH); err != nil {
		return nil, err
	}
	if h.BlRoot, err = DigestFromProto(hdr.BlRoot); err != nil {
		return nil, err
	}
	if h.PrevAlh.Algorithm() != h.Eh.Algorithm() || h.BlRoot.Algorithm() != h.Eh.Algorithm() {
		return nil, fmt.Errorf("%w: tx header digests use different hash algorithms", store.ErrIllegalArguments)
	}

	return h, nil
}

func TxMetadataFromProto(md *TxMetadata) *store.TxMetadata {
	if md == nil {
		return nil
	}

	txmd := store.NewTxMetadata()
	if md.TruncatedTxID > 0 {
		txmd.WithTruncatedTxID(md.TruncatedTxID)
	}

	txmd.WithExtra(md.Extra)

	return txmd
}

func LinearProofFromProto(lproof *LinearProof) (*store.LinearProof, error) {
	terms, err := DigestsFromProto(lproof.Terms)
	if err != nil {
		return nil, err
	}

	return &store.LinearProof{
		SourceTxID: lproof.SourceTxId,
		TargetTxID: lproof.TargetTxId,
		Terms:      terms,
	}, nil
}

func LinearAdvanceProofFromProto(laproof *LinearAdvanceProof) (*store.LinearAdvanceProof, error) {
	if laproof == nil {
		return nil, nil
	}

	inclusionProofs := make([][]digest.Digest, len(laproof.InclusionProofs))
	for i, proof := range laproof.InclusionProofs {
		terms, err := DigestsFromProto(proof.Terms)
		if err != nil {
			return nil, err
		}
		inclusionProofs[i] = terms
	}

	linearProofTerms, err := DigestsFromProto(laproof.LinearProofTerms)
	if err != nil {
		return nil, err
	}

	return &store.LinearAdvanceProof{
		LinearProofTerms: linearProofTerms,
		InclusionProofs:  inclusionProofs,
	}, nil
}

func DigestsToProto(terms []digest.Digest) [][]byte {
	slicedTerms := make([][]byte, len(terms))

	for i, t := range terms {
		slicedTerms[i] = t.Bytes()
	}

	return slicedTerms
}

// DigestFromProto decodes a digest, inferring its algorithm from its length.
func DigestFromProto(slicedDigest []byte) (digest.Digest, error) {
	alg, err := digest.ForSize(len(slicedDigest))
	if err != nil {
		return digest.Digest{}, err
	}
	return digest.FromBytes(alg, slicedDigest)
}

func DigestsFromProto(slicedTerms [][]byte) ([]digest.Digest, error) {
	terms := make([]digest.Digest, len(slicedTerms))

	for i, t := range slicedTerms {
		d, err := DigestFromProto(t)
		if err != nil {
			return nil, err
		}
		terms[i] = d
	}

	return terms, nil
}
