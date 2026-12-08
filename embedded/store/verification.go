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
	"encoding/binary"
	"fmt"

	"github.com/codenotary/immudb/embedded/ahtree"
	"github.com/codenotary/immudb/embedded/digest"
	"github.com/codenotary/immudb/embedded/htree"
)

func VerifyInclusion(proof *htree.InclusionProof, entryDigest, root digest.Digest) bool {
	return htree.VerifyInclusion(proof, entryDigest, root)
}

// advanceLinearHash hashes with term's algorithm.
func advanceLinearHash(alh digest.Digest, txID uint64, term digest.Digest) digest.Digest {
	var bs [txIDSize + 2*digest.MaxSize]byte
	binary.BigEndian.PutUint64(bs[:], txID)
	n := txIDSize + alh.CopyTo(bs[txIDSize:])
	n += term.CopyTo(bs[n:])            // innerHash = hash(ts + mdLen + md + nentries + eH + blTxID + blRoot)
	return term.Algorithm().Sum(bs[:n]) // hash(txID + prevAlh + innerHash)
}

func allOf(alg digest.Algorithm, ds []digest.Digest) bool {
	for _, d := range ds {
		if d.Algorithm() != alg {
			return false
		}
	}
	return true
}

func VerifyLinearProof(proof *LinearProof, sourceTxID, targetTxID uint64, sourceAlh, targetAlh digest.Digest) bool {
	if proof == nil || proof.SourceTxID != sourceTxID || proof.TargetTxID != targetTxID {
		return false
	}

	if sourceAlh.Algorithm() != targetAlh.Algorithm() || !allOf(targetAlh.Algorithm(), proof.Terms) {
		return false
	}

	if proof.SourceTxID == 0 || proof.SourceTxID > proof.TargetTxID ||
		len(proof.Terms) == 0 || sourceAlh != proof.Terms[0] {
		return false
	}

	if uint64(len(proof.Terms)) != targetTxID-sourceTxID+1 {
		return false
	}

	calculatedAlh := proof.Terms[0]

	for i := 1; i < len(proof.Terms); i++ {
		calculatedAlh = advanceLinearHash(calculatedAlh, proof.SourceTxID+uint64(i), proof.Terms[i])
	}

	return targetAlh == calculatedAlh
}

func VerifyLinearAdvanceProof(
	proof *LinearAdvanceProof,
	startTxID uint64,
	endTxID uint64,
	endAlh digest.Digest,
	treeRoot digest.Digest,
	treeSize uint64,
) bool {
	//
	//       Old
	//  \ Merkle Tree
	//   \
	//    \
	//     \              Additional Inclusion proof
	//      \                  for those nodes
	//       \                in new Merkle Tree
	//        \            ......................
	//         \          /                      \
	//          \
	//           \+--+     +--+     +--+     +--+     +--+
	// -----------|  |-----|  |-----|  |-----|  |-----|  |
	//            +--+     +--+     +--+     +--+     +--+
	//
	//         startTxID                            endTxID
	//

	// This must not happen - that's an invalid proof
	if endTxID < startTxID {
		return false
	}

	// Linear Advance Proof is not needed
	if endTxID <= startTxID+1 {
		return true
	}

	// Check more preconditions that would indicate broken proof
	if proof == nil ||
		len(proof.LinearProofTerms) != int(endTxID-startTxID) ||
		len(proof.InclusionProofs) != int(endTxID-startTxID)-1 {
		return false
	}

	if endAlh.Algorithm() != treeRoot.Algorithm() || !allOf(endAlh.Algorithm(), proof.LinearProofTerms) {
		return false
	}

	calculatedAlh := proof.LinearProofTerms[0] // alh at startTx+1
	for txID := startTxID + 1; txID < endTxID; txID++ {
		// Ensure the node in the chain is included in the target Merkle Tree
		if !ahtree.VerifyInclusion(
			proof.InclusionProofs[txID-startTxID-1],
			txID,
			treeSize,
			leafFor(calculatedAlh),
			treeRoot,
		) {
			return false
		}

		// Get the Alh for the next transaction
		calculatedAlh = advanceLinearHash(calculatedAlh, txID+1, proof.LinearProofTerms[txID-startTxID])
	}

	// We must end up with the final Alh - that one is also checked for inclusion but in different part of the proof
	return calculatedAlh == endAlh
}

func VerifyDualProof(proof *DualProof, sourceTxID, targetTxID uint64, sourceAlh, targetAlh digest.Digest) bool {
	if proof == nil ||
		proof.SourceTxHeader == nil ||
		proof.TargetTxHeader == nil ||
		proof.SourceTxHeader.ID != sourceTxID ||
		proof.TargetTxHeader.ID != targetTxID {
		return false
	}

	if proof.SourceTxHeader.ID == 0 || proof.SourceTxHeader.ID > proof.TargetTxHeader.ID {
		return false
	}

	alg := targetAlh.Algorithm()
	if sourceAlh.Algorithm() != alg ||
		!proof.SourceTxHeader.hasAlgorithm(alg) ||
		!proof.TargetTxHeader.hasAlgorithm(alg) {
		return false
	}

	cSourceAlh := proof.SourceTxHeader.Alh()
	if sourceAlh != cSourceAlh {
		return false
	}

	cTargetAlh := proof.TargetTxHeader.Alh()
	if targetAlh != cTargetAlh {
		return false
	}

	if sourceTxID < proof.TargetTxHeader.BlTxID {
		verifies := ahtree.VerifyInclusion(
			proof.InclusionProof,
			sourceTxID,
			proof.TargetTxHeader.BlTxID,
			leafFor(sourceAlh),
			proof.TargetTxHeader.BlRoot,
		)

		if !verifies {
			return false
		}
	}

	if proof.SourceTxHeader.BlTxID > 0 {
		verifies := ahtree.VerifyConsistency(
			proof.ConsistencyProof,
			proof.SourceTxHeader.BlTxID,
			proof.TargetTxHeader.BlTxID,
			proof.SourceTxHeader.BlRoot,
			proof.TargetTxHeader.BlRoot,
		)

		if !verifies {
			return false
		}
	}

	if proof.TargetTxHeader.BlTxID > 0 {
		verifies := ahtree.VerifyLastInclusion(
			proof.LastInclusionProof,
			proof.TargetTxHeader.BlTxID,
			leafFor(proof.TargetBlTxAlh),
			proof.TargetTxHeader.BlRoot,
		)

		if !verifies {
			return false
		}
	}

	if sourceTxID < proof.TargetTxHeader.BlTxID {
		verifies := VerifyLinearProof(proof.LinearProof, proof.TargetTxHeader.BlTxID, targetTxID, proof.TargetBlTxAlh, targetAlh)
		if !verifies {
			return false
		}

		// Verify that the part of the linear proof consumed by the new merkle tree is consistent with that Merkle Tree
		// In this case, this is the whole chain to the SourceTxID from the previous Merkle Tree.
		// The sourceTxID consistency is already proven using proof.InclusionProof
		if !VerifyLinearAdvanceProof(
			proof.LinearAdvanceProof,
			proof.SourceTxHeader.BlTxID,
			sourceTxID,
			sourceAlh,
			proof.TargetTxHeader.BlRoot,
			proof.TargetTxHeader.BlTxID,
		) {
			return false
		}

	} else {

		verifies := VerifyLinearProof(proof.LinearProof, sourceTxID, targetTxID, sourceAlh, targetAlh)
		if !verifies {
			return false
		}

		// Verify that the part of the linear proof consumed by the new merkle tree is consistent with that Merkle Tree
		// In this case, this is the whole linear chain between the old Merkle Tree and the new Merkle Tree. The last entry
		// in the new Merkle Tree is already proven through the LastInclusionProof, the remaining part of the liner proof
		// that goes outside of the target Merkle Tree will be validated in future DualProof validations
		if !VerifyLinearAdvanceProof(
			proof.LinearAdvanceProof,
			proof.SourceTxHeader.BlTxID,
			proof.TargetTxHeader.BlTxID,
			proof.TargetBlTxAlh,
			proof.TargetTxHeader.BlRoot,
			proof.TargetTxHeader.BlTxID,
		) {
			return false
		}
	}

	return true
}

func leafFor(d digest.Digest) digest.Digest {
	var b [1 + digest.MaxSize]byte
	b[0] = ahtree.LeafPrefix
	n := d.CopyTo(b[1:])
	return d.Algorithm().Sum(b[:1+n])
}

type EntrySpecDigest func(kv *EntrySpec) digest.Digest

func EntrySpecDigestFor(version int, alg digest.Algorithm) (EntrySpecDigest, error) {
	if alg.Size() == 0 {
		return nil, digest.ErrUnknownAlgorithm
	}

	switch version {
	case 0:
		return func(kv *EntrySpec) digest.Digest { return EntrySpecDigest_v0(kv, alg) }, nil
	case 1:
		return func(kv *EntrySpec) digest.Digest { return EntrySpecDigest_v1(kv, alg) }, nil
	}

	return nil, ErrUnsupportedTxVersion
}

func EntrySpecDigest_v0(kv *EntrySpec, alg digest.Algorithm) digest.Digest {
	b := make([]byte, len(kv.Key)+alg.Size())
	copy(b[:], kv.Key)
	hvalue := alg.Sum(kv.Value)
	hvalue.CopyTo(b[len(kv.Key):])
	return alg.Sum(b)
}

// EntrySpecDigest_v1 hashes with alg; a truncated value's HashValue from another algorithm yields a digest no tx contains.
func EntrySpecDigest_v1(kv *EntrySpec, alg digest.Algorithm) digest.Digest {
	var mdbs []byte

	if kv.Metadata != nil {
		mdbs = kv.Metadata.Bytes()
	}

	mdLen := len(mdbs)
	kLen := len(kv.Key)

	b := make([]byte, sszSize+mdLen+sszSize+kLen+digest.MaxSize)
	i := 0

	binary.BigEndian.PutUint16(b[i:], uint16(mdLen))
	i += sszSize

	copy(b[i:], mdbs)
	i += mdLen

	binary.BigEndian.PutUint16(b[i:], uint16(kLen))
	i += sszSize

	copy(b[i:], kv.Key)
	i += len(kv.Key)

	var hvalue digest.Digest

	if kv.IsValueTruncated {
		hvalue = kv.HashValue
	} else {
		hvalue = alg.Sum(kv.Value)
	}

	i += hvalue.CopyTo(b[i:])

	return alg.Sum(b[:i])
}

func VerifyDualProofV2(proof *DualProofV2, sourceTxID, targetTxID uint64, sourceAlh, targetAlh digest.Digest) error {
	if proof == nil ||
		proof.SourceTxHeader == nil ||
		proof.TargetTxHeader == nil ||
		proof.SourceTxHeader.ID == 0 ||
		proof.SourceTxHeader.ID != sourceTxID ||
		proof.TargetTxHeader.ID != targetTxID {
		return ErrIllegalArguments
	}

	if sourceTxID > targetTxID {
		return ErrSourceTxNewerThanTargetTx
	}

	alg := targetAlh.Algorithm()
	if sourceAlh.Algorithm() != alg ||
		!proof.SourceTxHeader.hasAlgorithm(alg) ||
		!proof.TargetTxHeader.hasAlgorithm(alg) {
		return fmt.Errorf("%w: hash algorithm mismatch", ErrIllegalArguments)
	}

	cSourceAlh := proof.SourceTxHeader.Alh()
	if sourceAlh != cSourceAlh {
		return ErrIllegalArguments
	}

	cTargetAlh := proof.TargetTxHeader.Alh()
	if targetAlh != cTargetAlh {
		return ErrIllegalArguments
	}

	if proof.SourceTxHeader.ID-1 != proof.SourceTxHeader.BlTxID || proof.TargetTxHeader.ID-1 != proof.TargetTxHeader.BlTxID {
		return ErrUnexpectedLinkingError
	}

	if sourceTxID == targetTxID {
		return nil
	}

	verifies := ahtree.VerifyInclusion(
		proof.InclusionProof,
		sourceTxID,
		proof.TargetTxHeader.BlTxID,
		leafFor(sourceAlh),
		proof.TargetTxHeader.BlRoot,
	)

	if !verifies {
		return fmt.Errorf("inclusion proof does NOT validate")
	}

	if sourceTxID == 1 {
		// corner case to validate the first transaction
		// alh is empty when the digest of the first transaction is calculated
		verifies = ahtree.VerifyConsistency(
			proof.ConsistencyProof,
			sourceTxID,
			proof.TargetTxHeader.BlTxID,
			leafFor(sourceAlh),
			proof.TargetTxHeader.BlRoot,
		)
	} else {
		verifies = ahtree.VerifyConsistency(
			proof.ConsistencyProof,
			proof.SourceTxHeader.BlTxID,
			proof.TargetTxHeader.BlTxID,
			proof.SourceTxHeader.BlRoot,
			proof.TargetTxHeader.BlRoot,
		)
	}
	if !verifies {
		return fmt.Errorf("consistency proof does NOT validate")
	}

	return nil
}
