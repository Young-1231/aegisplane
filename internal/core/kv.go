package core

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
)

const KVBlockSize = 16

func DeriveCacheSalt(tenantSecret []byte, lineage LineageRootID) string {
	mac := hmac.New(sha256.New, tenantSecret)
	mac.Write(lineage[:])
	return hex.EncodeToString(mac.Sum(nil)[:16])
}

func ChunkBlocks(tenant TenantID, lineage LineageRootID, tokenIDs []int32) (blocks []BlockID, tailLen int) {
	blocks = make([]BlockID, 0, len(tokenIDs)/KVBlockSize)
	prefix := append([]byte(tenant), 0)
	prefix = append(prefix, lineage[:]...)
	var prev BlockID
	var tokens [4 * KVBlockSize]byte
	for len(tokenIDs) >= KVBlockSize {
		for i, t := range tokenIDs[:KVBlockSize] {
			binary.LittleEndian.PutUint32(tokens[i*4:], uint32(t))
		}
		hash := sha256.New()
		hash.Write(prefix)
		hash.Write(prev[:])
		hash.Write(tokens[:])
		copy(prev[:], hash.Sum(nil))
		blocks = append(blocks, prev)
		tokenIDs = tokenIDs[KVBlockSize:]
	}
	return blocks, len(tokenIDs)
}

func DeriveIdemKey(secret []byte, tenant TenantID, actor ActorUID, stepSeq Seq, toolCallID string) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(tenant))
	mac.Write(actor[:])
	mac.Write(binary.BigEndian.AppendUint64(nil, uint64(stepSeq)))
	mac.Write([]byte(toolCallID))
	return hex.EncodeToString(mac.Sum(nil))
}
