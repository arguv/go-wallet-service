package app

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"sort"
)

// FingerprintInput is the canonical business command (architecture §8.6).
// Idempotency key, actor, protocol, route and request id are NOT included.
type FingerprintInput struct {
	Operation    string
	FromWalletID string // "" for deposits
	ToWalletID   string
	AmountMinor  int64
	Currency     string
	Reference    string // absent ≡ ""
	Metadata     map[string]string
}

// Fingerprint returns lowercase hex SHA-256 over the exact canonical bytes:
//
//	"wallet-command-v1" 0x00, then length-prefixed (uint32 BE) strings and an
//	int64 BE amount, then uint32 BE entry count and sorted key/value pairs.
func Fingerprint(in FingerprintInput) string {
	buf := make([]byte, 0, 256)
	buf = append(buf, "wallet-command-v1"...)
	buf = append(buf, 0)
	putStr := func(s string) {
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(s))) // #nosec G115 -- inputs are length-validated (≤ 256 bytes)
		buf = append(buf, s...)
	}
	putStr(in.Operation)
	putStr(in.FromWalletID)
	putStr(in.ToWalletID)
	buf = binary.BigEndian.AppendUint64(buf, uint64(in.AmountMinor)) // #nosec G115 -- two's complement by definition
	putStr(in.Currency)
	putStr(in.Reference)
	keys := make([]string, 0, len(in.Metadata))
	for k := range in.Metadata {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(keys))) // #nosec G115 -- ≤ 16 entries
	for _, k := range keys {
		putStr(k)
		putStr(in.Metadata[k])
	}
	sum := sha256.Sum256(buf)
	return hex.EncodeToString(sum[:])
}

func transferFingerprint(c TransferCommand) string {
	return Fingerprint(FingerprintInput{Operation: OpTransfer, FromWalletID: string(c.From), ToWalletID: string(c.To),
		AmountMinor: c.Amount.AmountMinor, Currency: string(c.Amount.Currency), Reference: c.Reference, Metadata: c.Metadata})
}

func depositFingerprint(c DepositCommand) string {
	return Fingerprint(FingerprintInput{Operation: OpDeposit, ToWalletID: string(c.WalletID),
		AmountMinor: c.Amount.AmountMinor, Currency: string(c.Amount.Currency), Reference: c.Reference, Metadata: c.Metadata})
}
