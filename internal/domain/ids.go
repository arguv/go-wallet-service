package domain

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

// WalletID and TransactionID are canonical upper-case ULIDs.
type (
	WalletID      string
	TransactionID string
)

// SystemOwnerID owns the per-currency system wallets.
const SystemOwnerID = "system"

var ulidRe = regexp.MustCompile(`^[0-7][0-9A-HJKMNP-TV-Z]{25}$`)

// ParseID upper-cases s and checks the canonical Crockford ULID form.
// No I/L/O alias mapping; invalid UTF-8 is rejected.
func ParseID(s string) (string, bool) {
	if !utf8.ValidString(s) || len(s) != 26 {
		return "", false
	}
	u := strings.ToUpper(s)
	if !ulidRe.MatchString(u) {
		return "", false
	}
	return u, true
}

// ParseWalletID normalizes and validates a wallet id.
func ParseWalletID(s string) (WalletID, bool) {
	id, ok := ParseID(s)
	return WalletID(id), ok
}

// ParseTransactionID normalizes and validates a transaction id.
func ParseTransactionID(s string) (TransactionID, bool) {
	id, ok := ParseID(s)
	return TransactionID(id), ok
}

var systemWallets = map[Currency]WalletID{
	USD: "7ZZZZZZZZZZZZZZZZZZZZZ0840",
	EUR: "7ZZZZZZZZZZZZZZZZZZZZZ0978",
	AMD: "7ZZZZZZZZZZZZZZZZZZZZZ0051",
	JPY: "7ZZZZZZZZZZZZZZZZZZZZZ0392",
}

// SystemWalletID is the fixed system wallet of a currency ("" if unsupported).
func SystemWalletID(c Currency) WalletID { return systemWallets[c] }

// IsSystemWalletID reports whether id is one of the fixed system wallets.
func IsSystemWalletID(id WalletID) bool {
	for _, s := range systemWallets {
		if s == id {
			return true
		}
	}
	return false
}
