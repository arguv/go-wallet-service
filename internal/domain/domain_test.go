package domain_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/arguv/go-wallet-service/internal/domain"
)

func TestCurrencyRegistry(t *testing.T) {
	want := map[domain.Currency]int{domain.AMD: 2, domain.EUR: 2, domain.JPY: 0, domain.USD: 2}
	got := domain.Currencies()
	if len(got) != len(want) {
		t.Fatalf("Currencies() = %v", got)
	}
	for i := 1; i < len(got); i++ {
		if got[i-1] >= got[i] {
			t.Fatalf("not sorted: %v", got)
		}
	}
	for c, k := range want {
		if c.Scale() != k {
			t.Errorf("%s scale = %d, want %d", c, c.Scale(), k)
		}
		if p, err := domain.ParseCurrency(string(c)); err != nil || p != c {
			t.Errorf("ParseCurrency(%s) = %v, %v", c, p, err)
		}
	}
	for _, bad := range []string{"usd", "Usd", "GBP", "", " USD", "USD "} {
		if _, err := domain.ParseCurrency(bad); !errors.Is(err, domain.ErrUnsupportedCurrency) {
			t.Errorf("ParseCurrency(%q) err = %v", bad, err)
		}
	}
}

func TestParseAmount(t *testing.T) {
	cases := []struct {
		in   string
		cur  domain.Currency
		want int64
		err  error
	}{
		{"10.50", domain.USD, 1050, nil},
		{"10.5", domain.USD, 1050, nil},
		{"10", domain.USD, 1000, nil},
		{"0.01", domain.USD, 1, nil},
		{"0.1", domain.EUR, 10, nil},
		{"1500", domain.JPY, 1500, nil},
		{"500000.00", domain.AMD, 50000000, nil},
		{"1000000.00", domain.USD, 100_000_000, nil},
		{"1000000", domain.JPY, 1_000_000, nil},
		{"1000000.01", domain.USD, 0, domain.ErrAmountLimitExceeded},
		{"1000001", domain.JPY, 0, domain.ErrAmountLimitExceeded},
		{"9999999999", domain.USD, 0, domain.ErrAmountLimitExceeded},
		{"99999999999999999", domain.USD, 0, domain.ErrAmountLimitExceeded}, // overflows int64 minor units (MQA-1)
		{"9223372036854775808", domain.JPY, 0, domain.ErrAmountLimitExceeded},
		{"99999999999999999999x", domain.USD, 0, domain.ErrInvalidAmount}, // malformed wins over overflow
		{"99999999999999999999.999", domain.USD, 0, domain.ErrInvalidAmount},
		{"10.505", domain.USD, 0, domain.ErrInvalidAmount},
		{"10.500", domain.USD, 0, domain.ErrInvalidAmount},
		{"10.5", domain.JPY, 0, domain.ErrInvalidAmount},
		{"10.0", domain.JPY, 0, domain.ErrInvalidAmount},
		{"10.", domain.USD, 0, domain.ErrInvalidAmount},
		{".5", domain.USD, 0, domain.ErrInvalidAmount},
		{"01", domain.USD, 0, domain.ErrInvalidAmount},
		{"00.5", domain.USD, 0, domain.ErrInvalidAmount},
		{"0", domain.USD, 0, domain.ErrInvalidAmount},
		{"0.00", domain.USD, 0, domain.ErrInvalidAmount},
		{"", domain.USD, 0, domain.ErrInvalidAmount},
		{"-1", domain.USD, 0, domain.ErrInvalidAmount},
		{"+1", domain.USD, 0, domain.ErrInvalidAmount},
		{"1e3", domain.USD, 0, domain.ErrInvalidAmount},
		{" 1", domain.USD, 0, domain.ErrInvalidAmount},
		{"1 ", domain.USD, 0, domain.ErrInvalidAmount},
		{"1_000", domain.USD, 0, domain.ErrInvalidAmount},
		{"1,000", domain.USD, 0, domain.ErrInvalidAmount},
		{"1.2.3", domain.USD, 0, domain.ErrInvalidAmount},
		{"١", domain.USD, 0, domain.ErrInvalidAmount},
		{"1\x00", domain.USD, 0, domain.ErrInvalidAmount},
		{"123456789012345678901234567890123", domain.USD, 0, domain.ErrInvalidAmount},
		{"99999999999999999999", domain.USD, 0, domain.ErrAmountLimitExceeded},
		{"1", domain.Currency("GBP"), 0, domain.ErrUnsupportedCurrency},
	}
	for _, tc := range cases {
		t.Run(string(tc.cur)+"/"+tc.in, func(t *testing.T) {
			m, err := domain.ParseAmount(tc.in, tc.cur)
			if tc.err != nil {
				if !errors.Is(err, tc.err) {
					t.Fatalf("ParseAmount(%q) err = %v, want %v", tc.in, err, tc.err)
				}
				return
			}
			if err != nil || m.AmountMinor != tc.want || m.Currency != tc.cur {
				t.Fatalf("ParseAmount(%q) = %+v, %v; want %d", tc.in, m, err, tc.want)
			}
		})
	}
}

func TestFormatAmount(t *testing.T) {
	cases := []struct {
		minor int64
		cur   domain.Currency
		want  string
	}{
		{150000, domain.USD, "1500.00"},
		{1, domain.USD, "0.01"},
		{0, domain.USD, "0.00"},
		{1500, domain.JPY, "1500"},
		{0, domain.JPY, "0"},
		{-1050, domain.EUR, "-10.50"},
		{math.MaxInt64, domain.USD, "92233720368547758.07"},
		{math.MinInt64, domain.USD, "-92233720368547758.08"},
	}
	for _, tc := range cases {
		if got := domain.FormatAmount(tc.minor, tc.cur); got != tc.want {
			t.Errorf("FormatAmount(%d,%s) = %q, want %q", tc.minor, tc.cur, got, tc.want)
		}
	}
}

func TestCheckedArithmetic(t *testing.T) {
	if _, err := domain.AddChecked(math.MaxInt64, 1); !errors.Is(err, domain.ErrOverflow) {
		t.Fatal("expected overflow")
	}
	if _, err := domain.AddChecked(math.MinInt64, -1); !errors.Is(err, domain.ErrOverflow) {
		t.Fatal("expected underflow")
	}
	if _, err := domain.SubChecked(math.MinInt64, 1); !errors.Is(err, domain.ErrOverflow) {
		t.Fatal("expected underflow")
	}
	if _, err := domain.SubChecked(math.MaxInt64, -1); !errors.Is(err, domain.ErrOverflow) {
		t.Fatal("expected overflow")
	}
	if v, err := domain.AddChecked(math.MaxInt64-1, 1); err != nil || v != math.MaxInt64 {
		t.Fatal(v, err)
	}
	if v, err := domain.SubChecked(5, 7); err != nil || v != -2 {
		t.Fatal(v, err)
	}
}

func TestMoneyValidate(t *testing.T) {
	if domain.MaxMinor(domain.USD) != 100_000_000 || domain.MaxMinor(domain.JPY) != 1_000_000 {
		t.Fatal("MaxMinor")
	}
	cases := []struct {
		m   domain.Money
		err error
	}{
		{domain.Money{AmountMinor: 1, Currency: domain.USD}, nil},
		{domain.Money{AmountMinor: 0, Currency: domain.USD}, domain.ErrInvalidAmount},
		{domain.Money{AmountMinor: -5, Currency: domain.USD}, domain.ErrInvalidAmount},
		{domain.Money{AmountMinor: 100_000_001, Currency: domain.USD}, domain.ErrAmountLimitExceeded},
		{domain.Money{AmountMinor: 1, Currency: "XXX"}, domain.ErrUnsupportedCurrency},
	}
	for _, tc := range cases {
		if err := tc.m.Validate(); !errors.Is(err, tc.err) && (err != nil || tc.err != nil) {
			t.Errorf("%+v: err = %v, want %v", tc.m, err, tc.err)
		}
	}
}

func TestIDs(t *testing.T) {
	good := "01ARZ3NDEKTSV4RRFFQ69G5FAV"
	if id, ok := domain.ParseID("01arz3ndektsv4rrffq69g5fav"); !ok || id != good {
		t.Fatalf("lowercase not normalized: %q %v", id, ok)
	}
	for _, bad := range []string{"", "01ARZ3NDEKTSV4RRFFQ69G5FA", "81ARZ3NDEKTSV4RRFFQ69G5FAV", "01ARZ3NDEKTSV4RRFFQ69G5FAI", "01ARZ3NDEKTSV4RRFFQ69G5FAL", "01ARZ3NDEKTSV4RRFFQ69G5FAO", "01ARZ3NDEKTSV4RRFFQ69G5FAU", "01ARZ3NDEKTSV4RRFFQ69G5F\xff\xfe"} {
		if _, ok := domain.ParseID(bad); ok {
			t.Errorf("ParseID(%q) accepted", bad)
		}
	}
	for _, c := range domain.Currencies() {
		id := domain.SystemWalletID(c)
		if _, ok := domain.ParseWalletID(string(id)); !ok || !domain.IsSystemWalletID(id) {
			t.Errorf("system wallet %s id %q invalid", c, id)
		}
	}
	if domain.IsSystemWalletID(domain.WalletID(good)) {
		t.Fatal("customer id reported as system")
	}
}

func TestErrorCodesUniqueAndStored(t *testing.T) {
	seen := make(map[domain.ErrorCode]bool)
	for _, c := range domain.AllErrorCodes() {
		if seen[c] {
			t.Fatalf("duplicate %s", c)
		}
		seen[c] = true
	}
	if len(seen) != 30 { // 29 + HOST_NOT_ALLOWED (SEC-1)
		t.Fatalf("got %d codes", len(seen))
	}
	if !domain.IsStoredRejection(domain.CodeInsufficientFunds) || domain.IsStoredRejection(domain.CodeRateLimited) {
		t.Fatal("IsStoredRejection")
	}
}

func TestPostingsBalanced(t *testing.T) {
	es := domain.Postings("01ARZ3NDEKTSV4RRFFQ69G5FAV", domain.USD, 500, domain.SystemWalletID(domain.USD), nil, "01ARZ3NDEKTSV4RRFFQ69G5FAW", 500, time.Unix(0, 0))
	if len(es) != 2 || es[0].AmountMinor+es[1].AmountMinor != 0 || es[0].BalanceAfterMinor != nil || *es[1].BalanceAfterMinor != 500 {
		t.Fatalf("%+v", es)
	}
}

func FuzzParseAmount(f *testing.F) {
	for _, s := range []string{"10.50", "0.01", "1000000.00", "1e3", "-1", "01", "10.", ".5", "1500", "", "99999999999999999999"} {
		f.Add(s, uint8(0))
	}
	curs := domain.Currencies()
	f.Fuzz(func(t *testing.T, s string, ci uint8) {
		c := curs[int(ci)%len(curs)]
		m, err := domain.ParseAmount(s, c)
		if err != nil {
			return
		}
		if m.AmountMinor <= 0 || m.AmountMinor > domain.MaxMinor(c) {
			t.Fatalf("accepted out-of-range %q -> %d", s, m.AmountMinor)
		}
		f := domain.FormatAmount(m.AmountMinor, c)
		m2, err := domain.ParseAmount(f, c)
		if err != nil || m2 != m {
			t.Fatalf("round trip %q -> %d -> %q -> %+v %v", s, m.AmountMinor, f, m2, err)
		}
	})
}
