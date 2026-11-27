package fundingbook

import (
	"errors"
	"math/big"
	"regexp"
	"strconv"
	"strings"
)

var decimalPattern = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$`)

func zero() *big.Rat             { return new(big.Rat) }
func add(a, b *big.Rat) *big.Rat { return new(big.Rat).Add(a, b) }
func sub(a, b *big.Rat) *big.Rat { return new(big.Rat).Sub(a, b) }
func mul(a, b *big.Rat) *big.Rat { return new(big.Rat).Mul(a, b) }
func div(a, b *big.Rat) *big.Rat { return new(big.Rat).Quo(a, b) }
func abs(a *big.Rat) *big.Rat    { return new(big.Rat).Abs(a) }

// Check exponent before allocating big integers; the frame limit alone does not
// protect against a short input such as 1e999999999. No float64 conversion occurs.
func parseDecimal(s string) (*big.Rat, error) {
	bad := errors.New("numeric value outside recorder bounds")
	if len(s) > 128 || !decimalPattern.MatchString(s) {
		return nil, bad
	}
	mantissa := s
	exponent := 0
	if p := strings.IndexAny(s, "eE"); p >= 0 {
		mantissa = s[:p]
		v, err := strconv.Atoi(s[p+1:])
		if err != nil || v > 64 || v < -64 {
			return nil, bad
		}
		exponent = v
	}
	fraction := 0
	if p := strings.IndexByte(mantissa, '.'); p >= 0 {
		fraction = len(mantissa) - p - 1
	}
	if fraction-exponent > 24 {
		return nil, bad
	}
	value, ok := new(big.Rat).SetString(s)
	if !ok || abs(value).Cmp(big.NewRat(1000000000000000000, 1)) > 0 {
		return nil, bad
	}
	return value, nil
}

func pow10(n int) *big.Int { return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil) }

// Exact rational operations retain every bounded decimal input. Formatting uses
// 96 significant decimal digits and round-half-even for nonterminating ratios.
// Finite decimal sums/products are exact at this precision (at most 88 digits).
func decimalText(v *big.Rat) string {
	if v.Sign() == 0 {
		return "0"
	}
	n := new(big.Int).Abs(v.Num())
	d := new(big.Int).Set(v.Denom())
	exponent := len(n.String()) - len(d.String())
	if exponent >= 0 {
		if n.Cmp(new(big.Int).Mul(d, pow10(exponent))) < 0 {
			exponent--
		}
	} else {
		if new(big.Int).Mul(n, pow10(-exponent)).Cmp(d) < 0 {
			exponent--
		}
	}
	scale := 95 - exponent
	if scale >= 0 {
		n.Mul(n, pow10(scale))
	} else {
		d.Mul(d, pow10(-scale))
	}
	q, r := new(big.Int), new(big.Int)
	q.QuoRem(n, d, r)
	cmp := new(big.Int).Lsh(r, 1).Cmp(d)
	if cmp > 0 || (cmp == 0 && q.Bit(0) == 1) {
		q.Add(q, big.NewInt(1))
	}
	s := q.String()
	if scale > 0 {
		if len(s) <= scale {
			s = strings.Repeat("0", scale-len(s)+1) + s
		}
		p := len(s) - scale
		s = s[:p] + "." + s[p:]
		s = strings.TrimRight(strings.TrimRight(s, "0"), ".")
	} else if scale < 0 {
		s += strings.Repeat("0", -scale)
	}
	if v.Sign() < 0 {
		s = "-" + s
	}
	return s
}
