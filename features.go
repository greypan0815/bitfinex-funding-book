package fundingbook

import (
	"math/big"
	"sort"
	"strconv"
)

type periodDepth struct {
	amount, rateAmount *big.Rat
	count              *big.Int
}

func (b *Book) features() map[string]any {
	result := make(map[string]any)
	totals := make(map[string]*big.Rat)
	bestRates := make(map[string]*big.Rat)
	for _, side := range []string{"offer", "bid"} {
		levels := make([]level, 0, len(b.levels))
		for _, l := range b.levels {
			if l.side == side {
				levels = append(levels, l)
			}
		}
		sort.Slice(levels, func(i, j int) bool {
			cmp := levels[i].rate.Cmp(levels[j].rate)
			if cmp == 0 {
				return levels[i].period < levels[j].period
			}
			if side == "offer" {
				return cmp < 0
			}
			return cmp > 0
		})
		total := zero()
		count := new(big.Int)
		periods := make(map[int64]*periodDepth)
		curve := make([]map[string]any, 0, len(levels))
		for _, l := range levels {
			total = add(total, l.amount)
			count.Add(count, big.NewInt(l.count))
			p := periods[l.period]
			if p == nil {
				p = &periodDepth{zero(), zero(), new(big.Int)}
				periods[l.period] = p
			}
			p.amount = add(p.amount, l.amount)
			p.rateAmount = add(p.rateAmount, mul(l.rate, l.amount))
			p.count.Add(p.count, big.NewInt(l.count))
			curve = append(curve, map[string]any{"daily_rate": decimalText(l.rate), "period_days": l.period, "amount": decimalText(l.amount), "count": l.count})
		}
		totals[side] = total
		var bestRate, bestPeriod any
		if len(levels) > 0 {
			bestRates[side] = levels[0].rate
			bestRate = decimalText(levels[0].rate)
			bestPeriod = levels[0].period
		}
		ascending := append([]level(nil), levels...)
		sort.Slice(ascending, func(i, j int) bool {
			cmp := ascending[i].rate.Cmp(ascending[j].rate)
			if cmp == 0 {
				return ascending[i].period < ascending[j].period
			}
			return cmp < 0
		})
		quantiles := make(map[string]any)
		for _, q := range []string{"0.25", "0.5", "0.75"} {
			target, _ := parseDecimal(q)
			target = mul(total, target)
			cumulative := zero()
			var rate any
			for _, l := range ascending {
				cumulative = add(cumulative, l.amount)
				if cumulative.Cmp(target) >= 0 {
					rate = decimalText(l.rate)
					break
				}
			}
			quantiles[q] = rate
		}
		depths := make(map[string]any)
		for _, s := range b.config.DailyBPSBuckets {
			bps, _ := parseDecimal(s)
			limit := div(bps, big.NewRat(10000, 1))
			amount := zero()
			for _, l := range levels {
				if abs(sub(l.rate, levels[0].rate)).Cmp(limit) <= 0 {
					amount = add(amount, l.amount)
				}
			}
			depths[decimalText(bps)] = decimalText(amount)
		}
		byPeriod := make(map[string]any)
		for days, p := range periods {
			byPeriod[strconv.FormatInt(days, 10)] = map[string]any{"amount": decimalText(p.amount), "order_count": p.count, "amount_weighted_daily_rate": decimalText(div(p.rateAmount, p.amount))}
		}
		result[side] = map[string]any{"best_rate": bestRate, "best_period": bestPeriod, "total_amount": decimalText(total), "level_count": len(levels), "order_count": count, "amount_weighted_rate_quantiles": quantiles, "depth_within_best_daily_bps": depths, "depth_by_period_days": byPeriod, "rate_period_curve": curve}
	}
	total := add(totals["offer"], totals["bid"])
	var imbalance, spread any
	if total.Sign() != 0 {
		imbalance = decimalText(div(sub(totals["bid"], totals["offer"]), total))
	}
	if bestRates["offer"] != nil && bestRates["bid"] != nil {
		spread = decimalText(sub(bestRates["offer"], bestRates["bid"]))
	}
	result["imbalance_bid_minus_offer"] = imbalance
	result["spread_daily_rate"] = spread
	return result
}
