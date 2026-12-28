package model

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/ananthakumaran/paisa/internal/config"
	"github.com/ananthakumaran/paisa/internal/model/price"
	"github.com/ananthakumaran/paisa/internal/scraper"
	"github.com/ananthakumaran/paisa/internal/scraper/stock"
	"github.com/google/btree"
	"github.com/shopspring/decimal"
	log "github.com/sirupsen/logrus"
)

// priceHistory indexes one commodity's already normalized prices for this fetch.
type priceHistory struct {
	tree *btree.BTree
}

func newPriceHistory(prices []*price.Price) priceHistory {
	history := priceHistory{tree: btree.New(2)}
	for _, sample := range prices {
		history.tree.ReplaceOrInsert(*sample)
	}
	return history
}

func (h priceHistory) lookup(date time.Time) (decimal.Decimal, bool) {
	value := decimal.Zero
	found := false
	if h.tree != nil {
		h.tree.DescendLessOrEqual(price.Price{Date: date}, func(item btree.Item) bool {
			value = item.(price.Price).Value
			found = true
			return false
		})
	}
	return value, found
}

type priceCoverageGap struct {
	Count int
	From  time.Time
	To    time.Time
}

func (g priceCoverageGap) String() string {
	if g.Count == 0 {
		return ""
	}
	return fmt.Sprintf("skipped %d prices without historical conversion rates from %s to %s", g.Count, g.From.Format(time.RFC3339), g.To.Format(time.RFC3339))
}

// normalizeCommodityPrices converts raw samples without mutating provider output.
// Samples before the dependency's history are omitted and reported as a gap.
func normalizeCommodityPrices(commodity config.Commodity, raw []*price.Price, exchange priceHistory, defaultCurrency string) ([]*price.Price, priceCoverageGap, error) {
	var gap priceCoverageGap
	if len(raw) == 0 {
		return nil, gap, fmt.Errorf("%s: no prices fetched", commodity.Name)
	}

	quote := commodity.Price.QuoteCommodity(defaultCurrency)
	prices := make([]*price.Price, 0, len(raw))
	for _, sample := range raw {
		value := sample.Value
		if quote != defaultCurrency {
			rate, found := exchange.lookup(sample.Date)
			if !found {
				if gap.Count == 0 || sample.Date.Before(gap.From) {
					gap.From = sample.Date
				}
				if gap.Count == 0 || sample.Date.After(gap.To) {
					gap.To = sample.Date
				}
				gap.Count++
				continue
			}
			value = value.Mul(rate)
		}
		prices = append(prices, &price.Price{
			Date:          sample.Date,
			CommodityType: commodity.Type,
			CommodityID:   commodity.Price.Code,
			CommodityName: commodity.Name,
			Value:         value,
		})
	}
	if len(prices) == 0 {
		return nil, gap, fmt.Errorf("%s: no historical %s conversion rates available for fetched prices", commodity.Name, quote)
	}
	return prices, gap, nil
}

type priceRefresh struct {
	currency  string
	histories map[string]priceHistory
	yahooFX   sync.Map // pair -> per-refresh, shared FX history loader
}

type fetchResult struct {
	prices []*price.Price
	gap    priceCoverageGap
	err    error
}

func (r *priceRefresh) fetchLevel(level []config.Commodity) []fetchResult {
	results := make([]fetchResult, len(level))
	var wg sync.WaitGroup
	slots := make(chan struct{}, 20)
	for i, c := range level {
		slots <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			prices, gap, err := r.fetch(c)
			results[i] = fetchResult{prices, gap, err}
		}()
	}
	wg.Wait()
	return results
}

func (r *priceRefresh) fetch(c config.Commodity) ([]*price.Price, priceCoverageGap, error) {
	quote := c.Price.QuoteCommodity(r.currency)
	exchange, available := r.histories[quote]
	if quote != r.currency && !available {
		return nil, priceCoverageGap{}, fmt.Errorf("Skipped price for %s: quote commodity %s did not update successfully", c.Name, quote)
	}

	log.Info("Fetching commodity ", c.Name)
	var raw []*price.Price
	var err error
	if c.Price.Provider == "com-yahoo" && c.Price.Commodity == "" {
		raw, quote, err = stock.GetHistoryWithCurrency(c.Price.Code, c.Name)
		if err == nil && quote != r.currency {
			exchange, err = r.yahooExchange(quote)
		}
		c.Price.Commodity = quote
	} else {
		raw, err = scraper.GetProviderByCode(c.Price.Provider).GetPrices(c.Price.Code, c.Name)
	}
	if err != nil {
		return nil, priceCoverageGap{}, err
	}
	return normalizeCommodityPrices(c, raw, exchange, r.currency)
}

func (r *priceRefresh) yahooExchange(quote string) (priceHistory, error) {
	// Mixed-case Yahoo units such as GBp denote subunits. An uppercase
	// FX pair for one pound would overvalue a pence quote by 100.
	if len(quote) != 3 || strings.ToUpper(quote) != quote {
		return priceHistory{}, fmt.Errorf("unsupported Yahoo quote currency %q; configure a quote commodity and its conversion rate", quote)
	}
	pair := quote + r.currency + "=X"
	load, _ := r.yahooFX.LoadOrStore(pair, sync.OnceValues(func() (priceHistory, error) {
		prices, currency, err := stock.GetHistoryWithCurrency(pair, pair)
		if err != nil {
			return priceHistory{}, fmt.Errorf("fetch exchange rate %s: %w", pair, err)
		}
		if currency != r.currency || len(prices) == 0 {
			return priceHistory{}, fmt.Errorf("%s has no usable exchange history quoted in %s", pair, r.currency)
		}
		return newPriceHistory(prices), nil
	}))
	return load.(func() (priceHistory, error))()
}
