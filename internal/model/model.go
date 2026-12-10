package model

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ananthakumaran/paisa/internal/config"
	"github.com/ananthakumaran/paisa/internal/ledger"
	"github.com/ananthakumaran/paisa/internal/model/cache"
	"github.com/ananthakumaran/paisa/internal/model/cii"
	"github.com/ananthakumaran/paisa/internal/model/commodity"
	mutualfundModel "github.com/ananthakumaran/paisa/internal/model/mutualfund/scheme"
	npsModel "github.com/ananthakumaran/paisa/internal/model/nps/scheme"
	"github.com/ananthakumaran/paisa/internal/model/portfolio"
	"github.com/ananthakumaran/paisa/internal/model/posting"
	"github.com/ananthakumaran/paisa/internal/model/price"
	"github.com/ananthakumaran/paisa/internal/scraper/india"
	"github.com/ananthakumaran/paisa/internal/scraper/mutualfund"
	log "github.com/sirupsen/logrus"
	"gorm.io/gorm"
)

func AutoMigrate(db *gorm.DB) {
	db.AutoMigrate(&npsModel.Scheme{})
	db.AutoMigrate(&mutualfundModel.Scheme{})
	db.AutoMigrate(&posting.Posting{})
	db.AutoMigrate(&price.Price{})
	db.AutoMigrate(&portfolio.Portfolio{})
	db.AutoMigrate(&cii.CII{})
	db.AutoMigrate(&cache.Cache{})
}

func SyncJournal(db *gorm.DB) (string, error) {
	AutoMigrate(db)
	log.Info("Syncing transactions from journal")

	errors, _, err := ledger.Cli().ValidateFile(config.GetJournalPath())
	if err != nil {

		if len(errors) == 0 {
			return err.Error(), err
		}

		var message string
		for _, error := range errors {
			message += error.String() + "\n\n"
		}
		return strings.TrimRight(message, "\n"), err
	}

	prices, err := ledger.Cli().Prices(config.GetJournalPath())
	if err != nil {
		return err.Error(), err
	}

	price.UpsertAllByType(db, config.Unknown, prices)

	postings, err := ledger.Cli().Parse(config.GetJournalPath(), prices)
	if err != nil {
		return err.Error(), err
	}
	posting.UpsertAll(db, postings)

	return "", nil
}

func SyncCommodities(db *gorm.DB) ([]string, error) {
	conf := config.GetConfig()
	commodities, err := conf.OrderedPriceCommodities()
	if err != nil {
		return nil, err
	}

	AutoMigrate(db)
	log.Info("Fetching commodities price history")

	// The configuration is topologically ordered. Sources at the same depth
	// can fetch together after their quote currencies have committed.
	depths := make(map[string]int)
	var levels [][]config.Commodity
	dependencies := make(map[string]bool)
	for _, c := range commodities {
		depth := 0
		if quote := c.Price.QuoteCommodity(conf.DefaultCurrency); quote != conf.DefaultCurrency {
			depth = depths[quote] + 1
			dependencies[quote] = true
		}
		depths[c.Name] = depth
		if depth == len(levels) {
			levels = append(levels, nil)
		}
		levels[depth] = append(levels[depth], c)
	}

	refresh := priceRefresh{currency: conf.DefaultCurrency, histories: make(map[string]priceHistory)}
	var warnings []string
	var failures []error
	var fetchTime, storeTime time.Duration
	for _, level := range levels {
		start := time.Now()
		results := refresh.fetchLevel(level)
		fetchTime += time.Since(start)
		start = time.Now()
		err := db.Transaction(func(tx *gorm.DB) error {
			for i, result := range results {
				c := level[i]
				if result.gap.Count > 0 {
					warning := fmt.Sprintf("%s: %s", c.Name, result.gap)
					warnings = append(warnings, warning)
					log.Warn(warning)
				}
				err := result.err
				if err == nil {
					// The nested transaction rolls back just this source on failure.
					err = price.UpsertAllByTypeAndName(tx, c.Type, c.Name, result.prices)
				}
				if err != nil {
					failure := fmt.Errorf("%s: %w", c.Name, err)
					failures = append(failures, failure)
					log.Error(failure)
					continue
				}
				if dependencies[c.Name] {
					refresh.histories[c.Name] = newPriceHistory(result.prices)
				}
			}
			return nil
		})
		storeTime += time.Since(start)
		if err != nil {
			failures = append(failures, err)
			break
		}
	}
	log.Infof("Commodity refresh: fetch and normalize %s, database %s", fetchTime, storeTime)
	return warnings, errors.Join(failures...)
}

func SyncCII(db *gorm.DB) error {
	AutoMigrate(db)
	log.Info("Fetching taxation related info")
	ciis, err := india.GetCostInflationIndex()
	if err != nil {
		log.Error(err)
		return fmt.Errorf("Failed to fetch CII: %w", err)
	}
	cii.UpsertAll(db, ciis)
	return nil
}

func SyncPortfolios(db *gorm.DB) error {
	db.AutoMigrate(&portfolio.Portfolio{})
	log.Info("Fetching commodities portfolio")
	commodities := commodity.FindByType(config.MutualFund)
	for _, commodity := range commodities {
		if commodity.Price.Provider != "in-mfapi" && commodity.Price.Provider != "com-finbodhi-mutualfund" {
			continue
		}

		name := commodity.Name
		log.Info("Fetching portfolio for ", name)
		portfolios, err := mutualfund.GetPortfolio(commodity.Price.Code, commodity.Name)

		if err != nil {
			log.Error(err)
			return fmt.Errorf("Failed to fetch portfolio for %s: %w", name, err)
		}

		portfolio.UpsertAll(db, commodity.Type, commodity.Price.Code, portfolios)
	}
	return nil
}
