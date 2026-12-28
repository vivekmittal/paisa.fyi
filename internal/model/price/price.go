package price

import (
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/ananthakumaran/paisa/internal/config"
	"github.com/google/btree"
	"github.com/shopspring/decimal"
	log "github.com/sirupsen/logrus"
)

// Keep each six-column insert below SQLite's 999-variable limit on older builds.
const priceBatchSize = 150

type Price struct {
	ID            uint                 `gorm:"primaryKey" json:"id"`
	Date          time.Time            `json:"date"`
	CommodityType config.CommodityType `json:"commodity_type"`
	CommodityID   string               `json:"commodity_id"`
	CommodityName string               `gorm:"index" json:"commodity_name"`
	Value         decimal.Decimal      `json:"value"`
}

func (p Price) Less(o btree.Item) bool {
	return p.Date.Before(o.(Price).Date)
}

func DeleteAll(db *gorm.DB) error {
	err := db.Exec("DELETE FROM prices").Error
	if err != nil {
		return err
	}
	return nil
}

func UpsertAllByTypeAndName(db *gorm.DB, commodityType config.CommodityType, commodityName string, prices []*Price) error {
	return db.Transaction(func(tx *gorm.DB) error {
		previous := tx.Where("commodity_name = ?", commodityName)
		if commodityType == config.Unknown {
			previous = previous.Where("commodity_type = ?", config.Unknown)
		} else {
			previous = previous.Where("commodity_type != ?", config.Unknown)
		}
		// Fetched samples have no database IDs. Keep identical historical rows
		// and write only additions, corrections and removals on repeat syncs.
		var err error
		if len(prices) == 0 || hasExplicitID(prices) {
			err = previous.Delete(&Price{}).Error
		} else {
			prices, err = reconcileHistory(tx, previous, prices)
		}
		if err != nil {
			return err
		}

		if len(prices) == 0 {
			return nil
		}
		err = tx.CreateInBatches(prices, 5000).Error
		if err != nil && strings.Contains(err.Error(), "too many SQL variables") {
			return tx.CreateInBatches(prices, priceBatchSize).Error
		}
		return err
	})
}

func hasExplicitID(prices []*Price) bool {
	for _, p := range prices {
		if p.ID != 0 {
			return true
		}
	}
	return false
}

type sampleKey struct {
	date  time.Time
	kind  config.CommodityType
	code  string
	value string
}

func reconcileHistory(tx, previous *gorm.DB, prices []*Price) ([]*Price, error) {
	rows, err := previous.Model(&Price{}).Select("id, date, commodity_type, commodity_id, value").Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	// Keep a list per key so repeated samples on one date retain their multiplicity.
	wanted := make(map[sampleKey][]*Price, len(prices))
	for _, p := range prices {
		key := sampleKey{p.Date.UTC(), p.CommodityType, p.CommodityID, p.Value.String()}
		wanted[key] = append(wanted[key], p)
	}
	var stale []uint
	for rows.Next() {
		var id uint
		var key sampleKey
		if err := rows.Scan(&id, &key.date, &key.kind, &key.code, &key.value); err != nil {
			return nil, err
		}
		key.date = key.date.UTC()
		matches := wanted[key]
		if len(matches) == 0 {
			stale = append(stale, id)
			continue
		}
		matches[len(matches)-1].ID = id
		wanted[key] = matches[:len(matches)-1]
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for len(stale) > 0 {
		n := min(len(stale), 900)
		if err := tx.Delete(&Price{}, stale[:n]).Error; err != nil {
			return nil, err
		}
		stale = stale[n:]
	}
	var missing []*Price
	for _, p := range prices {
		if p.ID == 0 {
			missing = append(missing, p)
		}
	}
	return missing, nil
}

func UpsertAllByType(db *gorm.DB, commodityType config.CommodityType, prices []Price) {
	err := db.Transaction(func(tx *gorm.DB) error {
		err := tx.Delete(&Price{}, "commodity_type = ?", commodityType).Error
		if err != nil {
			return err
		}
		if len(prices) == 0 {
			return nil
		}
		return tx.CreateInBatches(prices, priceBatchSize).Error
	})

	if err != nil {
		log.Fatal(err)
	}
}
