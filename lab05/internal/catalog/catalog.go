// Package catalog — справочные данные магазина: товары, цены, склады, города.
//
// Данные вычисляются из номера товара, поэтому все три сервиса и генератор
// нагрузки видят один и тот же каталог без общей базы.
package catalog

import (
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
)

// Products — число товаров: sku-001 … sku-200.
const Products = 200

// Warehouses — склады в порядке убывания запасов.
var Warehouses = []string{"msk", "spb", "ekb"}

// Cities — города доставки и склады, из которых в них везут, в порядке
// предпочтения, с числом дней в пути.
var Cities = map[string][]Route{
	"moscow":      {{"msk", 1}, {"spb", 2}, {"ekb", 3}},
	"spb":         {{"spb", 1}, {"msk", 2}, {"ekb", 4}},
	"kazan":       {{"msk", 2}, {"ekb", 2}, {"spb", 3}},
	"ekb":         {{"ekb", 1}, {"msk", 3}, {"spb", 4}},
	"novosibirsk": {{"ekb", 3}, {"msk", 5}, {"spb", 6}},
	"samara":      {{"msk", 2}, {"ekb", 3}, {"spb", 3}},
	"perm":        {{"ekb", 2}, {"msk", 3}, {"spb", 4}},
	"sochi":       {{"msk", 3}, {"spb", 4}, {"ekb", 5}},
}

// CityNames — города в постоянном порядке.
var CityNames = []string{"moscow", "spb", "kazan", "ekb", "novosibirsk", "samara", "perm", "sochi"}

// Route — склад и срок доставки из него.
type Route struct {
	Warehouse string
	Days      int
}

// SKU возвращает код товара с номером n, начиная с 1.
func SKU(n int) string { return fmt.Sprintf("sku-%03d", n) }

// Known сообщает, есть ли товар в каталоге.
func Known(sku string) bool {
	n, ok := number(sku)
	return ok && n >= 1 && n <= Products
}

// Price — цена товара в рублях.
func Price(sku string) int {
	return 100 + int(hash(sku, "price")%9900)
}

// Available — остаток товара на складе, от 0 до 20.
func Available(sku, warehouse string) int {
	return int(hash(sku, warehouse) % 21)
}

func number(sku string) (int, bool) {
	rest, ok := strings.CutPrefix(sku, "sku-")
	if !ok || len(rest) != 3 {
		return 0, false
	}
	n, err := strconv.Atoi(rest)
	return n, err == nil
}

func hash(parts ...string) uint32 {
	h := fnv.New32a()
	for _, p := range parts {
		_, _ = h.Write([]byte(p))
		_, _ = h.Write([]byte{0})
	}
	return h.Sum32()
}
