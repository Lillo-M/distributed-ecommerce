package events

type SaleEvent int

const (
	SaleCategoryA SaleEvent = iota
	SaleCategoryB
	SaleCategoryC
	SaleInterest
	SaleNotification
)

var saleEventName = map[SaleEvent]string{
	SaleCategoryA:    "Sale.Category.A",
	SaleCategoryB:    "Sale.Category.B",
	SaleCategoryC:    "Sale.Category.C",
	SaleInterest:     "Sale.Interest",
	SaleNotification: "Sale.Notification",
}

func (sale SaleEvent) String() string {
	return saleEventName[sale]
}
