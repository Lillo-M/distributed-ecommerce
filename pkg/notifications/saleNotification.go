package notifications

type SaleNotification struct {
	 Category string
}

type ClientSaleNotification struct {
	ClientId string
	Sale     SaleNotification
}
