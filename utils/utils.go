package utils

import (
	"os"

	"github.com/joho/godotenv"
)

func GetEnv(key string, fallback ...string) string {
	if err := godotenv.Load(); err != nil {
		return ""
	}
	if value, ok := os.LookupEnv(key); ok {
		return value
	}

	if len(fallback) > 0 {
		return fallback[0]
	}
	return ""
}

// For Buy Order
/*
when we place buy order, system should try to fill a corresponding sell order that matches it.
but sell order filling must follow a process i.e the lowest get filled first before proceeding to next

so it is possible the placed buy order does not match the current lowest sell order, will we do nothing?
No, we have to now try to find matching orders to fill the sell orders since the placed buy order didn't fit,
in other words loop through sell order from lowest and for each sell order, find buy orders that match it and fill it

this ideology is accurate and generalize, because,
now consider the case when the placed buy order matches the current lowest sell order,
if we have pushed this new placed buy order into a buy orders db,
then we can pick this lowest sell order and find its match in the buy db which will still return this placed buy order
hence it can still be seen as the lowest sell order finding its buy order in the db

*/

/*
	it is the process of filling sell orders from lowest that causes price to rise when huge buys are made
	e.g sell orders => [{qty:10,price:0.0023},{qty:5,price:0.0024}]
	if buy {qty:20,price:0.0023} is placed, since price is equal to first sell, a trade happens
	but the buy will take out the first sell cus 20 > 10, so the buy order is left with {qty:10,price:0.0023},
	to fill this buy order now cus trade has started on it, algo moves buy order to next sell order,
	buy order takes it out again cus 10 > 5, right now price becomes the new price 0.0024 showing increase due to high buy pressure,
	the process continues till no matching order (this case the buy order is pushed to db having a remaining balance) or buy order qty is 0
*/
