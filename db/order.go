package db

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Message represents a chat message document
type SocketResMsg struct {
	AccountId string
	TokenId   string
	Price     float64
	Content   string
	Timestamp uint64
}

// see ./utils/utils.go for more explanation the algo

func transfer(dbClient *MongoClient, orderDb OrderArr, order OrderEvent, execQty uint64) error {
	// transfer does not follow qty > or <, only direction i.e from who to who, only the qty amount(execQty) is needed
	// for buy order, it should be from OrderDb to orderPlacer
	// for sell order, should be from orderPlacer to orderDb

	// first default is for placer "BUY" order
	from := orderDb.account_id
	to := order.AccountId

	if order.OrderType == "SELL" {
		from = order.AccountId
		to = orderDb.account_id
	}

	if err := dbClient.TransferToken(from, to, order.Token, execQty); err != nil {
		return err // could push to an arr to run after
	}
	return nil
}

func greaterQty(dbClient *MongoClient, orderDb OrderArr, order OrderEvent, qty uint64, collectionName string, f func(string, SocketResMsg) error) error {
	// so qty of order placer >= qty of order in db, so we are filling order in db

	execQty := min(orderDb.qty, qty)
	if err := transfer(dbClient, orderDb, order, execQty); err != nil {
		return err // could push to an arr to run after
	}

	// update database to remove order since it is filled now
	if err := dbClient.DeleteOrder(orderDb._id, collectionName); err != nil {
		return err // could push to an arr to run after
	}
	// send socket to orderDb that position filled, cus placer qty was more
	f("filled_order", SocketResMsg{
		AccountId: orderDb.account_id,
		TokenId:   order.Token,
		Price:     orderDb.price,
		Content:   "filled",
		Timestamp: uint64(time.Now().UTC().UnixNano() / int64(1e6)),
	})

	if orderDb.qty == qty { // send to placer if qty is equal, so placer order was filled
		f("filled_order", SocketResMsg{
			AccountId: order.AccountId,
			TokenId:   order.Token,
			Price:     order.Price,
			Content:   "filled",
			Timestamp: uint64(time.Now().UTC().UnixNano() / int64(1e6)),
		})
	}
	return nil
}

func lesserQty(dbClient *MongoClient, orderDb OrderArr, order OrderEvent, qty uint64, collectionName string, f func(string, SocketResMsg) error) error {
	// so qty of order placer < qty of order in db, so we are filling order placer

	execQty := min(orderDb.qty, qty)
	if err := transfer(dbClient, orderDb, order, execQty); err != nil {
		return err // could push to an arr to run after
	}

	// no need to delete cus this order is just placed wasn't in db before
	// instead update seller order qty in db
	if err := dbClient.UpdateOrder(collectionName, orderDb._id, orderDb.qty-execQty); err != nil {
		return err
	}

	// send socket to placer that position filled, cus orderDb qty was more
	f("filled_order", SocketResMsg{
		AccountId: order.AccountId,
		TokenId:   order.Token,
		Price:     order.Price,
		Content:   "filled",
		Timestamp: uint64(time.Now().UTC().UnixNano() / int64(1e6)),
	})
	return nil
}

// for both sell and buy orders
func HandleOrder(dbClient *MongoClient, order OrderEvent, f func(string, SocketResMsg) error) error {

	// defaults for "BUY" orderType initially
	orderTargetType := "SELL" // the type the actual order.OrderType would target, e.g orderType "BUY" targets "SELL"
	order_sort := 1           // sorting form of order target
	gte_or_lte := "$gte"

	if order.OrderType == "SELL" {
		orderTargetType = "BUY"
		order_sort = -1
		gte_or_lte = "$lte"
	}

	collectionName := order.Token + "_" + orderTargetType
	firstOrderTime, firstOrderPriceDecimal, err := dbClient.FetchStartingOrder(collectionName, order_sort, order.Price)
	if err != nil && err.Error() != "no document match found for price, for fetchStartingOrder" {
		return err
	}
	fmt.Println("first/starting order data", firstOrderPriceDecimal, firstOrderTime)

	collection := dbClient.ReturnCollection(collectionName)
	streamFilter := bson.D{
		{Key: "price_decimal", Value: bson.D{{Key: gte_or_lte, Value: firstOrderPriceDecimal}}},
	}

	findOptions := options.Find().SetSort(bson.D{
		{Key: "price_decimal", Value: order_sort},
		{Key: "createdAt", Value: order_sort},
	})
	ctx := context.TODO()

	cursor, err := collection.Find(ctx, streamFilter, findOptions)
	if err != nil {
		return fmt.Errorf("failed to stream data: %v", err)
	}

	defer cursor.Close(ctx)

	qty := order.Qty
	price := order.Price
	zero := uint64(0)
	start := true
	priceSet := false
	totalQty := uint64(0)

	type Arr struct {
		OrderDb OrderArr
		Qty     uint64
	}

	greaterArr := make([]Arr, 0)
	lesserArr := make([]Arr, 0)

	for cursor.Next(ctx) {
		var order_db OrderDB
		if err := cursor.Decode(&order_db); err != nil {
			return fmt.Errorf("failed to stream out data: %v", err)
		}

		id := order_db.ID.Hex()

		orderDb := OrderArr{price: order_db.Price, qty: order_db.Qty, account_id: order_db.AccountId, _id: id, rem: false}
		fmt.Println("streamed data", orderDb.price, orderDb.qty, id, qty)

		if orderDb.price != order.Price && start { // if first is not same price, break
			cursor.Close(ctx)
			break
		}

		start = false
		execQty := min(orderDb.qty, qty)

		if qty >= orderDb.qty {
			greaterArr = append(greaterArr, Arr{OrderDb: orderDb, Qty: qty})
		} else {
			lesserArr = append(lesserArr, Arr{OrderDb: orderDb, Qty: qty})
		}

		totalQty += execQty
		priceSet = true
		price = orderDb.price

		qty -= execQty

		if qty <= zero {
			cursor.Close(ctx)
			break
		}
	}

	for _, item := range greaterArr {
		err = greaterQty(dbClient, item.OrderDb, order, item.Qty, collectionName, f)
		if err != nil {
			return err
		}
	}

	for _, item := range lesserArr {
		err = lesserQty(dbClient, item.OrderDb, order, item.Qty, collectionName, f)
		if err != nil {
			return err
		}
	}

	// do not use collectionName here, as BUY placed order should go to buy collection and SELL to sell
	if qty > 0 {
		if err := dbClient.PushOrder(OrderSingleDb{
			price:     float64(order.Price),
			qty:       qty,
			_id:       "",
			token:     order.Token,
			orderType: order.OrderType,
			accountId: order.AccountId,
		}, order.Decimal); err != nil {
			return err
		}
	}

	// update new toen price to db and
	// socket emit new price of token to all
	if priceSet {
		if err := dbClient.UpdateTokenPrice(order.Token, price, totalQty); err != nil {
			return err
		}

		f("new_price", SocketResMsg{
			AccountId: "",
			TokenId:   order.Token,
			Price:     price,
			Content:   "new_price",
			Timestamp: uint64(time.Now().UTC().UnixNano() / int64(1e6)),
		})
	}

	return nil
}
