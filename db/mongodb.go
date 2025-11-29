package db

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

type MongoClient struct {
	client *mongo.Client
}

// since the token will have a price that changes at any instant, just hold qty only
// in front end, multiply this qty with price of token then,
// best beleive noone can hold more than a 2 billion amount of a token
// (2.1e^9 for int as int => int32, but uint32 is 4.2e9) per user
type UserToken struct {
	token      string `bson:"token"`
	balanceQty uint64 `bson:"balance_qty"`
}

type User struct {
	ID     bson.ObjectID `bson:"_id,omitempty"`
	Name   string        `bson:"name"`
	Email  string        `bson:"email"`
	Tokens []UserToken   `bson:"tokens"`
}

type OrderDB struct {
	ID           bson.ObjectID `bson:"_id,omitempty"`
	Price        float64       `bson:"price"`
	Qty          uint64        `bson:"qty"`
	AccountId    string        `bson:"account_id"`
	PriceDecimal uint64        `bson:"price_decimal"`
	CreatedAt    uint64        `bson:"createdAt"`
}

type OrderSingleDb struct {
	price     float64
	qty       uint64
	_id       string
	token     string
	orderType string
	accountId string
}

type OrderEvent struct {
	OrderType string
	Price     float64
	Token     string
	Qty       uint64
	Decimal   int
	AccountId string
}

type OrderArr struct {
	price      float64
	qty        uint64
	_id        string
	rem        bool
	account_id string
}

func NewMongoClient(uri string) (*MongoClient, error) {
	// fmt.Println(uri)
	serverAPI := options.ServerAPI(options.ServerAPIVersion1)
	opts := options.Client().ApplyURI(uri).SetServerAPIOptions(serverAPI)
	client, err := mongo.Connect(opts)
	if err != nil {
		return nil, fmt.Errorf("error connectiong to MongoDB: %s", err)
	}

	// defer func() {
	// 	if err = client.Disconnect(context.TODO()); err != nil {
	// 		panic(err)
	// 	}
	// }()

	// Sends a ping to confirm a successful connection

	// Send a ping to confirm a successful connection
	if err := client.Ping(context.TODO(), readpref.Primary()); err != nil {
		panic(err)
	}
	fmt.Println("Pinged your deployment. You successfully connected to MongoDB!")

	return &MongoClient{client: client}, nil
}

func (db *MongoClient) Disconnect() error {
	if db.client != nil {
		return db.client.Disconnect(context.TODO())
	}
	return nil
}

func ServerDisconnect(db MongoClient) error {
	if db.client != nil {
		return db.client.Disconnect(context.TODO())
	}
	return nil
}

// func cleanUp(cancelCtx context.CancelFunc, cursor *mongo.Cursor, ctx context.Context) {
// 	cancelCtx()
// 	cursor.Close(ctx)
// }

func (db *MongoClient) ReturnCollection(collectionName string) *mongo.Collection {
	return db.client.Database("open-field").Collection(collectionName)
}

func (db *MongoClient) FetchStartingOrder(collectionName string, sort_order int, price float64) (uint64, uint64, error) {
	collection := db.client.Database("open-field").Collection(collectionName)

	// ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	filter := bson.D{{Key: "price", Value: price}}

	findOptions := options.FindOne().SetSort(bson.D{
		{Key: "createdAt", Value: sort_order},
	})

	type OrderDB1 struct {
		ID           bson.ObjectID `bson:"_id,omitempty"`
		Price        float64       `bson:"price"`
		Qty          uint64        `bson:"qty"`
		AccountId    string        `bson:"account_id"`
		CreatedAt    uint64        `bson:"createdAt,omitempty"`
		PriceDecimal uint64        `bson:"price_decimal"`
	}

	var order OrderDB1
	err := collection.FindOne(context.TODO(), filter, findOptions).Decode(&order)

	if err == mongo.ErrNoDocuments {
		return 0, 0, fmt.Errorf("no document match found for price, for fetchStartingOrder")
	} else if err != nil {
		return 0, 0, fmt.Errorf("failed to fetch, for fetchStartingOrder: %v", err)
	}

	return order.CreatedAt, order.PriceDecimal, nil
}

func (db *MongoClient) UpdateOrder(collectionName string, _id string, qty uint64) error {
	collection := db.client.Database("open-field").Collection(collectionName)

	id, err := bson.ObjectIDFromHex(_id)
	if err != nil {
		return fmt.Errorf("error parsing string ID to objectID for updateOrder: %v", err)
	}

	filter := bson.D{{Key: "_id", Value: id}}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "qty", Value: qty}}}}

	_, err = collection.UpdateOne(context.TODO(), filter, update)
	if err != nil {
		return fmt.Errorf("error upserting document for updateOrder: %v", err)
	}

	fmt.Println("updated id", id, collectionName)

	return nil
}

func (db *MongoClient) PushOrder(order OrderSingleDb, decimal int) error {
	// ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second) // giving every operation 5secs max, put in insertOne and CreateOne
	collection := db.client.Database("open-field").Collection(order.token + "_" + order.orderType)

	sort_order := -1 // desc by default for BUY
	if order.orderType == "SELL" {
		sort_order = 1
	}

	indexModel := mongo.IndexModel{
		Keys: bson.D{{Key: "price_decimal", Value: sort_order}, {Key: "createdAt", Value: sort_order}},
	}

	_, err := collection.Indexes().CreateOne(context.TODO(), indexModel)
	if err != nil {
		return fmt.Errorf("error creating sorted index for pushOrder: %v", err)
	}

	// price_index := uint64(order.price*float64(decimal)) + uint64(time.Now().UTC().UnixNano()/int64(1e6))
	price_decimal := uint64(order.price * float64(decimal))
	createdAt := uint64(time.Now().UTC().UnixNano() / int64(1e6))

	doc := OrderDB{Price: order.price, Qty: order.qty, PriceDecimal: price_decimal, AccountId: order.accountId, CreatedAt: createdAt}
	if _, err := collection.InsertOne(context.TODO(), doc); err != nil {
		return fmt.Errorf("error upserting document for pushOrder: %v", err)
	}

	return nil
}

func (db *MongoClient) DeleteOrder(orderId string, collectionName string) error {
	collection := db.client.Database("open-field").Collection(collectionName)

	id, err := bson.ObjectIDFromHex(orderId)
	if err != nil {
		return fmt.Errorf("error parsing string ID to objectID for deleteOrder: %v", err)
	}

	filter := bson.D{{Key: "_id", Value: id}}

	_, err = collection.DeleteOne(context.TODO(), filter)
	if err != nil {
		return fmt.Errorf("error upserting document for deleteOrder: %v", err)
	}

	fmt.Println("deleted id", id, collectionName)

	return nil
}

func userTransfer(collection *mongo.Collection, accountId string, token string, qtyAmount uint64, op string) error {
	objectId, err := bson.ObjectIDFromHex(accountId)
	if err != nil {
		return fmt.Errorf("error parsing string ID to objectID for userTransfer: %v", err)
	}

	filter := bson.D{{Key: "_id", Value: objectId}}

	var user User
	err = collection.FindOne(context.TODO(), filter).Decode(&user)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return fmt.Errorf("no document found with id for userTransfer: %v", accountId)
		}
		return fmt.Errorf("error finding document for userTransfer: %v", err)
	}

	done := false
	userTokens := make([]bson.D, 0)
	for _, userToken := range user.Tokens {
		if userToken.token == token {
			if op == "sub" {
				userToken.balanceQty -= qtyAmount
			} else {
				userToken.balanceQty += qtyAmount
			}
			done = true
		}

		if userToken.balanceQty > 0 {
			userTokens = append(userTokens, bson.D{{Key: "token", Value: userToken.token}, {Key: "balance_qty", Value: userToken.balanceQty}})
		}

	}

	if !done && op == "add" {
		userTokens = append(userTokens, bson.D{{Key: "token", Value: token}, {Key: "balance_qty", Value: qtyAmount}})
	}

	update := bson.D{{Key: "$set", Value: bson.D{{Key: "tokens", Value: userTokens}}}}
	if _, err := collection.UpdateOne(context.TODO(), filter, update); err != nil {
		return fmt.Errorf("error updating document for userTransfer: %v", err)
	}

	return nil
}

func (db *MongoClient) TransferToken(fromAccountId string, toAccountId string, token string, qtyAmount uint64) error {
	collection := db.client.Database("open-field").Collection("users")

	if err := userTransfer(collection, fromAccountId, token, qtyAmount, "sub"); err != nil {
		return fmt.Errorf("error transfering from from-user: %v", err)
	}

	if err := userTransfer(collection, toAccountId, token, qtyAmount, "add"); err != nil {
		return fmt.Errorf("error transfering to to-user: %v", err)
	}

	return nil
}

/* TOKEN UPDATE FOR ANALYTICS DATA CHANGES */

type TokenChange struct {
	timestampInSec int64   `bson:"time"`
	change         float64 `bson:"change"`
	price          float64 `bson:"price"`
}

type Token struct {
	ID               bson.ObjectID `bson:"_id,omitempty"`
	Name             string        `bson:"name"`
	Price            float64       `bson:"price"`
	TotalSupply      uint64        `bson:"total_supply"` //for fdv = total_supply * current_price
	CreatorAccountId string        `bson:"creator_account_id"`
	Onehr            TokenChange   `bson:"one_hr"`
	OneDay           TokenChange   `bson:"one_day"`
	ThirtyDays       TokenChange   `bson:"thirty_days"`
	Volume           uint64        `bson:"volume_cnt"`
	OneDayVolume     uint64        `bson:"one_day_volume"` // for volume = total quantities of a token traded in 1 day
	CreatedAt        bson.DateTime `bson:"createdAt"`
}

func timeDiff(date int64, today int64) int {
	lstDay := time.Unix(date, 0) // both date and today are in seconds
	toDay := time.Unix(today, 0)
	diffHrs := int(toDay.Sub(lstDay).Hours())
	return diffHrs
}

func changeUpdate(token *Token, newPrice float64) {
	newTime := time.Now().Unix() // in seconds int64
	if thirtyDayDiff := timeDiff(token.ThirtyDays.timestampInSec, newTime); (thirtyDayDiff / 24) > 29 {
		change := (newPrice - token.ThirtyDays.price) / token.ThirtyDays.price * float64(100)
		token.ThirtyDays = TokenChange{timestampInSec: newTime, change: change, price: newPrice}
	}
	if oneDayDiff := timeDiff(token.OneDay.timestampInSec, newTime); (oneDayDiff / 24) > 0 {
		change := (newPrice - token.OneDay.price) / token.OneDay.price * float64(100)
		token.OneDay = TokenChange{timestampInSec: newTime, change: change, price: newPrice}
		// volume update
		token.OneDayVolume = token.Volume
		token.Volume = 0
	}
	if oneHrDiff := timeDiff(token.Onehr.timestampInSec, newTime); oneHrDiff > 0 {
		change := (newPrice - token.Onehr.price) / token.Onehr.price * float64(100)
		token.Onehr = TokenChange{timestampInSec: newTime, change: change, price: newPrice}
	}
}

func (db *MongoClient) UpdateTokenPrice(tokenName string, newPrice float64, totalQtyTraded uint64) error {
	collection := db.client.Database("open-field").Collection("tokens")

	filter := bson.D{{Key: "name", Value: tokenName}}

	var token Token
	err := collection.FindOne(context.TODO(), filter).Decode(&token)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return fmt.Errorf("no document found with token id for UpdateTokenPrice: %v", tokenName)
		}
		return fmt.Errorf("error finding document for UpdateTokenPrice: %v", err)
	}

	token.Price = newPrice
	token.Volume += totalQtyTraded
	changeUpdate(&token, newPrice)

	updateTokenData := bson.D{{Key: "$set", Value: bson.D{
		{Key: "price", Value: token.Price},
		{Key: "volume_cnt", Value: token.Volume},
		{Key: "one_hr", Value: bson.D{
			{Key: "time", Value: token.Onehr.timestampInSec},
			{Key: "change", Value: token.Onehr.change},
			{Key: "price", Value: token.Onehr.price},
		}},
		{Key: "one_day", Value: bson.D{
			{Key: "time", Value: token.OneDay.timestampInSec},
			{Key: "change", Value: token.OneDay.change},
			{Key: "price", Value: token.OneDay.price},
		}},
		{Key: "thirty_days", Value: bson.D{
			{Key: "time", Value: token.ThirtyDays.timestampInSec},
			{Key: "change", Value: token.ThirtyDays.change},
			{Key: "price", Value: token.ThirtyDays.price},
		}},
	}}}

	if _, err := collection.UpdateOne(context.TODO(), filter, updateTokenData); err != nil {
		return fmt.Errorf("error updating document for updateTokenData: %v", err)
	}

	update := bson.D{
		{Key: "$push", Value: bson.D{
			{Key: "prices_data", Value: bson.D{
				{Key: "price", Value: newPrice},
				{Key: "timestamp", Value: uint64(time.Now().UTC().UnixNano() / int64(time.Millisecond))},
			}},
		}},
	}

	tokenPriceCollection := db.client.Database("open-field").Collection("token-prices")
	if _, err := tokenPriceCollection.UpdateOne(context.TODO(), filter, update); err != nil {
		return fmt.Errorf("error updating document for update: %v", err)
	}

	return nil
}
