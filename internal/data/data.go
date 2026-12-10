package data

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/dbaCT/go-mongo-archiver/internal/config"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

const (
	markCollection = "_archive_mark_"
	appName        = "go-mongo-archiver"
)

type Counter struct {
	C atomic.Int64
	R atomic.Int64
	U atomic.Int64
	D atomic.Int64
}

var (
	markF bson.M
	markD bson.M
)

func init() {
	markF = bson.M{"appName": appName}
	markD = bson.M{"appName": appName, "timestamp": time.Now().UnixMilli()}
}

func newMongoClient(ctx context.Context, hosts []string, username string, password string, authDB string) (client *mongo.Client, err error) {
	credential := options.Credential{
		AuthSource: authDB,
		Username:   username,
		Password:   password,
	}
	clientOptions := options.Client()
	clientOptions.SetHosts(hosts)
	clientOptions.SetAuth(credential)
	clientOptions.SetMaxPoolSize(2)
	clientOptions.SetMinPoolSize(2)
	clientOptions.SetConnectTimeout(3 * time.Second)
	clientOptions.SetAppName(appName)
	clientOptions.SetReadPreference(readpref.PrimaryPreferred())
	clientOptions.SetWriteConcern(writeconcern.Majority())
	if client, err = mongo.Connect(clientOptions); err != nil {
		return
	}
	ctxTimeout, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	err = client.Ping(ctxTimeout, nil)
	return
}

type Source interface {
	CheckMark(ctx context.Context) (exists bool, err error)
	Find(ctx context.Context, counter *Counter) (raws []bson.Raw, empty bool, err error)
	Delete(ctx context.Context, oids []bson.ObjectID, counter *Counter) (err error)
	Close(ctx context.Context)
}

func NewSource(ctx context.Context, config config.Source, workMode string) (source Source, err error) {
	client, e := newMongoClient(ctx, config.Hosts, config.Username, config.Password, config.AuthDB)
	if e != nil {
		err = e
		return
	}
	collection := client.Database(config.Database).Collection(config.Collection)

	findOpts := options.Find()
	findOpts.SetLimit(config.Limit)

	switch workMode {
	case "clean":
		findOpts.SetProjection(bson.M{"_id": 1})
		source = &DocDelete{
			client:      client,
			collection:  collection,
			filter:      config.Filter,
			findOptions: findOpts,
		}
	case "archive":
		if config.Delete {
			source = &DocDelete{
				client:      client,
				database:    config.Database,
				collection:  collection,
				filter:      config.Filter,
				findOptions: findOpts,
			}
		} else {
			findOpts.SetSort(bson.M{"_id": 1})
			source = &DocRemain{
				client:      client,
				database:    config.Database,
				collection:  collection,
				filter:      config.Filter,
				findOptions: findOpts,
				lastOID:     bson.ObjectID{},
			}
		}
	default:
		err = errors.New("invalid work mode")
	}

	return
}

type DocDelete struct {
	client      *mongo.Client
	database    string
	collection  *mongo.Collection
	filter      bson.M
	findOptions *options.FindOptionsBuilder
}

func (s *DocDelete) CheckMark(ctx context.Context) (exists bool, err error) {
	collection := s.client.Database(s.database).Collection(markCollection)
	count, e := collection.CountDocuments(ctx, markD)
	if e != nil {
		err = e
		return
	}
	if count != 0 {
		exists = true
	}
	return
}

func (s *DocDelete) Find(ctx context.Context, counter *Counter) (raws []bson.Raw, empty bool, err error) {
	cursor, e := s.collection.Find(ctx, s.filter, s.findOptions)
	if e != nil {
		err = e
		return
	}

	if err = cursor.All(ctx, &raws); err != nil {
		return
	}

	count := len(raws)
	if count == 0 {
		empty = true
		return
	}

	counter.R.Add(int64(count))

	return
}

func (s *DocDelete) Delete(ctx context.Context, oids []bson.ObjectID, counter *Counter) (err error) {
	result, e := s.collection.DeleteMany(ctx, bson.M{"_id": bson.M{"$in": oids}})
	if e != nil {
		err = e
		return
	}
	counter.D.Add(result.DeletedCount)
	return
}

func (s *DocDelete) Close(ctx context.Context) {
	ctxTimeout, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_ = s.client.Disconnect(ctxTimeout)
}

type DocRemain struct {
	client      *mongo.Client
	database    string
	collection  *mongo.Collection
	filter      bson.M
	findOptions *options.FindOptionsBuilder
	lastOID     bson.ObjectID
}

func (s *DocRemain) CheckMark(ctx context.Context) (exists bool, err error) {
	collection := s.client.Database(s.database).Collection(markCollection)
	count, e := collection.CountDocuments(ctx, markD)
	if e != nil {
		err = e
		return
	}
	if count != 0 {
		exists = true
	}
	return
}

func (s *DocRemain) Find(ctx context.Context, counter *Counter) (raws []bson.Raw, empty bool, err error) {
	filter := s.filter
	// 查询条件需重构，按主键分片读取，本轮的下限是前轮的上限
	if !s.lastOID.IsZero() {
		filter = bson.M{
			"$and": bson.A{
				s.filter,
				bson.M{"_id": bson.M{"$gt": s.lastOID}},
			},
		}
	}

	cursor, e1 := s.collection.Find(ctx, filter, s.findOptions)
	if e1 != nil {
		err = e1
		return
	}

	if err = cursor.All(ctx, &raws); err != nil {
		return
	}

	count := len(raws)
	if count == 0 {
		empty = true
		return
	}

	counter.R.Add(int64(count))

	lastOID, e2 := getObjectID(raws[count-1])
	if e2 != nil {
		err = e2
		return
	}
	s.lastOID = lastOID

	return
}

func (s *DocRemain) Delete(_ context.Context, _ []bson.ObjectID, _ *Counter) (_ error) {
	return
}

func (s *DocRemain) Close(ctx context.Context) {
	ctxTimeout, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_ = s.client.Disconnect(ctxTimeout)
}

type Target interface {
	InsertMark(ctx context.Context) (err error)
	Write(ctx context.Context, raws []bson.Raw, counter *Counter) (oids []bson.ObjectID, err error)
	Close(ctx context.Context)
}

func NewTarget(ctx context.Context, config config.Target, workMode string) (target Target, err error) {
	switch workMode {
	case "clean":
		target = &Noop{}
	case "archive":
		switch config.Type {
		case "file":
			if err = os.MkdirAll(config.Path, 0755); err != nil {
				return
			}
			file, e := os.OpenFile(filepath.Join(config.Path, config.FileName), os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
			if e != nil {
				err = e
				return
			}
			var valueWriter bson.ValueWriter
			switch config.Format {
			case "bson":
				valueWriter = bson.NewDocumentWriter(file)
			case "json":
				valueWriter = bson.NewExtJSONValueWriter(file, true, false)
			default:
				err = errors.New("invalid target format")
				return
			}
			target = &File{
				file:    file,
				encoder: bson.NewEncoder(valueWriter),
			}

		case "mongo":
			client, e := newMongoClient(ctx, config.Hosts, config.Username, config.Password, config.AuthDB)
			if e != nil {
				err = e
				return
			}
			collection := client.Database(config.Database).Collection(config.Collection)
			target = &Mongo{
				client:     client,
				collection: collection,
				database:   config.Database,
				writeMode:  config.WriteMode,
			}

		default:
			err = errors.New("invalid target type")
		}

	default:
		err = errors.New("invalid work mode")
	}

	return
}

type File struct {
	file    *os.File
	encoder *bson.Encoder
}

func (t *File) InsertMark(_ context.Context) (_ error) {
	return
}

func (t *File) Write(_ context.Context, raws []bson.Raw, counter *Counter) (oids []bson.ObjectID, err error) {
	for _, raw := range raws {
		oid, e := getObjectID(raw)
		if e != nil {
			err = e
			return
		}
		oids = append(oids, oid)
		if err = t.encoder.Encode(raw); err != nil {
			return
		}
		counter.C.Add(1)
	}
	err = t.file.Sync()
	return
}

func (t *File) Close(_ context.Context) {
	_ = t.file.Close()
}

type Mongo struct {
	client     *mongo.Client
	collection *mongo.Collection
	database   string
	writeMode  string
}

func (t *Mongo) InsertMark(ctx context.Context) (err error) {
	collection := t.client.Database(t.database).Collection(markCollection)
	opts := options.UpdateOne().SetUpsert(true)
	_, err = collection.UpdateOne(ctx, markF, bson.M{"$set": markD}, opts)
	return
}

func (t *Mongo) Write(ctx context.Context, raws []bson.Raw, counter *Counter) (oids []bson.ObjectID, err error) {
	opts := options.BulkWrite()

	var models []mongo.WriteModel
	for _, raw := range raws {
		oid, e := getObjectID(raw)
		if e != nil {
			err = e
			return
		}
		oids = append(oids, oid)
		switch t.writeMode {
		case "upsert":
			model := mongo.NewReplaceOneModel()
			model.SetFilter(bson.M{"_id": oid})
			model.SetUpsert(true)
			model.SetReplacement(raw)
			models = append(models, model)
		case "insert", "ignore":
			model := mongo.NewInsertOneModel()
			model.SetDocument(raw)
			models = append(models, model)
		}
	}

	switch t.writeMode {
	case "insert": // 直接插入，任何报错就退出
		opts.SetOrdered(true)
		result, e := t.collection.BulkWrite(ctx, models, opts)
		if e != nil {
			err = e
			return
		}
		counter.C.Add(result.InsertedCount)

	case "upsert": // 按主键判断，有则更新，无则插入
		opts.SetOrdered(false)
		result, e := t.collection.BulkWrite(ctx, models, opts)
		if e != nil {
			err = e
			return
		}
		counter.C.Add(result.UpsertedCount)
		counter.U.Add(result.ModifiedCount)

	case "ignore": // 主键冲突时跳过
		opts.SetOrdered(false)
		result, e := t.collection.BulkWrite(ctx, models, opts)
		if e == nil {
			counter.C.Add(result.InsertedCount)
			return
		}

		var bulkWriteException mongo.BulkWriteException
		if ok := errors.As(e, &bulkWriteException); !ok {
			err = e
			return
		}

		if bulkWriteException.WriteConcernError != nil {
			err = bulkWriteException.WriteConcernError
			return
		}

		for _, writeError := range bulkWriteException.WriteErrors {
			if writeError.Code != 11000 {
				err = writeError
				return
			}
		}
		counter.C.Add(result.InsertedCount)
	}

	return
}

func (t *Mongo) Close(ctx context.Context) {
	ctxTimeout, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_ = t.client.Disconnect(ctxTimeout)
}

type Noop struct{}

func (t *Noop) InsertMark(_ context.Context) (_ error) {
	return
}

func (t *Noop) Write(_ context.Context, raws []bson.Raw, _ *Counter) (oids []bson.ObjectID, err error) {
	for _, raw := range raws {
		oid, e := getObjectID(raw)
		if e != nil {
			err = e
			return
		}
		oids = append(oids, oid)
	}
	return
}

func (t *Noop) Close(_ context.Context) {}

// 获取文档的 ObjectID
func getObjectID(raw bson.Raw) (oid bson.ObjectID, err error) {
	val, e := raw.LookupErr("_id")
	if e != nil {
		err = e
		return
	}
	var ok bool
	if oid, ok = val.ObjectIDOK(); !ok {
		err = errors.New("_id must be an ObjectID")
		return
	}
	return
}
