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

type Source interface {
	ChkMark(ctx context.Context) (exists bool, err error)
	Find(ctx context.Context, counter *Counter) (raws []bson.Raw, empty bool, err error)
	Delete(ctx context.Context, oids []bson.ObjectID, counter *Counter) (err error)
	Close(ctx context.Context)
}

func NewSource(config config.Source, workMode string) (source Source, err error) {
	client, e := mongo.Connect(options.Client().ApplyURI(config.URI))
	if e != nil {
		err = e
		return
	}

	findOpts := options.Find()
	findOpts.SetLimit(config.Limit)

	switch workMode {
	case "clean":
		findOpts.SetProjection(bson.M{"_id": 1})
		source = &DocDelete{
			client:      client,
			database:    config.Database,
			collection:  config.Collection,
			filter:      config.Filter,
			findOptions: findOpts,
		}
		return
	case "archive":
		if config.Delete {
			source = &DocDelete{
				client:      client,
				database:    config.Database,
				collection:  config.Collection,
				filter:      config.Filter,
				findOptions: findOpts,
			}
			return
		}
		findOpts.SetSort(bson.M{"_id": 1})
		source = &DocRemain{
			client:      client,
			database:    config.Database,
			collection:  config.Collection,
			filter:      config.Filter,
			findOptions: findOpts,
			lastOID:     bson.ObjectID{},
		}
		return
	default:
		err = errors.New("invalid work mode")
		return
	}
}

type DocDelete struct {
	client      *mongo.Client
	database    string
	collection  string
	filter      bson.M
	findOptions *options.FindOptionsBuilder
}

func (s *DocDelete) ChkMark(ctx context.Context) (exists bool, err error) {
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
	cursor, e := s.client.Database(s.database).Collection(s.collection).Find(ctx, s.filter, s.findOptions)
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
	result, e := s.client.Database(s.database).Collection(s.collection).DeleteMany(ctx, bson.M{"_id": bson.M{"$in": oids}})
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
	collection  string
	filter      bson.M
	findOptions *options.FindOptionsBuilder
	lastOID     bson.ObjectID
}

func (s *DocRemain) ChkMark(ctx context.Context) (exists bool, err error) {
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

	cursor, e1 := s.client.Database(s.database).Collection(s.collection).Find(ctx, filter, s.findOptions)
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
	GenMark(ctx context.Context) (err error)
	Write(ctx context.Context, raws []bson.Raw, counter *Counter) (oids []bson.ObjectID, err error)
	Close(ctx context.Context)
}

func NewTarget(config config.Target, workMode string) (target Target, err error) {
	switch workMode {
	case "clean":
		target = &Noop{}
		return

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
			return

		case "mongo":
			client, e := mongo.Connect(options.Client().ApplyURI(config.URI))
			if e != nil {
				err = e
				return
			}
			target = &Mongo{
				client:     client,
				database:   config.Database,
				collection: config.Collection,
				writeMode:  config.WriteMode,
			}
			return

		default:
			err = errors.New("invalid target type")
			return
		}

	default:
		err = errors.New("invalid work mode")
		return
	}
}

type File struct {
	file    *os.File
	encoder *bson.Encoder
}

func (t *File) GenMark(_ context.Context) (_ error) {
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
	database   string
	collection string
	writeMode  string
}

func (t *Mongo) GenMark(ctx context.Context) (err error) {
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

	collection := t.client.Database(t.database).Collection(t.collection)
	switch t.writeMode {
	case "insert": // 直接插入，任何报错就退出
		opts.SetOrdered(true)
		result, e := collection.BulkWrite(ctx, models, opts)
		if e != nil {
			err = e
			return
		}
		counter.C.Add(result.InsertedCount)

	case "upsert": // 按主键判断，有则更新，无则插入
		opts.SetOrdered(false)
		result, e := collection.BulkWrite(ctx, models, opts)
		if e != nil {
			err = e
			return
		}
		counter.C.Add(result.UpsertedCount)
		counter.U.Add(result.ModifiedCount)

	case "ignore": // 主键冲突时跳过
		opts.SetOrdered(false)
		result, e := collection.BulkWrite(ctx, models, opts)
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

func (t *Noop) GenMark(_ context.Context) (_ error) {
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
