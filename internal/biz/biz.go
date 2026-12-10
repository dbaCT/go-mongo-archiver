package biz

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/dbaCT/go-mongo-archiver/internal/config"
	"github.com/dbaCT/go-mongo-archiver/internal/data"
	"github.com/dbaCT/go-mongo-archiver/internal/log"
)

func Run(ctx context.Context, flags *config.Flags) (err error) {
	source, e1 := data.NewSource(ctx, flags.Source, flags.WorkMode)
	if e1 != nil {
		err = e1
		return
	}
	defer source.Close(ctx)

	target, e2 := data.NewTarget(ctx, flags.Target, flags.WorkMode)
	if e2 != nil {
		err = e2
		return
	}
	defer target.Close(ctx)

	if flags.Source.Database == flags.Target.Database && flags.Source.Collection == flags.Target.Collection {
		if err = target.InsertMark(ctx); err != nil {
			return
		}
		exists, e := source.CheckMark(ctx)
		if e != nil {
			err = e
			return
		}
		if exists {
			err = errors.New("source object can not be used as target object")
			return
		}
	}

	counter := new(data.Counter)

	ticker := time.NewTicker(flags.Progress)
	defer ticker.Stop()
	go func() {
		for {
			select {
			case <-ticker.C:
				log.Info("in progress", "database", flags.Source.Database, "collection", flags.Source.Collection, "srcSelects", counter.R.Load(), "tgtInserts", counter.C.Load(), "tgtUpdates", counter.U.Load(), "srcDeletes", counter.D.Load())
			case <-ctx.Done():
				return
			}
		}
	}()

	log.Info(fmt.Sprintf("start to %s documents", flags.WorkMode), "database", flags.Source.Database, "collection", flags.Source.Collection)
	message := fmt.Sprintf("%s completed", flags.WorkMode)
	defer func() {
		if err != nil {
			return
		}
		log.Info(message, "database", flags.Source.Database, "collection", flags.Source.Collection, "srcSelects", counter.R.Load(), "tgtInserts", counter.C.Load(), "tgtUpdates", counter.U.Load(), "srcDeletes", counter.D.Load())
	}()

loop:
	for {
		if ctx.Err() != nil { // 防止 CTRL+C 后无效的新轮次
			message = "cancelled manually"
			break
		}

		raws, empty, e1 := source.Find(ctx, counter)
		if e1 != nil {
			err = e1
			return
		}
		if empty {
			break
		}

		oids, e2 := target.Write(ctx, raws, counter)
		if e2 != nil {
			err = e2
			return
		}

		if err = source.Delete(ctx, oids, counter); err != nil {
			return
		}

		select {
		case <-ctx.Done(): // 防止 CTRL+C 后无意义的休满
			message = "cancelled manually"
			break loop
		case <-time.After(flags.Sleep):
		}
	}

	return
}
