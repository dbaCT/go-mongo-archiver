package config

import (
	"errors"
	"flag"
	"path/filepath"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type Target struct {
	Type string

	Path     string
	FileName string
	Format   string

	URI        string
	Database   string
	Collection string
	WriteMode  string
}

type Source struct {
	URI        string
	Database   string
	Collection string
	Filter     bson.M
	Limit      int64
	Delete     bool
}

type Flags struct {
	Source   Source
	WorkMode string
	Target   Target
	Sleep    time.Duration
	Progress time.Duration
	LogFile  string
}

func New() (flags *Flags, err error) {
	flags = new(Flags)

	srcURI := flag.String("srcURI", "", "MongoDB URI connection string")
	srcDatabase := flag.String("srcDatabase", "", "database to use")
	srcCollection := flag.String("srcCollection", "", "collection to use")
	srcQuery := flag.String("srcQuery", "{}", "query filter, as a v2 Extended JSON string")
	srcLimit := flag.Int64("srcLimit", 500, "documents count per batch")
	srcDelete := flag.Bool("srcDelete", false, "delete documents")

	workMode := flag.String("workMode", "archive", "work mode: archive or clean")
	sleep := flag.String("sleep", "100ms", "interval between batches (e.g., 100ms, 0.5s)")
	progress := flag.String("progress", "5s", "interval for logging progress info (e.g., 10s, 1m)")
	logFile := flag.String("logFile", "", "stdout or file to print execution log")

	// workMode = archive
	tgtType := flag.String("tgtType", "file", "destination type to use, file or mongo")

	// tgtType = file
	tgtPath := flag.String("tgtPath", ".", "destination path")
	tgtFormat := flag.String("tgtFormat", "bson", "output file format: json or bson (ineffective in clean mode)")

	// tgtType = mongo
	tgtURI := flag.String("tgtURI", "", "MongoDB URI connection string")
	tgtDatabase := flag.String("tgtDatabase", "", "database to use, default same as --srcDatabase")
	tgtCollection := flag.String("tgtCollection", "", "collection to use, default same as --srcCollection")
	tgtWriteMode := flag.String("tgtWriteMode", "insert", "write mode: insert, upsert or ignore")

	flag.Parse()

	var src Source
	if *srcURI == "" {
		err = errors.New("--srcURI is required")
		return
	}
	src.URI = *srcURI
	if *srcDatabase == "" {
		err = errors.New("--srcDatabase is required")
		return
	}
	src.Database = *srcDatabase
	if *srcCollection == "" {
		err = errors.New("--srcCollection is required")
		return
	}
	src.Collection = *srcCollection
	if *srcQuery == "" {
		err = errors.New("--srcQuery is required")
		return
	}
	srcFilter := make(bson.M)
	if err = bson.UnmarshalExtJSON([]byte(*srcQuery), false, srcFilter); err != nil {
		return
	}
	src.Filter = srcFilter
	if *srcLimit <= 0 {
		err = errors.New("--srcLimit must be > 0")
		return
	}
	src.Limit = *srcLimit
	src.Delete = *srcDelete

	var tgt Target
	switch *workMode {
	case "archive":
		switch *tgtType {
		case "mongo":
			if *tgtURI == "" {
				err = errors.New("--tgtURI is required while workMode is archive and tgtType is mongo")
				return
			}
			tgt.Database = src.Database
			if *tgtDatabase != "" {
				tgt.Database = *tgtDatabase
			}
			tgt.Collection = src.Collection
			if *tgtCollection == "" {
				tgt.Collection = *tgtCollection
			}

			switch *tgtWriteMode {
			case "insert", "upsert", "ignore":
			default:
				err = errors.New("--tgtWriteMode must be 'insert', 'upsert' or 'ignore' while workMode is archive and tgtType is mongo")
				return
			}
			tgt.WriteMode = *tgtWriteMode

		case "file":
			if *tgtPath == "" {
				err = errors.New("--tgtPath is required while workMode is archive and tgtType is file")
				return
			}
			tgt.Path = filepath.Join(*tgtPath, src.Database)

			var fileName string
			switch *tgtFormat {
			case "bson":
				fileName = src.Collection + ".bson"
			case "json":
				fileName = src.Collection + ".json"
			default:
				err = errors.New("--tgtFormat must be 'bson' or 'json' while workMode is archive and tgtType is file")
				return
			}
			tgt.Format = *tgtFormat
			tgt.FileName = fileName

		default:
			err = errors.New("--tgtType must be 'file' or 'mongo'")
			return
		}
		tgt.Type = *tgtType

	case "clean":
	default:
		err = errors.New("--workMode must be 'archive' or 'clean'")
		return
	}

	flags.WorkMode = *workMode

	sleepDuration, e1 := time.ParseDuration(*sleep)
	if e1 != nil {
		err = e1
		return
	}
	if sleepDuration < 0 {
		err = errors.New("--sleep must be >= 0")
		return
	}
	flags.Sleep = sleepDuration

	progressDuration, e2 := time.ParseDuration(*progress)
	if e2 != nil {
		err = e2
		return
	}
	if progressDuration < time.Second {
		err = errors.New("--progress must be >= 1s")
		return
	}
	flags.Progress = progressDuration
	flags.LogFile = *logFile

	flags.Source = src
	flags.Target = tgt

	return
}
