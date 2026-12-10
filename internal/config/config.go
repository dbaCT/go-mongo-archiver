package config

import (
	"errors"
	"flag"
	"path/filepath"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type Target struct {
	Type string

	Path     string
	FileName string
	Format   string

	Hosts      []string
	Username   string
	Password   string
	AuthDB     string
	Database   string
	Collection string
	WriteMode  string
}

type Source struct {
	Hosts      []string
	Username   string
	Password   string
	AuthDB     string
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

	srcHostList := flag.String("srcHosts", "", "comma-separated list of host:port addresses to connect to")
	srcUsername := flag.String("srcUsername", "", "username for authentication")
	srcPassword := flag.String("srcPassword", "", "password for authentication")
	srcAuthDB := flag.String("srcAuthDB", "admin", "database that holds the user's credentials")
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
	tgtHostList := flag.String("tgtHosts", "", "comma-separated list of host:port addresses to connect to")
	tgtUsername := flag.String("tgtUsername", "", "username for authentication")
	tgtPassword := flag.String("tgtPassword", "", "password for authentication")
	tgtAuthDB := flag.String("tgtAuthDB", "admin", "database that holds the user's credentials")
	tgtDatabase := flag.String("tgtDatabase", "", "database to use")
	tgtCollection := flag.String("tgtCollection", "", "collection to use")
	tgtWriteMode := flag.String("tgtWriteMode", "insert", "write mode: insert, upsert or ignore")

	flag.Parse()

	var src Source
	for host := range strings.SplitSeq(strings.TrimSpace(*srcHostList), ",") {
		if host == "" {
			err = errors.New("--srcHosts item cannot be blank")
			return
		}
		src.Hosts = append(src.Hosts, strings.TrimSpace(host))
	}
	if *srcAuthDB == "" {
		err = errors.New("--srcAuthDB is required")
		return
	}
	src.AuthDB = *srcAuthDB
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

	src.Username = *srcUsername
	src.Password = *srcPassword

	var tgt Target
	switch *workMode {
	case "archive":
		switch *tgtType {
		case "mongo":
			for host := range strings.SplitSeq(strings.TrimSpace(*tgtHostList), ",") {
				if host == "" {
					err = errors.New("--tgtHosts item cannot be blank while workMode is archive and tgtType is mongo")
					return
				}
				tgt.Hosts = append(tgt.Hosts, strings.TrimSpace(host))
			}

			if *tgtAuthDB == "" {
				err = errors.New("--tgtAuthDB is required while workMode is archive and tgtType is mongo")
				return
			}
			tgt.AuthDB = *tgtAuthDB
			if *tgtDatabase == "" {
				err = errors.New("--tgtDatabase is required while workMode is archive and tgtType is mongo")
				return
			}
			tgt.Database = *tgtDatabase
			if *tgtCollection == "" {
				err = errors.New("--tgtCollection is required while workMode is archive and tgtType is mongo")
				return
			}
			tgt.Collection = *tgtCollection

			switch *tgtWriteMode {
			case "insert", "upsert", "ignore":
			default:
				err = errors.New("--tgtWriteMode must be 'insert', 'upsert' or 'ignore' while workMode is archive and tgtType is mongo")
				return
			}
			tgt.WriteMode = *tgtWriteMode

			tgt.Username = *tgtUsername
			tgt.Password = *tgtPassword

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
