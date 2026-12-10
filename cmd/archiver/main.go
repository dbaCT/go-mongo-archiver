package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/dbaCT/go-mongo-archiver/internal/biz"
	"github.com/dbaCT/go-mongo-archiver/internal/config"
	"github.com/dbaCT/go-mongo-archiver/internal/log"
)

func main() {
	flags, err := config.New()
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}

	if err = log.New(flags.LogFile); err != nil {
		log.Warn(fmt.Sprintf("log file open failed, fallback to stdout: %s", err.Error()))
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err = biz.Run(ctx, flags); err != nil {
		log.Error(err.Error())
		os.Exit(1)
	}
}
