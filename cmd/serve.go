package cmd

import (
	"cmp"
	"context"
	"log/slog"
	"os"

	"github.com/spf13/cobra"
	"golang.org/x/sync/errgroup"

	alertcontroller "alert-engine/app/alert/controller"
	alertrepository "alert-engine/app/alert/repository"
	dailycontroller "alert-engine/app/daily/controller"
	dailyrepository "alert-engine/app/daily/repository"
	dailyservice "alert-engine/app/daily/service"
	dailyworker "alert-engine/app/daily/worker"
	"alert-engine/app/httpserver"
	rulecontroller "alert-engine/app/rule/controller"
	rulerepository "alert-engine/app/rule/repository"
	ruleservice "alert-engine/app/rule/service"
	"alert-engine/app/storage"
	streamcontroller "alert-engine/app/stream/controller"
	streamrepository "alert-engine/app/stream/repository"
	streamservice "alert-engine/app/stream/service"
	streamworker "alert-engine/app/stream/worker"
	"alert-engine/app/twelvedata"
	"alert-engine/app/web"
)

const (
	restURL   = "https://api.twelvedata.com"
	streamURL = "wss://ws.twelvedata.com/v1/quotes/price"
)

type config struct {
	addr      string
	database  string
	apiKey    string
	evalToken string
	restURL   string
	streamURL string
}

func newServeCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "serve",
		Short: "Run the engine and its HTTP API",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return serve(cmd.Context(), config{
				addr:      ":" + cmp.Or(os.Getenv("PORT"), "8080"),
				database:  cmp.Or(os.Getenv("DATABASE_PATH"), "data/engine.db"),
				apiKey:    os.Getenv("TWELVEDATA_API_KEY"),
				evalToken: os.Getenv("EVAL_TOKEN"),
				restURL:   cmp.Or(os.Getenv("TWELVEDATA_REST_URL"), restURL),
				streamURL: cmp.Or(os.Getenv("TWELVEDATA_STREAM_URL"), streamURL),
			})
		},
	}
}

func serve(ctx context.Context, cfg config) error {
	if cfg.evalToken == "" {
		slog.Warn("EVAL_TOKEN is not set, so /eval/ticks refuses every request")
	}
	db, err := storage.Open(ctx, cfg.database)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()

	api := twelvedata.NewClient(cfg.restURL, cfg.apiKey)
	engine := streamservice.New(streamrepository.New(db))
	dailyRepo := dailyrepository.New(db)
	source := dailyservice.NewSource(api, dailyRepo)
	checker := dailyservice.NewChecker(source, dailyRepo)
	rules := ruleservice.New(rulerepository.New(db), engine, checker)

	loaded, err := rules.Load(ctx)
	if err != nil {
		return err
	}
	slog.Info("rules loaded", "count", loaded)

	router := httpserver.NewRouter(slog.Default())
	rulecontroller.Register(router, rules)
	alertcontroller.Register(router, alertrepository.New(db))
	dailycontroller.Register(router, rules, source)
	streamcontroller.Register(router, engine, cfg.evalToken)
	web.Register(router)

	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error { return httpserver.Run(ctx, cfg.addr, router) })
	if cfg.apiKey == "" {
		slog.Warn("TWELVEDATA_API_KEY is not set, so only EVAL: symbols work")
	} else {
		feed := streamworker.NewFeed(engine, func(ctx context.Context) (*twelvedata.Socket, error) {
			return twelvedata.Dial(ctx, cfg.streamURL, cfg.apiKey)
		})
		group.Go(func() error { return feed.Run(ctx) })
		group.Go(func() error { return streamworker.NewWarmup(engine, api).Run(ctx) })
		group.Go(func() error { return dailyworker.New(checker, dailyRepo).Run(ctx) })
	}
	return group.Wait()
}
