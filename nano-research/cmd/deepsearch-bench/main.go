// Command deepsearch-bench runs the cross-arm comparison harness for
// Phase A/B of the deepresearch uplift. It drives one of four arms over
// a question set, captures the answer + source count + latency, optionally
// scores it with an LLM judge, and writes one row per (arm, question) to
// evo.deepsearch_bench_runs (migration 0013_deepsearch_bench) plus a
// raw JSONL transcript on disk for offline inspection.
//
// Arms:
//
//	ldr-raw       — POST to a Local Deep Research instance, poll status,
//	                fetch the report. Inlined HTTP here; the production
//	                activity is owned by task A.1 (activities/ldrdeepsearch.go).
//	nano-no-ds    — start a ResearchWorkflow via Temporal with the existing
//	                workflows.ResearchInput shape (no deep search).
//	nano-with-ds  — same, but with UseDeepSearch=true; requires tasks
//	                A.2 + A.9 to have landed first. This binary stubs the
//	                arm with a runtime guard until the field exists.
//	searchcore    — Phase B's parity arm. Not implemented yet; the arm
//	                exits 0 with a clear message.
//
// Usage:
//
//	deepsearch-bench --dataset {inhouse|<path-to-jsonl>} \
//	                 --arm {ldr-raw|nano-no-ds|nano-with-ds|searchcore} \
//	                 --n 30 \
//	                 --judge {qwen|manual} \
//	                 --dsn $NANO_RESEARCH_DSN \
//	                 [--ldr-url $LDR_BASE_URL] [--ldr-key $LDR_API_KEY] \
//	                 [--qwen-url $QWEN_BASE_URL] [--qwen-model $QWEN_MODEL]
//
// The harness writes one Postgres row per question per invocation —
// reruns accumulate, the dashboard can graph the score trend over time
// per (arm, dataset).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/sirupsen/logrus"
	"go.temporal.io/sdk/client"

	"github.com/sirus20x6/adamaton-deepresearch/nano-research/store"
)

// HarnessVersion is stamped into every row so reruns after harness
// changes (e.g. judge prompt rewrite) are distinguishable in the
// trend-tracking query.
const HarnessVersion = "a7-v1"

// Question is one line of the dataset JSONL.
type Question struct {
	ID       string `json:"id"`
	Class    string `json:"class"`
	Question string `json:"question"`
	Expected string `json:"expected,omitempty"`
}

// ArmResult is what an arm function returns for a single question.
// Metadata is round-tripped into the deepsearch_bench_runs.metadata
// JSONB column verbatim (the arm decides what to stash there — workflow
// id, ldr research id, judge raw response, etc).
type ArmResult struct {
	AnswerText string
	NSources   int
	ElapsedMs  int
	Metadata   map[string]any
	// Skipped means the arm refused to run for this question (e.g.
	// nano-with-ds before A.2 lands). No DB row is written; no judge
	// call is made; the JSONL still gets a record with skipped:true.
	Skipped       bool
	SkippedReason string
}

// config bundles the parsed CLI flags + resolved env so arm fns can be
// thin.
type config struct {
	Dataset    string
	Arm        string
	N          int
	Judge      string
	DSN        string
	LDRURL     string
	LDRKey     string
	QwenURL    string
	QwenModel  string
	QwenAPIKey string
	OutDir     string

	// Temporal connection (nano-* arms).
	TemporalAddr string
	TemporalNS   string
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "deepsearch-bench:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := parseFlags()
	if err != nil {
		return err
	}

	logger := logrus.New()
	logger.SetLevel(logrus.InfoLevel)
	logger.SetFormatter(&logrus.TextFormatter{FullTimestamp: true})

	// Phase B parity arm — short-circuit before doing any setup so the
	// caller's smoke test (`deepsearch-bench --arm searchcore ...`)
	// exits 0.
	if cfg.Arm == "searchcore" {
		logger.Info("searchcore arm not yet implemented; complete Phase B first")
		return nil
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Load questions.
	questions, err := loadDataset(cfg.Dataset)
	if err != nil {
		return fmt.Errorf("load dataset: %w", err)
	}
	if cfg.N > 0 && cfg.N < len(questions) {
		questions = questions[:cfg.N]
	}
	logger.WithFields(logrus.Fields{
		"dataset": cfg.Dataset, "arm": cfg.Arm, "n": len(questions), "judge": cfg.Judge,
	}).Info("dataset loaded")

	// Postgres pool — every arm writes through this.
	pool, err := store.DialPostgres(ctx, cfg.DSN)
	if err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	defer pool.Close()
	logger.Info("postgres pool ready")

	// Temporal client only matters for nano-* arms; dial lazily so a
	// pure ldr-raw run doesn't require Temporal to be up.
	var tc client.Client
	if cfg.Arm == "nano-no-ds" || cfg.Arm == "nano-with-ds" {
		tc, err = client.Dial(client.Options{HostPort: cfg.TemporalAddr, Namespace: cfg.TemporalNS})
		if err != nil {
			return fmt.Errorf("temporal dial: %w", err)
		}
		defer tc.Close()
		logger.WithFields(logrus.Fields{"addr": cfg.TemporalAddr, "ns": cfg.TemporalNS}).Info("temporal client ready")
	}

	// Shared HTTP client. Generous timeout because an LDR research run
	// can take many minutes; per-call deadlines are set via context in
	// the individual helpers.
	httpc := &http.Client{Timeout: 0}

	// Prepare the JSONL transcript file. Path encodes harness_version,
	// arm, dataset basename, and UTC timestamp so multiple runs of the
	// same arm don't clobber each other.
	if err := os.MkdirAll(cfg.OutDir, 0o755); err != nil {
		return fmt.Errorf("mkdir bench-out: %w", err)
	}
	datasetTag := strings.TrimSuffix(filepath.Base(cfg.Dataset), filepath.Ext(cfg.Dataset))
	if datasetTag == "" || datasetTag == "inhouse" || datasetTag == "." {
		datasetTag = "inhouse"
	}
	tsTag := time.Now().UTC().Format("20060102T150405Z")
	jsonlPath := filepath.Join(cfg.OutDir, fmt.Sprintf("%s-%s-%s-%s.jsonl",
		HarnessVersion, cfg.Arm, datasetTag, tsTag))
	jf, err := os.Create(jsonlPath)
	if err != nil {
		return fmt.Errorf("create jsonl: %w", err)
	}
	defer jf.Close()
	enc := json.NewEncoder(jf)
	logger.WithField("path", jsonlPath).Info("transcript open")

	// Build the arm function.
	armFn, err := buildArm(cfg, logger, httpc, tc)
	if err != nil {
		return fmt.Errorf("build arm: %w", err)
	}

	// Build the judge.
	judge, err := buildJudge(cfg, logger, httpc)
	if err != nil {
		return fmt.Errorf("build judge: %w", err)
	}

	// Main loop.
	processed, skipped, judged := 0, 0, 0
	for i, q := range questions {
		select {
		case <-ctx.Done():
			logger.WithField("processed", processed).Warn("context cancelled; stopping")
			return ctx.Err()
		default:
		}
		logger.WithFields(logrus.Fields{
			"i": i + 1, "of": len(questions), "id": q.ID, "class": q.Class,
		}).Info("running arm")

		startedAt := time.Now()
		armRes, armErr := armFn(ctx, q)
		// Always record JSONL — even on error/skip — so the transcript
		// is a complete record of what the harness saw.
		rec := map[string]any{
			"harness_version": HarnessVersion,
			"arm":             cfg.Arm,
			"dataset":         datasetTag,
			"question_id":     q.ID,
			"class":           q.Class,
			"question":        q.Question,
			"expected":        q.Expected,
			"started_at":      startedAt.UTC().Format(time.RFC3339Nano),
		}
		if armErr != nil {
			rec["error"] = armErr.Error()
			if err := enc.Encode(rec); err != nil {
				return fmt.Errorf("encode jsonl: %w", err)
			}
			logger.WithError(armErr).WithField("id", q.ID).Error("arm failed")
			continue
		}
		if armRes.Skipped {
			rec["skipped"] = true
			rec["skipped_reason"] = armRes.SkippedReason
			if err := enc.Encode(rec); err != nil {
				return fmt.Errorf("encode jsonl: %w", err)
			}
			skipped++
			logger.WithFields(logrus.Fields{
				"id": q.ID, "reason": armRes.SkippedReason,
			}).Warn("arm skipped")
			continue
		}

		rec["answer_text"] = armRes.AnswerText
		rec["n_sources"] = armRes.NSources
		rec["elapsed_ms"] = armRes.ElapsedMs
		rec["metadata"] = armRes.Metadata

		// Insert the row first; the judge call may take a while and we
		// want the row visible even if the judge hangs.
		rowID, err := insertBenchRow(ctx, pool, benchRow{
			HarnessVersion: HarnessVersion,
			Dataset:        datasetTag,
			Arm:            cfg.Arm,
			QuestionID:     q.ID,
			Question:       q.Question,
			AnswerText:     armRes.AnswerText,
			NSources:       armRes.NSources,
			ElapsedMs:      armRes.ElapsedMs,
			Metadata:       armRes.Metadata,
		})
		if err != nil {
			return fmt.Errorf("insert bench row: %w", err)
		}
		rec["bench_row_id"] = rowID.String()
		processed++

		// Judge (if requested + enabled).
		if judge != nil {
			score, jraw, jerr := judge(ctx, q, armRes.AnswerText)
			if jerr != nil {
				logger.WithError(jerr).WithField("id", q.ID).Warn("judge failed")
				rec["judge_error"] = jerr.Error()
			} else {
				rec["judged_score"] = score
				rec["judge_raw"] = jraw
				if err := setJudgedScore(ctx, pool, rowID, score); err != nil {
					logger.WithError(err).WithField("id", q.ID).Warn("update judged score failed")
				} else {
					judged++
				}
			}
		}

		if err := enc.Encode(rec); err != nil {
			return fmt.Errorf("encode jsonl: %w", err)
		}
	}

	logger.WithFields(logrus.Fields{
		"processed": processed, "judged": judged, "skipped": skipped,
		"total": len(questions), "jsonl": jsonlPath,
	}).Info("bench complete")
	return nil
}

func parseFlags() (*config, error) {
	cfg := &config{}
	flag.StringVar(&cfg.Dataset, "dataset", "inhouse",
		"dataset id (inhouse) or path to a .jsonl file")
	flag.StringVar(&cfg.Arm, "arm", "",
		"arm to run: ldr-raw|nano-no-ds|nano-with-ds|searchcore")
	flag.IntVar(&cfg.N, "n", 30, "max questions to run (0 = all)")
	flag.StringVar(&cfg.Judge, "judge", "manual", "qwen|manual")
	flag.StringVar(&cfg.DSN, "dsn", os.Getenv("NANO_RESEARCH_DSN"),
		"postgres DSN (default: $NANO_RESEARCH_DSN)")
	flag.StringVar(&cfg.LDRURL, "ldr-url", os.Getenv("LDR_BASE_URL"),
		"LDR base URL, e.g. http://ldr:5050 (default: $LDR_BASE_URL)")
	flag.StringVar(&cfg.LDRKey, "ldr-key", os.Getenv("LDR_API_KEY"),
		"LDR API key (default: $LDR_API_KEY)")
	flag.StringVar(&cfg.QwenURL, "qwen-url", os.Getenv("QWEN_BASE_URL"),
		"Qwen/vLLM base URL, e.g. http://10.0.4.37:9080/v1 (default: $QWEN_BASE_URL)")
	flag.StringVar(&cfg.QwenModel, "qwen-model", envOr("QWEN_MODEL", "Qwen/Qwen3.6-27B-Instruct"),
		"Qwen wire model name (default: $QWEN_MODEL or Qwen3.6-27B)")
	flag.StringVar(&cfg.QwenAPIKey, "qwen-key", os.Getenv("QWEN_API_KEY"),
		"Qwen/vLLM API key (default: $QWEN_API_KEY)")
	flag.StringVar(&cfg.OutDir, "out-dir", "./bench-out",
		"directory for the raw JSONL transcript")
	flag.StringVar(&cfg.TemporalAddr, "temporal-addr",
		envOr("TEMPORAL_ADDRESS", "localhost:7233"),
		"Temporal frontend (default: $TEMPORAL_ADDRESS or localhost:7233)")
	flag.StringVar(&cfg.TemporalNS, "temporal-ns",
		envOr("TEMPORAL_NAMESPACE", "default"),
		"Temporal namespace (default: $TEMPORAL_NAMESPACE or default)")
	flag.Parse()

	switch cfg.Arm {
	case "ldr-raw", "nano-no-ds", "nano-with-ds", "searchcore":
	case "":
		return nil, errors.New("--arm is required")
	default:
		return nil, fmt.Errorf("unknown arm %q (want ldr-raw|nano-no-ds|nano-with-ds|searchcore)", cfg.Arm)
	}

	switch cfg.Judge {
	case "qwen", "manual":
	default:
		return nil, fmt.Errorf("unknown judge %q (want qwen|manual)", cfg.Judge)
	}

	if cfg.Arm != "searchcore" {
		if cfg.DSN == "" {
			return nil, errors.New("--dsn or $NANO_RESEARCH_DSN required")
		}
	}
	if cfg.Arm == "ldr-raw" {
		if cfg.LDRURL == "" {
			return nil, errors.New("--ldr-url or $LDR_BASE_URL required for ldr-raw arm")
		}
	}
	if cfg.Judge == "qwen" {
		if cfg.QwenURL == "" {
			return nil, errors.New("--qwen-url or $QWEN_BASE_URL required for --judge qwen")
		}
	}
	return cfg, nil
}

// envOr returns os.Getenv(k) or def if unset.
func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
