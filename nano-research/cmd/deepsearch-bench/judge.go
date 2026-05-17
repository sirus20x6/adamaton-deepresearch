package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/sirupsen/logrus"
)

// judgeFunc scores a single (question, answer) pair on a 0.0-1.0 scale.
// Returns the parsed score, the raw judge body (for the JSONL trace),
// and any error. A nil judgeFunc means --judge manual.
type judgeFunc func(ctx context.Context, q Question, answer string) (float64, string, error)

// buildJudge returns the configured judge or nil for manual mode.
func buildJudge(cfg *config, logger *logrus.Logger, httpc *http.Client) (judgeFunc, error) {
	switch cfg.Judge {
	case "manual":
		return nil, nil
	case "qwen":
		return newQwenJudge(cfg, logger, httpc), nil
	}
	return nil, fmt.Errorf("buildJudge: unknown judge %q", cfg.Judge)
}

// qwenJudgeSystemPrompt is the fixed system prompt. We constrain the
// model to a single JSON object so the parser is deterministic; the
// score field is a float in [0,1] and the reason is a short free-text
// note that we keep around for the transcript.
const qwenJudgeSystemPrompt = `You are an impartial research-answer judge.

Score the candidate ANSWER against the QUESTION and the EXPECTED hint
(if provided). The expected hint is NOT a strict match — it's a
direction marker. A correct answer that phrases things differently is
fine. A factually wrong answer is not.

Scoring rubric (0.0 to 1.0):
  0.0  Wrong, contradictory, or empty.
  0.25 Mostly wrong but acknowledges the right topic.
  0.5  Partial; misses the core claim or omits major nuance.
  0.75 Substantially correct with minor gaps.
  1.0  Correct, well-supported, addresses all aspects of the question.

Output ONE JSON object on a single line. Schema:
  {"score": <float 0.0-1.0>, "reason": "<one sentence>"}

Do not include code fences, commentary, or any text outside the JSON.`

// qwenChatReq mirrors the OpenAI-compatible /v1/chat/completions payload.
type qwenChatReq struct {
	Model       string        `json:"model"`
	Messages    []qwenMessage `json:"messages"`
	Temperature float64       `json:"temperature"`
	MaxTokens   int           `json:"max_tokens"`
}

type qwenMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type qwenChatResp struct {
	Choices []struct {
		Message qwenMessage `json:"message"`
	} `json:"choices"`
}

// judgeOut is the strict JSON shape we ask Qwen to emit.
type judgeOut struct {
	Score  float64 `json:"score"`
	Reason string  `json:"reason"`
}

func newQwenJudge(cfg *config, logger *logrus.Logger, httpc *http.Client) judgeFunc {
	baseURL := strings.TrimRight(cfg.QwenURL, "/")
	endpoint := baseURL + "/chat/completions"
	// Most vLLM deployments expose /v1/chat/completions; QwenURL is
	// expected to be the /v1 prefix already (matches the worker's
	// QWEN_BASE_URL convention). If a caller passes a bare base URL
	// without /v1, fix it up.
	if !strings.HasSuffix(baseURL, "/v1") && !strings.Contains(baseURL, "/v1/") {
		endpoint = baseURL + "/v1/chat/completions"
	}

	return func(ctx context.Context, q Question, answer string) (float64, string, error) {
		userPrompt := buildJudgeUserPrompt(q, answer)
		payload := qwenChatReq{
			Model: cfg.QwenModel,
			Messages: []qwenMessage{
				{Role: "system", Content: qwenJudgeSystemPrompt},
				{Role: "user", Content: userPrompt},
			},
			Temperature: 0,
			MaxTokens:   256,
		}
		body, err := json.Marshal(payload)
		if err != nil {
			return 0, "", fmt.Errorf("marshal judge req: %w", err)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
		if err != nil {
			return 0, "", fmt.Errorf("build judge req: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")
		if cfg.QwenAPIKey != "" {
			req.Header.Set("Authorization", "Bearer "+cfg.QwenAPIKey)
		}
		resp, err := httpc.Do(req)
		if err != nil {
			return 0, "", fmt.Errorf("POST judge: %w", err)
		}
		defer resp.Body.Close()
		respBody, _ := io.ReadAll(resp.Body)
		if resp.StatusCode >= 300 {
			return 0, string(respBody), fmt.Errorf("judge returned %d: %s",
				resp.StatusCode, truncate(string(respBody), 200))
		}
		var cr qwenChatResp
		if err := json.Unmarshal(respBody, &cr); err != nil {
			return 0, string(respBody), fmt.Errorf("decode judge resp: %w", err)
		}
		if len(cr.Choices) == 0 {
			return 0, string(respBody), errors.New("judge returned no choices")
		}
		raw := cr.Choices[0].Message.Content
		score, err := parseJudgeOut(raw)
		if err != nil {
			logger.WithFields(logrus.Fields{
				"id": q.ID, "raw": truncate(raw, 200),
			}).Warn("judge parse failed")
			return 0, raw, fmt.Errorf("parse judge: %w", err)
		}
		return score, raw, nil
	}
}

func buildJudgeUserPrompt(q Question, answer string) string {
	expected := q.Expected
	if expected == "" {
		expected = "(no hint provided)"
	}
	return fmt.Sprintf(`QUESTION:
%s

EXPECTED (hint, not a strict matcher):
%s

CANDIDATE ANSWER:
%s

Score the candidate answer per the rubric. Respond with ONE JSON object.`,
		q.Question, expected, answer)
}

// parseJudgeOut walks the response line by line looking for a valid
// JSON object with a score field in [0,1]. We tolerate leading
// commentary or trailing whitespace because vLLM Qwen variants
// occasionally prepend "Sure," or wrap the JSON in a fence.
func parseJudgeOut(raw string) (float64, error) {
	s := strings.TrimSpace(raw)
	// Strip ```json ... ``` fence if present.
	if strings.HasPrefix(s, "```") {
		s = strings.TrimPrefix(s, "```json")
		s = strings.TrimPrefix(s, "```")
		s = strings.TrimSuffix(strings.TrimSpace(s), "```")
		s = strings.TrimSpace(s)
	}
	// Try the whole body first.
	var j judgeOut
	if err := json.Unmarshal([]byte(s), &j); err == nil {
		return clampScore(j.Score), nil
	}
	// Fall back: scan lines for the first JSON object.
	for _, ln := range strings.Split(s, "\n") {
		ln = strings.TrimSpace(ln)
		if !strings.HasPrefix(ln, "{") {
			continue
		}
		var j judgeOut
		if err := json.Unmarshal([]byte(ln), &j); err == nil {
			return clampScore(j.Score), nil
		}
	}
	return 0, fmt.Errorf("no parseable judge JSON in %q", truncate(raw, 200))
}

func clampScore(f float64) float64 {
	if f < 0 {
		return 0
	}
	if f > 1 {
		return 1
	}
	return f
}
