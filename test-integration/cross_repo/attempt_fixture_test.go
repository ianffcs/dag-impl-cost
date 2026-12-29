package api

import (
    "encoding/json"
    "fmt"
    "testing"

    "model-router/internal/providers"
)

func TestA10ExportActualMockAttemptLog(t *testing.T) {
    primary := &scriptedProvider{chat: func(int) (providers.Response, error) {
        return providers.Response{}, busy(providers.Usage{InputTokens: 7})
    }}
    fallback := &scriptedProvider{chat: func(int) (providers.Response, error) {
        return providers.Response{Message: providers.Message{Content: "offline mock response"},
            Usage: providers.Usage{InputTokens: 3, OutputTokens: 2}}, nil
    }}
    rig := newSpendRig(t, 1, primary, fallback)
    rr := rig.post(false)
    if rr.Code != 200 {
        t.Fatalf("mock request status %d: %s", rr.Code, rr.Body)
    }
    responseRequestID := rr.Result().Header.Get("X-Request-ID")
    if responseRequestID == "" {
        t.Fatal("mock HTTP response is missing X-Request-ID")
    }
    line := rig.line(t) // actual local ledger record produced by small-router's mock-backed HTTP handler
    attempts, ok := line["attempt_log"].([]any)
    if !ok || len(attempts) != 2 {
        t.Fatalf("actual attempt_log = %#v; want failed primary and served fallback", line["attempt_log"])
    }
    encoded, err := json.Marshal(line)
    if err != nil { t.Fatal(err) }
    fmt.Printf("A10_RESPONSE_REQUEST_ID=%s\n", responseRequestID)
    fmt.Printf("A10_ATTEMPT_LEDGER_JSON=%s\n", encoded)
}
