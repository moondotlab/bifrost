package vectorstore

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestExtractExpiresAtTTL(t *testing.T) {
	now := time.Unix(1700000000, 0)

	cases := []struct {
		name   string
		meta   map[string]interface{}
		wantOK bool
		want   time.Duration
	}{
		{name: "nil metadata", meta: nil, wantOK: false},
		{name: "missing key", meta: map[string]interface{}{"a": 1}, wantOK: false},
		{name: "int64 future", meta: map[string]interface{}{"expires_at": int64(1700000120)}, wantOK: true, want: 120 * time.Second},
		{name: "float64 future", meta: map[string]interface{}{"expires_at": float64(1700000060)}, wantOK: true, want: 60 * time.Second},
		{name: "string future", meta: map[string]interface{}{"expires_at": "1700000300"}, wantOK: true, want: 300 * time.Second},
		{name: "json number", meta: map[string]interface{}{"expires_at": json.Number("1700000090")}, wantOK: true, want: 90 * time.Second},
		{name: "already expired clamps to 1s", meta: map[string]interface{}{"expires_at": int64(1699999900)}, wantOK: true, want: time.Second},
		{name: "zero ignored", meta: map[string]interface{}{"expires_at": int64(0)}, wantOK: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := extractExpiresAtTTL(tc.meta, now)
			assert.Equal(t, tc.wantOK, ok)
			if tc.wantOK {
				assert.Equal(t, tc.want, got)
			}
		})
	}
}
