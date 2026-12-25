package kvstore

import (
	"testing"
	"time"

	"github.com/bytedance/sonic"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStoreMaxEntriesBounding(t *testing.T) {
	store, err := New(Config{
		DefaultTTL:      time.Minute,
		CleanupInterval: time.Hour,
		MaxEntries:      10,
	})
	require.NoError(t, err)
	defer store.Close()

	for i := range 50 {
		require.NoError(t, store.SetWithTTL("k-"+string(rune('a'+(i%26)))+string(rune('0'+(i/26))), i, time.Minute))
	}
	assert.LessOrEqual(t, store.Len(), 10)

	exp := time.Now().Add(time.Minute).UnixNano()
	for i := range 20 {
		require.NoError(t, store.SetRemote("r-"+string(rune('a'+i)), []byte(`"v"`), time.Now().UnixNano(), exp))
	}
	assert.LessOrEqual(t, store.Len(), 10)
}

func TestStoreDecodeValueStringAndPrefixDecoder(t *testing.T) {
	store, err := New(Config{CleanupInterval: time.Hour})
	require.NoError(t, err)
	defer store.Close()

	type custom struct {
		ID string `json:"id"`
	}
	store.RegisterDecoder("custom:", func(data []byte) (any, error) {
		var v custom
		return v, sonic.Unmarshal(data, &v)
	})

	rawStr, err := marshalValue("hello-token")
	require.NoError(t, err)
	assert.Equal(t, "hello-token", store.decodeValue("session:1", rawStr))

	rawCustom, err := marshalValue(custom{ID: "abc"})
	require.NoError(t, err)
	assert.Equal(t, custom{ID: "abc"}, store.decodeValue("custom:1", rawCustom))

	rawMap, err := marshalValue(map[string]any{"x": 1})
	require.NoError(t, err)
	_, isBytes := store.decodeValue("other:1", rawMap).([]byte)
	assert.True(t, isBytes)
}

func BenchmarkStoreGetSet(b *testing.B) {
	store, err := New(Config{
		DefaultTTL:      time.Minute,
		CleanupInterval: time.Hour,
		MaxEntries:      100000,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	_ = store.SetWithTTL("bench-key", "bench-val", time.Minute)
	b.ResetTimer()
	for b.Loop() {
		_, _ = store.Get("bench-key")
		_ = store.SetWithTTL("bench-key", "bench-val", time.Minute)
	}
}
