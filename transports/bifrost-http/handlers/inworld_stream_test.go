package handlers

import (
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/fasthttp/router"
	ws "github.com/fasthttp/websocket"
	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	configtables "github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/framework/kvstore"
	"github.com/maximhq/bifrost/framework/modelcatalog"
	"github.com/maximhq/bifrost/plugins/governance"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib"
	bfws "github.com/maximhq/bifrost/transports/v2/bifrost-http/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

func speechTestServer(t *testing.T, h fasthttp.RequestHandler) string {
	l, e := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, e)
	server := &fasthttp.Server{Handler: h}
	go server.Serve(l)
	t.Cleanup(func() { server.Shutdown() })
	return l.Addr().String()
}

// Exercise both real WebSocket upgrades and the governance pipeline. No provider
// credentials or network services are needed outside this process.
func TestInworldGatewayStreams(t *testing.T) {
	upstream := speechTestServer(t, func(ctx *fasthttp.RequestCtx) {
		path := string(ctx.Path())
		assert.Equal(t, "Basic fake", string(ctx.Request.Header.Peek("Authorization")))
		upgrade := ws.FastHTTPUpgrader{}
		if err := upgrade.Upgrade(ctx, func(conn *ws.Conn) {
			defer conn.Close()
			conn.SetReadDeadline(time.Now().Add(6 * time.Second))
			read := func(expected string) bool {
				_, payload, err := conn.ReadMessage()
				return assert.NoError(t, err) && assert.Contains(t, string(payload), expected)
			}
			switch path {
			case "/stt/v1/transcribe:streamBidirectional":
				if !read("transcribeConfig") || !read("audioChunk") {
					return
				}
				conn.WriteMessage(1, []byte(`{"result":{"transcription":{"transcript":"hel","isFinal":false}}}`))
				if !read("endTurn") {
					return
				}
				conn.WriteMessage(1, []byte(`{"result":{"transcription":{"transcript":"hello","isFinal":true}}}`))
			case "/tts/v1/voice:streamBidirectional":
				if !read("Ashley") || !read("send_text") || !read("close_context") {
					return
				}
				conn.WriteMessage(1, []byte(`{"result":{"contextId":"1","audioChunk":{"audioContent":"AQI="}}}`))
				conn.WriteMessage(1, []byte(`{"result":{"contextId":"1","contextClosed":{}}}`))
			default:
				t.Errorf("unexpected endpoint %s", path)
			}
			conn.ReadMessage()
		}); err != nil {
			t.Error(err)
		}
	})
	log := bifrost.NewDefaultLogger(schemas.LogLevelError)
	SetLogger(log)
	catalog := modelcatalog.NewTestCatalog(nil)
	keys := []schemas.Key{{ID: "audio", Weight: 1, Value: *schemas.NewSecretVar("fake"), Models: schemas.WhiteList{"*"}}}
	catalog.SetKeyConfigForProvider(schemas.Inworld, keys)
	config := &lib.Config{WebSocketConfig: &schemas.WebSocketConfig{}, ClientConfig: &configstore.ClientConfig{EnforceAuthOnInference: true}, ModelCatalog: catalog, Providers: map[schemas.ModelProvider]configstore.ProviderConfig{
		schemas.Inworld: {Keys: keys, NetworkConfig: &schemas.NetworkConfig{BaseURL: "http://" + upstream, AllowPrivateNetwork: true}, ConcurrencyAndBufferSize: &schemas.ConcurrencyAndBufferSize{Concurrency: 1, BufferSize: 10}},
	}}
	kv, err := kvstore.New(kvstore.Config{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = kv.Close() })
	config.KVStore = kv
	config.WebSocketConfig.CheckAndSetDefaults()
	vk := configtables.TableVirtualKey{ID: "audio", Name: "audio", Value: *schemas.NewSecretVar("sk-bf-audio"), IsActive: new(true),
		ProviderConfigs: []configtables.TableVirtualKeyProviderConfig{{Provider: "inworld", AllowedModels: schemas.WhiteList{"*"}, AllowAllKeys: true}}}
	plugin, err := governance.Init(t.Context(), nil, log, nil, &configstore.GovernanceConfig{VirtualKeys: []configtables.TableVirtualKey{vk}}, catalog, nil, scribeInMemoryStore{config})
	require.NoError(t, err)
	client, err := bifrost.Init(t.Context(), schemas.BifrostConfig{Account: lib.NewBaseAccount(config), Logger: log, ModelCatalog: catalog, LLMPlugins: []schemas.LLMPlugin{plugin}})
	require.NoError(t, err)
	defer client.Shutdown()
	r := router.New()
	pool := bfws.NewPool(nil)
	defer pool.Close()
	NewWSSpeechSessionHandler(client, config, pool).RegisterRoutes(r)
	NewWSRealtimeHandler(client, config, pool).RegisterRoutes(r)
	gateway := speechTestServer(t, r.Handler)
	for _, kind := range []string{"asr", "tts"} {
		t.Run(kind, func(t *testing.T) {
			path := "/v1/realtime?intent=transcription"
			if kind == "tts" {
				path = "/v1/audio/speech/stream"
			}
			c, _, err := ws.DefaultDialer.Dial("ws://"+gateway+path, http.Header{"Authorization": []string{"Bearer sk-bf-audio"}})
			require.NoError(t, err)
			defer c.Close()
			require.NoError(t, c.SetReadDeadline(time.Now().Add(7*time.Second)))
			send := func(raw string) { require.NoError(t, c.WriteMessage(1, []byte(raw))) }
			read := func(kind string) string {
				_, payload, err := c.ReadMessage()
				require.NoError(t, err)
				require.Contains(t, string(payload), kind)
				return string(payload)
			}
			if kind == "tts" {
				send(`{"type":"speech.config","model":"inworld/inworld-tts-2-flash","voice":"Ashley","response_format":"pcm"}`)
				read("speech.session.created")
				send(`{"type":"speech.text","text":"Hi"}`)
				send(`{"type":"speech.end"}`)
				require.Contains(t, read("speech.audio.delta"), "AQI=")
				read("speech.segment.done")
				read("speech.audio.done")
			} else {
				send(`{"type":"session.update","session":{"type":"transcription","audio":{"input":{"transcription":{"model":"inworld/inworld-stt-1"},"format":{"type":"audio/pcm","rate":16000},"turn_detection":null}}}}`)
				read("session.created")
				read("session.updated")
				send(`{"type":"input_audio_buffer.append","audio":"AQI="}`)
				require.Contains(t, read("transcription.delta"), `"transcript":"hel"`)
				send(`{"type":"input_audio_buffer.commit"}`)
				read("input_audio_buffer.committed")
				require.Contains(t, read("transcription.completed"), "hello")
			}
		})
	}
}
