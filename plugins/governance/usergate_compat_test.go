package governance

import (
	"context"
	"testing"

	schemas "github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	"github.com/maximhq/bifrost/framework/grant"
	"github.com/stretchr/testify/require"
)

func TestPreLLMHook_UserGateAuthenticated_BypassesMandatoryVK(t *testing.T) {
	logger := NewMockLogger()
	store, err := NewLocalGovernanceStore(context.Background(), logger, nil, &configstore.GovernanceConfig{}, nil, nil)
	require.NoError(t, err)

	plugin, err := InitFromStore(context.Background(), &Config{IsVkMandatory: boolPtr(true)}, logger, store, nil, nil, nil, nil)
	require.NoError(t, err)

	req := &schemas.BifrostRequest{
		RequestType: schemas.ChatCompletionRequest,
		ChatRequest: &schemas.BifrostChatRequest{
			Provider: schemas.OpenAI,
			Model:    "gpt-4o-mini",
		},
	}

	// No credential -> 401 virtual_key_required.
	unauthCtx := emptyCtx()
	_, sc, err := plugin.PreLLMHook(unauthCtx, req)
	require.NoError(t, err)
	require.NotNil(t, sc)
	require.NotNil(t, sc.Error)
	require.NotNil(t, sc.Error.StatusCode)
	require.Equal(t, 401, *sc.Error.StatusCode)

	// HTTP usergate auth marker -> allowed.
	httpCtx := emptyCtx()
	httpCtx.SetValue(schemas.BifrostContextKeyUserGateAuthenticated, true)
	require.True(t, PresentedAnyCredential(httpCtx))
	require.True(t, PresentedCredentialResolved(httpCtx))
	_, sc, err = plugin.PreLLMHook(httpCtx, req)
	require.NoError(t, err)
	require.Nil(t, sc)

	// Trusted marker set while BlockRestrictedWrites is active (realtime turn path) -> allowed.
	rtCtx := emptyCtx()
	rtCtx.BlockRestrictedWrites()
	rtCtx.SetTrustedValue(schemas.BifrostContextKeyUserGateAuthenticated, true)
	require.True(t, PresentedAnyCredential(rtCtx))
	require.True(t, PresentedCredentialResolved(rtCtx))
	_, sc, err = plugin.PreLLMHook(rtCtx, req)
	require.NoError(t, err)
	require.Nil(t, sc)

	// HTTP transport mirrors lib.SettleIdentity: usergate writes BifrostContextKeyUserID,
	// so ctx.Grant().Identity().User() is non-nil while governance access stays nil.
	settledWithoutMarker := emptyCtx()
	g1 := grant.New()
	g1.SetIdentity(grant.NewIdentity(schemas.Credential{}, &schemas.UserRef{ID: "test:acc:123"}, nil, nil, nil, nil, nil))
	settledWithoutMarker.SetGrant(g1)
	_, sc, err = plugin.PreLLMHook(settledWithoutMarker, req)
	require.NoError(t, err)
	require.NotNil(t, sc)
	require.NotNil(t, sc.Error)
	require.Equal(t, 401, *sc.Error.StatusCode)
	require.Equal(t, string(DecisionAccessNotFound), *sc.Error.Type)

	settledWithUserGate := emptyCtx()
	settledWithUserGate.BlockRestrictedWrites()
	settledWithUserGate.SetTrustedValue(schemas.BifrostContextKeyUserGateAuthenticated, true)
	g2 := grant.New()
	g2.SetIdentity(grant.NewIdentity(schemas.Credential{}, &schemas.UserRef{ID: "test:acc:123"}, nil, nil, nil, nil, nil))
	settledWithUserGate.SetGrant(g2)
	_, sc, err = plugin.PreLLMHook(settledWithUserGate, req)
	require.NoError(t, err)
	require.Nil(t, sc)
}
