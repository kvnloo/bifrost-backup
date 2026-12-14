package livestore

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	"github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/framework/livestore/registry"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// governanceDB returns a SQLite config store holding a team with a budget and a rate limit, two
// keys under it, and a model config scoped to the first key. The first key holds a budget, a rate
// limit and a provider config with a budget of its own; the model config holds a budget and a
// rate limit.
func governanceDB(t *testing.T) configstore.ConfigStore {
	t.Helper()
	ctx := context.Background()
	store, err := configstore.NewConfigStore(ctx, &configstore.Config{
		Enabled: true,
		Type:    configstore.ConfigStoreTypeSQLite,
		Config:  &configstore.SQLiteConfig{Path: filepath.Join(t.TempDir(), "config.db")},
	}, bifrost.NewDefaultLogger(schemas.LogLevelError))
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close(ctx) })
	db := store.DB()
	create := func(rows ...any) {
		t.Helper()
		for _, row := range rows {
			require.NoError(t, db.Omit(clause.Associations).Create(row).Error)
		}
	}
	limit := func(requests int64) *int64 { return &requests }
	window := "1m"
	ref := func(s string) *string { return &s }
	create(
		&tables.TableRateLimit{ID: "rl-team", RequestMaxLimit: limit(1), RequestResetDuration: &window},
		&tables.TableRateLimit{ID: "rl-vk", RequestMaxLimit: limit(2), RequestResetDuration: &window},
		&tables.TableRateLimit{ID: "rl-mc", RequestMaxLimit: limit(3), RequestResetDuration: &window},
		&tables.TableTeam{ID: "team-1", Name: "Platform", RateLimitID: ref("rl-team")},
		&tables.TableVirtualKey{ID: "vk-1", Name: "one", Value: *schemas.NewSecretVar("sk-1"), TeamID: ref("team-1"), RateLimitID: ref("rl-vk")},
		&tables.TableVirtualKey{ID: "vk-2", Name: "two", Value: *schemas.NewSecretVar("sk-2"), TeamID: ref("team-1")},
		&tables.TableModelConfig{ID: "mc-1", ModelName: "gpt-4o", Scope: tables.ModelConfigScopeVirtualKey, ScopeID: ref("vk-1"), RateLimitID: ref("rl-mc")},
	)
	pc := &tables.TableVirtualKeyProviderConfig{VirtualKeyID: "vk-1", Provider: "openai", AllowedModels: schemas.WhiteList{"*"}}
	create(pc)
	create(
		&tables.TableBudget{ID: "b-team", MaxLimit: 10, ResetDuration: "1d", TeamID: ref("team-1")},
		&tables.TableBudget{ID: "b-vk", MaxLimit: 20, ResetDuration: "1d", VirtualKeyID: ref("vk-1")},
		&tables.TableBudget{ID: "b-pc", MaxLimit: 30, ResetDuration: "1d", ProviderConfigID: &pc.ID},
		&tables.TableBudget{ID: "b-mc", MaxLimit: 40, ResetDuration: "1d", ModelConfigID: ref("mc-1")},
	)
	return store
}

// loadedGovernance returns a store loaded from db.
func loadedGovernance(t *testing.T, db *gorm.DB) *Store {
	t.Helper()
	s, err := New()
	require.NoError(t, err)
	t.Cleanup(s.Close)
	require.NoError(t, s.LoadAll(context.Background(), db))
	return s
}

// TestRefreshOfKeyRereadsItsLimits checks that refreshing only a key re-reads the limits it holds,
// its provider configs' included: a changed budget takes its new value, and a budget added to the
// key, which no ref named, is found.
func TestRefreshOfKeyRereadsItsLimits(t *testing.T) {
	ctx := context.Background()
	db := governanceDB(t).DB()
	s := loadedGovernance(t, db)
	cols := s.Collections

	b, ok := cols.Budgets.Get("b-vk")
	require.True(t, ok)
	require.Equal(t, 20.0, b.MaxLimit)
	b, ok = cols.Budgets.Get("b-pc")
	require.True(t, ok)
	require.Equal(t, "vk-1", b.KeyID)

	require.NoError(t, db.Model(&tables.TableBudget{}).Where("id = ?", "b-vk").UpdateColumn("max_limit", 500).Error)
	require.NoError(t, db.Model(&tables.TableBudget{}).Where("id = ?", "b-pc").UpdateColumn("max_limit", 600).Error)
	require.NoError(t, db.Model(&tables.TableRateLimit{}).Where("id = ?", "rl-vk").UpdateColumn("request_max_limit", 9).Error)
	vkID := "vk-1"
	require.NoError(t, db.Omit(clause.Associations).Create(&tables.TableBudget{ID: "b-vk-new", MaxLimit: 70, ResetDuration: "1w", VirtualKeyID: &vkID}).Error)

	require.NoError(t, s.Refresh(ctx, []Ref{{Kind: KindVirtualKey, ID: "vk-1"}}))

	b, _ = cols.Budgets.Get("b-vk")
	require.Equal(t, 500.0, b.MaxLimit, "the key's budget is re-read with it")
	b, _ = cols.Budgets.Get("b-pc")
	require.Equal(t, 600.0, b.MaxLimit, "so is its provider config's")
	rl, ok := cols.RateLimits.Get("rl-vk")
	require.True(t, ok)
	require.Equal(t, int64(9), *rl.RequestMaxLimit, "and its rate limit")
	b, ok = cols.Budgets.Get("b-vk-new")
	require.True(t, ok, "a budget added to the key is found by the key's refresh")
	require.Equal(t, "vk-1", b.KeyID)
	k, _ := cols.VirtualKeys.Get("vk-1")
	require.ElementsMatch(t, []string{"b-vk", "b-vk-new"}, k.BudgetIDs)
	b, _ = cols.Budgets.Get("b-team")
	require.Equal(t, 10.0, b.MaxLimit, "the team was not refreshed")

	require.NoError(t, db.Delete(&tables.TableBudget{}, "id = ?", "b-vk-new").Error)
	require.NoError(t, s.Refresh(ctx, []Ref{{Kind: KindVirtualKey, ID: "vk-1"}}))
	_, ok = cols.Budgets.Get("b-vk-new")
	require.False(t, ok, "a budget whose row is gone is dropped by the key's refresh")
	k, _ = cols.VirtualKeys.Get("vk-1")
	require.Equal(t, []string{"b-vk"}, k.BudgetIDs)
}

// TestRemoveOfKeyDropsWhatItHolds checks that a Remove ref of a key drops its budgets (its provider
// configs' included), its rate limit and the model configs scoped to it with their limits, while
// the team's and the other key's records stay.
func TestRemoveOfKeyDropsWhatItHolds(t *testing.T) {
	ctx := context.Background()
	s := loadedGovernance(t, governanceDB(t).DB())
	cols := s.Collections
	for _, id := range []string{"b-vk", "b-pc", "b-mc"} {
		_, ok := cols.Budgets.Get(id)
		require.True(t, ok, "fixture check: %s is loaded", id)
	}
	_, ok := cols.ModelConfigs.Get("mc-1")
	require.True(t, ok, "fixture check: the key-scoped model config is loaded")

	require.NoError(t, s.Refresh(ctx, []Ref{{Kind: KindVirtualKey, ID: "vk-1", Remove: true}}))

	_, ok = cols.VirtualKeys.Get("vk-1")
	require.False(t, ok)
	for _, id := range []string{"b-vk", "b-pc", "b-mc"} {
		_, ok := cols.Budgets.Get(id)
		require.False(t, ok, "%s goes with the key", id)
	}
	for _, id := range []string{"rl-vk", "rl-mc"} {
		_, ok := cols.RateLimits.Get(id)
		require.False(t, ok, "%s goes with the key", id)
	}
	_, ok = cols.ModelConfigs.Get("mc-1")
	require.False(t, ok, "the model config scoped to the key goes with it")

	_, ok = cols.VirtualKeys.Get("vk-2")
	require.True(t, ok)
	_, ok = cols.Budgets.Get("b-team")
	require.True(t, ok)
	_, ok = cols.RateLimits.Get("rl-team")
	require.True(t, ok)
}

// TestDeleteOfTeamClearsTheTeamOnItsKeys checks that deleting a team and refreshing a Remove ref of
// it clears the team on its keys in memory, keeps what the keys hold, and drops the team's own
// budget and rate limit.
func TestDeleteOfTeamClearsTheTeamOnItsKeys(t *testing.T) {
	ctx := context.Background()
	store := governanceDB(t)
	s := loadedGovernance(t, store.DB())
	cols := s.Collections
	k, _ := cols.VirtualKeys.Get("vk-1")
	require.Equal(t, "team-1", k.TeamID, "fixture check")

	require.NoError(t, store.DeleteTeam(ctx, "team-1"))
	require.NoError(t, s.Refresh(ctx, []Ref{{Kind: KindTeam, ID: "team-1", Remove: true}}))

	_, ok := cols.Teams.Get("team-1")
	require.False(t, ok)
	for _, id := range []string{"vk-1", "vk-2"} {
		k, ok := cols.VirtualKeys.Get(id)
		require.True(t, ok, "%s stays", id)
		require.Empty(t, k.TeamID, "%s is kept with its team cleared", id)
	}
	require.Empty(t, cols.VirtualKeys.List(ParentIndex(KindTeam), "team-1"), "no key is indexed under the team")
	_, ok = cols.Budgets.Get("b-team")
	require.False(t, ok, "the team's budget goes with it")
	_, ok = cols.RateLimits.Get("rl-team")
	require.False(t, ok, "the team's rate limit goes with it")
	_, ok = cols.Budgets.Get("b-vk")
	require.True(t, ok, "the keys' own budgets stay")
	_, ok = cols.RateLimits.Get("rl-vk")
	require.True(t, ok)
}

// heldRecords returns every record c holds, keyed by id.
func heldRecords[T any](c *Collection[T], id func(*T) string) map[string]*T {
	out := make(map[string]*T)
	c.Range(func(r *T) bool {
		out[id(r)] = r
		return true
	})
	return out
}

// heldIDs returns the IDs of every record c holds.
func heldIDs[T any](c *Collection[T], id func(*T) string) []string {
	var out []string
	c.Range(func(r *T) bool {
		out = append(out, id(r))
		return true
	})
	return out
}

// requireMemoryMatchesALoad fails unless the virtual keys and teams s holds are, field for field,
// the records a load of db builds, and s holds the budgets and rate limits that load holds: the
// records a removal cleared in memory are what their loader builds from the rows the delete left.
func requireMemoryMatchesALoad(t *testing.T, step string, s *Store, db *gorm.DB) {
	t.Helper()
	fresh := loadedGovernance(t, db).Collections
	cols := s.Collections
	require.Equal(t, heldRecords(fresh.VirtualKeys, registry.VirtualKeyID), heldRecords(cols.VirtualKeys, registry.VirtualKeyID), "%s: virtual keys", step)
	require.Equal(t, heldRecords(fresh.Teams, registry.TeamID), heldRecords(cols.Teams, registry.TeamID), "%s: teams", step)
	budgetID := func(b *registry.Budget) string { return b.ID }
	rateLimitID := func(r *registry.RateLimit) string { return r.ID }
	require.ElementsMatch(t, heldIDs(fresh.Budgets, budgetID), heldIDs(cols.Budgets, budgetID), "%s: budgets", step)
	require.ElementsMatch(t, heldIDs(fresh.RateLimits, rateLimitID), heldIDs(cols.RateLimits, rateLimitID), "%s: rate limits", step)
}

// TestRemovalsLeaveTheRecordsLinkedToThemAsTheirLoaderReadsTheRows deletes, one at a time through
// the config store, every kind a virtual key's grants or a team or key's references name, and
// refreshes a Remove ref of each: after each, every key and team memory holds, cleared in memory
// with no read, equals the record a load of the rows the delete left builds, its grant set
// included, and memory holds the same budgets and rate limits.
func TestRemovalsLeaveTheRecordsLinkedToThemAsTheirLoaderReadsTheRows(t *testing.T) {
	ctx := context.Background()
	store := governanceDB(t)
	db := store.DB()
	create := func(rows ...any) {
		t.Helper()
		for _, row := range rows {
			require.NoError(t, db.Omit(clause.Associations).Create(row).Error)
		}
	}
	ref := func(s string) *string { return &s }
	requests := int64(5)
	window := "1m"

	openai, anthropic := &tables.TableProvider{Name: "openai"}, &tables.TableProvider{Name: "anthropic"}
	create(openai, anthropic)
	providerKey := func(provider *tables.TableProvider, id string) *tables.TableKey {
		return &tables.TableKey{Name: id, KeyID: id, ProviderID: provider.ID, Provider: provider.Name, Value: *schemas.NewSecretVar("sk-" + id), Models: schemas.WhiteList{"*"}}
	}
	key1, key2, keyA := providerKey(openai, "key-1"), providerKey(openai, "key-2"), providerKey(anthropic, "key-a")
	create(key1, key2, keyA)
	var pc1 tables.TableVirtualKeyProviderConfig
	require.NoError(t, db.Where("virtual_key_id = ?", "vk-1").First(&pc1).Error)
	create(&tables.TableRateLimit{ID: "rl-pc2", RequestMaxLimit: &requests, RequestResetDuration: &window})
	pc2 := &tables.TableVirtualKeyProviderConfig{VirtualKeyID: "vk-2", Provider: "openai", AllowedModels: schemas.WhiteList{"*"}, RateLimitID: ref("rl-pc2")}
	pc3 := &tables.TableVirtualKeyProviderConfig{VirtualKeyID: "vk-2", Provider: "anthropic", AllowedModels: schemas.WhiteList{"*"}, AllowAllKeys: true}
	create(pc2, pc3)
	create(
		&tables.TableVirtualKeyProviderConfigKey{TableVirtualKeyProviderConfigID: pc1.ID, TableKeyID: key1.ID},
		&tables.TableVirtualKeyProviderConfigKey{TableVirtualKeyProviderConfigID: pc1.ID, TableKeyID: key2.ID},
		&tables.TableVirtualKeyProviderConfigKey{TableVirtualKeyProviderConfigID: pc2.ID, TableKeyID: key2.ID},
	)
	create(
		&tables.TableCustomer{ID: "cust-1", Name: "Acme"},
		&tables.TableTeam{ID: "team-2", Name: "Apps", CustomerID: ref("cust-1")},
		&tables.TableVirtualKey{ID: "vk-3", Name: "three", Value: *schemas.NewSecretVar("sk-3"), CustomerID: ref("cust-1")},
	)
	client := &tables.TableMCPClient{ClientID: "mcp-1", Name: "mcp_one", EndpointSlug: "mcp-one", ConnectionType: string(schemas.MCPConnectionTypeHTTP), ConnectionString: schemas.NewSecretVar("https://mcp.example/mcp")}
	other := &tables.TableMCPClient{ClientID: "mcp-2", Name: "mcp_two", EndpointSlug: "mcp-two", ConnectionType: string(schemas.MCPConnectionTypeHTTP), ConnectionString: schemas.NewSecretVar("https://mcp2.example/mcp")}
	create(client, other)
	virtualMCP := &tables.TableVirtualMCP{Name: "tools", EndpointSlug: "tools", Enabled: true}
	create(virtualMCP)
	create(
		&tables.TableVirtualKeyMCPConfig{VirtualKeyID: "vk-2", MCPClientID: client.ID, ToolsToExecute: schemas.WhiteList{"*"}},
		&tables.TableVirtualKeyMCPConfig{VirtualKeyID: "vk-2", MCPClientID: other.ID, ToolsToExecute: schemas.WhiteList{"search"}},
		&tables.TableVirtualKeyMCPConfig{VirtualKeyID: "vk-3", MCPClientID: client.ID, ToolsToExecute: schemas.WhiteList{"*"}},
		&tables.TableAgentRegistration{Name: "planner", AgentCardURL: "https://planner.example/card", Enabled: true},
		&tables.TableVirtualKeyAgentGrant{VirtualKeyID: "vk-2", AgentName: "planner"},
		&tables.TableVirtualKeyVirtualMCP{VirtualMCPID: virtualMCP.ID, VirtualKeyID: "vk-2"},
	)
	relay := func(name string, paths ...string) *schemas.RelayConfig {
		cfg := &schemas.RelayConfig{
			Name: name, BaseURL: "https://" + name + ".example.com",
			Auth:       schemas.RelayAuthConfig{Type: schemas.RelayAuthBearer},
			Credential: &schemas.RelayCredential{Value: schemas.NewSecretVar("sk-" + name)},
		}
		for _, path := range paths {
			cfg.Routes = append(cfg.Routes, schemas.RelayRouteConfig{Method: "POST", Path: path})
		}
		require.NoError(t, store.CreateRelay(ctx, cfg, ""))
		return cfg
	}
	stripe := relay("stripe", "/v1/charges", "/v1/refunds")
	relay("github", "/repos/**")
	create(
		&tables.TableVirtualKeyRelayGrant{VirtualKeyID: "vk-2", RelayName: "stripe", Routes: schemas.WhiteList{stripe.Routes[0].ID, stripe.Routes[1].ID}},
		&tables.TableVirtualKeyRelayGrant{VirtualKeyID: "vk-2", RelayName: "github", Routes: schemas.WhiteList{"*"}},
		&tables.TableVirtualKeyRelayGrant{VirtualKeyID: "vk-3", RelayName: "stripe", Routes: schemas.WhiteList{stripe.Routes[1].ID}},
	)

	s := loadedGovernance(t, db)
	requireMemoryMatchesALoad(t, "the load", s, db)
	remove := func(step string, kind Kind, id string) {
		t.Helper()
		queries := countQueries(t, db)
		require.NoError(t, s.Refresh(ctx, []Ref{{Kind: kind, ID: id, Remove: true}}), step)
		require.Empty(t, queries(), "%s: the removal reads nothing", step)
		requireMemoryMatchesALoad(t, step, s, db)
	}

	require.NoError(t, store.DeleteProviderKey(ctx, "openai", "key-2"))
	remove("a provider key's delete", KindProviderKey, "key-2")
	k, _ := s.Collections.VirtualKeys.Get("vk-2")
	require.Equal(t, schemas.WhiteList{}, k.Grants.Providers[0].KeyIDs, "fixture check: the grant listing only key-2 is left listing none")

	require.NoError(t, store.DeleteMCPClientConfig(ctx, "mcp-1"))
	remove("an MCP client's delete", KindMCPClient, "mcp-1")
	require.NoError(t, store.DeleteAgentRegistration(ctx, "planner"))
	remove("an agent's delete", KindAgent, "planner")
	require.NoError(t, store.DeleteVirtualMCP(ctx, virtualMCP.ID))
	remove("a virtual MCP's delete", KindVirtualMCP, registry.VirtualMCPKey(virtualMCP.ID))

	stripe.Routes = stripe.Routes[:1]
	require.NoError(t, store.UpdateRelay(ctx, stripe, ""))
	queries := countQueries(t, db)
	require.NoError(t, s.Refresh(ctx, []Ref{{Kind: KindRelay, ID: "stripe"}}), "a relay save that drops a route")
	require.Zero(t, queries()["governance_virtual_keys"], "a relay save that drops a route reads no key")
	requireMemoryMatchesALoad(t, "a relay save that drops a route", s, db)
	k, _ = s.Collections.VirtualKeys.Get("vk-3")
	require.NotContains(t, registry.GrantedRelays(k.Grants), "stripe", "fixture check: the grant left naming no route is gone")

	require.NoError(t, store.DeleteRelay(ctx, "github"))
	remove("a relay's delete", KindRelay, "github")
	require.NoError(t, store.DeleteProvider(ctx, "openai"))
	remove("a provider's delete", KindProvider, "openai")
	_, ok := s.Collections.Budgets.Get("b-pc")
	require.False(t, ok, "fixture check: the budget of the key's provider config for the deleted provider goes")
	require.NoError(t, store.DeleteCustomer(ctx, "cust-1"))
	remove("a customer's delete", KindCustomer, "cust-1")
	require.NoError(t, store.DeleteTeam(ctx, "team-1"))
	remove("a team's delete", KindTeam, "team-1")
}

// TestLimitOwnersFlagUnheldLimits checks that a store built with LimitOwners reads the owners a
// build adds with the registry's own: a budget or rate limit no registry holder holds is calendar
// aligned when one of the build's owners holds it with its flag on, on the load and on a refresh; a
// limit a registry holder holds keeps that holder's flag whatever the build's owners say; and a read
// of the build's owners that fails fails the refresh, leaving the record as it was.
func TestLimitOwnersFlagUnheldLimits(t *testing.T) {
	ctx := context.Background()
	store := governanceDB(t)
	db := store.DB()
	window := "1m"
	requests := int64(5)
	require.NoError(t, db.Exec("CREATE TABLE build_limit_owners (id VARCHAR(64) PRIMARY KEY, budget_id VARCHAR(64), rate_limit_id VARCHAR(64), calendar_aligned BOOLEAN NOT NULL)").Error)
	owner := func(id, budgetID, rateLimitID string, aligned bool) {
		t.Helper()
		require.NoError(t, db.Exec("INSERT INTO build_limit_owners (id, budget_id, rate_limit_id, calendar_aligned) VALUES (?, ?, ?, ?)", id, budgetID, rateLimitID, aligned).Error)
	}
	rollingTeam := "team-build-rolling"
	require.NoError(t, db.Create(&tables.TableTeam{ID: rollingTeam, Name: "rolling"}).Error)
	require.NoError(t, db.Create(&tables.TableBudget{ID: "b-build-owned", MaxLimit: 1, ResetDuration: "1d"}).Error)
	require.NoError(t, db.Create(&tables.TableBudget{ID: "b-build-plain", MaxLimit: 1, ResetDuration: "1d"}).Error)
	require.NoError(t, db.Create(&tables.TableBudget{ID: "b-build-team", MaxLimit: 1, ResetDuration: "1d", TeamID: &rollingTeam}).Error)
	require.NoError(t, db.Create(&tables.TableRateLimit{ID: "rl-build-owned", RequestMaxLimit: &requests, RequestResetDuration: &window}).Error)
	owner("o-1", "b-build-owned", "", false)
	owner("o-2", "b-build-owned", "rl-build-owned", true)
	owner("o-3", "b-build-team", "", true)

	budgetOwners := []registry.LimitOwner{{From: "build_limit_owners o", Column: "o.budget_id", Calendar: "o.calendar_aligned"}}
	rateLimitOwners := []registry.LimitOwner{{From: "build_limit_owners o", Column: "o.rate_limit_id", Calendar: "o.calendar_aligned"}}
	s, err := New(LimitOwners(budgetOwners, rateLimitOwners))
	require.NoError(t, err)
	t.Cleanup(s.Close)
	require.NoError(t, s.LoadAll(ctx, db))
	cols := s.Collections

	budgetAligned := func(id string) bool {
		b, ok := cols.Budgets.Get(id)
		require.True(t, ok, id)
		return b.IsCalendarAligned
	}
	require.True(t, budgetAligned("b-build-owned"), "an unheld budget an aligned owner holds is calendar aligned")
	require.False(t, budgetAligned("b-build-plain"))
	require.False(t, budgetAligned("b-build-team"), "a team's budget takes its team's flag, not a build owner's")
	r, ok := cols.RateLimits.Get("rl-build-owned")
	require.True(t, ok)
	require.True(t, r.IsCalendarAligned)

	require.NoError(t, db.Exec("UPDATE build_limit_owners SET calendar_aligned = ? WHERE id = ?", false, "o-2").Error)
	require.NoError(t, s.Refresh(ctx, []Ref{{Kind: KindBudget, ID: "b-build-owned"}}))
	require.False(t, budgetAligned("b-build-owned"), "a refresh reads the owners again")

	require.NoError(t, db.Exec("UPDATE build_limit_owners SET calendar_aligned = ? WHERE id = ?", true, "o-2").Error)
	require.NoError(t, db.Exec("DROP TABLE build_limit_owners").Error)
	require.Error(t, s.Refresh(ctx, []Ref{{Kind: KindBudget, ID: "b-build-owned"}}))
	require.False(t, budgetAligned("b-build-owned"), "a failed read leaves the record as it was")
}

// TestKeysShareTheirGrantSet checks that keys granted the same things hold one grant set, that a
// key whose grants change moves to a set of its own, and that a set no key holds any more is
// dropped once the grace period has passed.
func TestKeysShareTheirGrantSet(t *testing.T) {
	ctx := context.Background()
	db := governanceDB(t).DB()
	clock := setClock(t, time.Unix(1_000_000, 0))
	s := loadedGovernance(t, db)
	cols := s.Collections
	grantsOf := func(id string) *registry.GrantSet {
		t.Helper()
		k, ok := cols.VirtualKeys.Get(id)
		require.True(t, ok, id)
		require.NotNil(t, k.Grants, id)
		held, ok := sharedCopy(cols.grantSets, Hash(k.Grants.ID))
		require.True(t, ok, "%s's grant set is held", id)
		require.Same(t, held, k.Grants, "%s holds the shared copy", id)
		return k.Grants
	}
	require.NotSame(t, grantsOf("vk-1"), grantsOf("vk-2"), "vk-1 holds a provider config vk-2 does not")

	require.NoError(t, db.Omit(clause.Associations).Create(&tables.TableVirtualKeyProviderConfig{
		VirtualKeyID: "vk-2", Provider: "openai", AllowedModels: schemas.WhiteList{"*"},
	}).Error)
	require.NoError(t, s.Refresh(ctx, []Ref{{Kind: KindVirtualKey, ID: "vk-2"}}))
	shared := grantsOf("vk-1")
	require.Same(t, shared, grantsOf("vk-2"), "keys granted the same things share one copy of their set")
	k1, _ := cols.VirtualKeys.Get("vk-1")
	k2, _ := cols.VirtualKeys.Get("vk-2")
	require.NotEqual(t, k1.ProviderLimits[0].ConfigID, k2.ProviderLimits[0].ConfigID, "what funds each config stays with its key")

	require.NoError(t, db.Model(&tables.TableVirtualKeyProviderConfig{}).Where("virtual_key_id = ?", "vk-2").
		UpdateColumn("allowed_models", `["gpt-4o"]`).Error)
	require.NoError(t, s.Refresh(ctx, []Ref{{Kind: KindVirtualKey, ID: "vk-2"}}))
	require.NotSame(t, shared, grantsOf("vk-2"), "a key whose grants change moves to its own set")
	require.Same(t, shared, grantsOf("vk-1"))

	require.NoError(t, s.Refresh(ctx, []Ref{{Kind: KindVirtualKey, ID: "vk-1", Remove: true}}))
	*clock = clock.Add(internedGrace + time.Second)
	s.sweep()
	_, held := sharedCopy(cols.grantSets, Hash(shared.ID))
	require.False(t, held, "a set no key holds is dropped after the grace period")
	grantsOf("vk-2")
}

// TestFileRecordsHoldEachKeysGrantSet checks that the records a gateway without a config store
// loads come with their keys' grant sets, so a key built from config.json grants what it declares.
func TestFileRecordsHoldEachKeysGrantSet(t *testing.T) {
	s, err := New()
	require.NoError(t, err)
	t.Cleanup(s.Close)
	fc := registry.FromConfig(registry.FileInput{Governance: &configstore.GovernanceConfig{
		VirtualKeys: []tables.TableVirtualKey{{
			ID: "vk-1", Name: "file", Value: *schemas.NewSecretVar("sk-file"),
			ProviderConfigs: []tables.TableVirtualKeyProviderConfig{{Provider: "openai", AllowedModels: schemas.WhiteList{"*"}}},
		}},
	}})
	require.NoError(t, s.LoadRecords(context.Background(), s.Collections.FileRecords(fc)))
	k, ok := s.Collections.VirtualKeys.Get("vk-1")
	require.True(t, ok)
	set := k.Grants
	require.NotNil(t, set, "the key carries its grant set")
	held, ok := sharedCopy(s.Collections.grantSets, Hash(set.ID))
	require.True(t, ok, "the key's grant set is held")
	require.Same(t, held, set, "the key holds the shared copy")
	require.Len(t, set.Providers, 1)
	require.Equal(t, "openai", set.Providers[0].Provider)
}

// TestCustomersAreFoundByName checks the customer name index: a customer is found by its name,
// and a rename moves it to the new name.
func TestCustomersAreFoundByName(t *testing.T) {
	ctx := context.Background()
	db := governanceDB(t).DB()
	require.NoError(t, db.Omit(clause.Associations).Create(&tables.TableCustomer{ID: "cust-1", Name: "Acme"}).Error)
	s := loadedGovernance(t, db)
	cols := s.Collections
	c, ok := cols.Customers.GetBy(registry.CustomerByName, "Acme")
	require.True(t, ok)
	require.Equal(t, "cust-1", c.ID)

	require.NoError(t, db.Model(&tables.TableCustomer{}).Where("id = ?", "cust-1").UpdateColumn("name", "Acme Corp").Error)
	require.NoError(t, s.Refresh(ctx, []Ref{{Kind: KindCustomer, ID: "cust-1"}}))
	_, ok = cols.Customers.GetBy(registry.CustomerByName, "Acme")
	require.False(t, ok, "the old name finds nothing")
	c, ok = cols.Customers.GetBy(registry.CustomerByName, "Acme Corp")
	require.True(t, ok)
	require.Equal(t, "cust-1", c.ID)
}

// TestKeysAreFoundByCreatorAndBusinessUnit checks the key indexes by creator and by owning business
// unit, and that a key edited to another creator moves between them.
func TestKeysAreFoundByCreatorAndBusinessUnit(t *testing.T) {
	ctx := context.Background()
	db := governanceDB(t).DB()
	ref := func(s string) *string { return &s }
	for _, k := range []*tables.TableVirtualKey{
		{ID: "vk-a", Name: "a", Value: *schemas.NewSecretVar("sk-a"), CreatedByUserID: ref("user-1"), BusinessUnitID: ref("bu-1")},
		{ID: "vk-b", Name: "b", Value: *schemas.NewSecretVar("sk-b"), CreatedByUserID: ref("user-1")},
		{ID: "vk-c", Name: "c", Value: *schemas.NewSecretVar("sk-c")},
	} {
		require.NoError(t, db.Omit(clause.Associations).Create(k).Error)
	}
	s := loadedGovernance(t, db)
	ids := func(index, key string) []string {
		var out []string
		for _, k := range s.Collections.VirtualKeys.List(index, key) {
			out = append(out, k.ID)
		}
		return out
	}
	require.Equal(t, []string{"vk-a", "vk-b"}, ids(registry.VirtualKeyByCreator, "user-1"))
	require.Equal(t, []string{"vk-a"}, ids(registry.VirtualKeyByBusinessUnit, "bu-1"))
	require.Empty(t, ids(registry.VirtualKeyByCreator, ""), "a key with no creator is not listed")

	require.NoError(t, db.Model(&tables.TableVirtualKey{}).Where("id = ?", "vk-b").UpdateColumn("created_by_user_id", "user-2").Error)
	require.NoError(t, s.Refresh(ctx, []Ref{{Kind: KindVirtualKey, ID: "vk-b"}}))
	require.Equal(t, []string{"vk-a"}, ids(registry.VirtualKeyByCreator, "user-1"))
	require.Equal(t, []string{"vk-b"}, ids(registry.VirtualKeyByCreator, "user-2"))
}

// TestUnreadableModelRouterFailsTheLoadAndKeepsItsRecordOnRefresh checks that a router stored in a
// form this version cannot read fails the boot load and a refresh of the whole kind, naming the
// router, and that a refresh of a router that became unreadable fails and keeps its record.
func TestUnreadableModelRouterFailsTheLoadAndKeepsItsRecordOnRefresh(t *testing.T) {
	ctx := context.Background()
	cs := governanceDB(t)
	config := configstore.ComplexityAnalyzerConfig{
		Keywords: configstore.ComplexityEditableKeywordConfig{
			SimpleKeywords: []string{"hello"}, MediumKeywords: []string{"api"}, ComplexKeywords: []string{"tradeoffs"},
		},
	}
	for _, id := range []string{"broken", "fine"} {
		require.NoError(t, cs.CreateModelRouter(ctx, &configstore.ModelRouter{ID: id, Name: id, ComplexityAnalyzerConfig: config}))
	}
	db := cs.DB()
	s := loadedGovernance(t, db)
	fine, ok := s.Collections.ModelRouters.Get("fine")
	require.True(t, ok)

	require.NoError(t, db.Model(&tables.TableModelRouter{}).Where("id = ?", "broken").Update("simple_phrases_json", `["unterminated`).Error)
	boot, err := New()
	require.NoError(t, err)
	t.Cleanup(boot.Close)
	err = boot.LoadAll(ctx, db)
	require.ErrorIs(t, err, configstore.ErrConfigUnreadable, "the boot load fails")
	require.ErrorContains(t, err, `"broken"`, "and names the router")

	err = s.RefreshKind(ctx, KindModelRouter)
	require.ErrorIs(t, err, configstore.ErrConfigUnreadable, "a refresh of the whole kind fails")
	kept, ok := s.Collections.ModelRouters.Get("fine")
	require.True(t, ok)
	require.Same(t, fine, kept, "and publishes nothing")

	require.NoError(t, db.Model(&tables.TableModelRouter{}).Where("id = ?", "fine").Update("simple_phrases_json", `["unterminated`).Error)
	err = s.Refresh(ctx, []Ref{{Kind: KindModelRouter, ID: "fine"}})
	require.ErrorIs(t, err, configstore.ErrConfigUnreadable)
	kept, ok = s.Collections.ModelRouters.Get("fine")
	require.True(t, ok)
	require.Same(t, fine, kept, "a refresh that cannot read the row keeps the record")
}

// TestModelRoutersAreFoundByTheRoutingRulesTheyWereMadeFrom checks that a router is found by each
// routing rule its meta names, in ID order when several routers name one rule, that a router not
// made from a rule is found by none, and that a removed router leaves the index.
func TestModelRoutersAreFoundByTheRoutingRulesTheyWereMadeFrom(t *testing.T) {
	ctx := context.Background()
	cs := governanceDB(t)
	for _, r := range []configstore.ModelRouter{
		{ID: "tier-simple", Name: "Simple tier", Mode: tables.ModelRouterModeConditional, Meta: &tables.ModelRouterMeta{RoutingRuleIDs: []string{"tier-simple", "tier-medium"}}},
		{ID: "promo", Name: "Promo", Mode: tables.ModelRouterModeConditional, Meta: &tables.ModelRouterMeta{RoutingRuleIDs: []string{"promo"}}},
		{ID: "promo-2", Name: "Promo (2)", Mode: tables.ModelRouterModeConditional, Meta: &tables.ModelRouterMeta{RoutingRuleIDs: []string{"promo"}}},
		{ID: "support", Name: "Support desk", Mode: tables.ModelRouterModeConditional},
	} {
		require.NoError(t, cs.CreateModelRouter(ctx, &r))
	}
	s := loadedGovernance(t, cs.DB())
	ids := func(rule string) []string {
		var out []string
		for _, r := range s.Collections.ModelRouters.List(registry.ModelRouterByRoutingRule, rule) {
			out = append(out, r.Router.ID)
		}
		return out
	}

	require.Equal(t, []string{"tier-simple"}, ids("tier-medium"), "a merged rule names the router it went into")
	require.Equal(t, []string{"promo", "promo-2"}, ids("promo"), "a split rule names every piece, in ID order")
	first, ok := s.Collections.ModelRouters.GetBy(registry.ModelRouterByRoutingRule, "promo")
	require.True(t, ok)
	require.Equal(t, "promo", first.Router.ID, "the lowest ID first")
	require.Empty(t, ids("support"), "a router not made from a rule is found by no rule")

	require.NoError(t, cs.DeleteModelRouter(ctx, "promo"))
	require.NoError(t, s.Refresh(ctx, []Ref{{Kind: KindModelRouter, ID: "promo"}}))
	require.Equal(t, []string{"promo-2"}, ids("promo"), "a removed router leaves the index")
}

// TestPromptVersionsAreFoundByNumberAndLatest checks that prompt versions load with their messages,
// are found by prompt and number and as their prompt's latest, follow a refresh of the whole kind,
// and go with their prompt.
func TestPromptVersionsAreFoundByNumberAndLatest(t *testing.T) {
	ctx := context.Background()
	db := governanceDB(t).DB()
	require.NoError(t, db.Create(&tables.TablePrompt{ID: "p1", Name: "Support"}).Error)
	for _, v := range []*tables.TablePromptVersion{
		{PromptID: "p1", VersionNumber: 1},
		{PromptID: "p1", VersionNumber: 2, IsLatest: true},
	} {
		require.NoError(t, db.Omit(clause.Associations).Create(v).Error)
	}
	s := loadedGovernance(t, db)
	prompt, ok := s.Collections.Prompts.Get("p1")
	require.True(t, ok)
	require.Equal(t, "Support", prompt.Name)
	v1, ok := s.Collections.PromptVersions.GetBy(registry.PromptVersionByNumber, registry.PromptVersionKey("p1", 1))
	require.True(t, ok)
	require.Equal(t, 1, v1.VersionNumber)
	latest, ok := s.Collections.PromptVersions.GetBy(registry.PromptVersionLatest, "p1")
	require.True(t, ok)
	require.Equal(t, 2, latest.VersionNumber)

	require.NoError(t, db.Model(&tables.TablePromptVersion{}).Where("prompt_id = ?", "p1").Update("is_latest", false).Error)
	require.NoError(t, db.Omit(clause.Associations).Create(&tables.TablePromptVersion{PromptID: "p1", VersionNumber: 3, IsLatest: true}).Error)
	require.NoError(t, s.RefreshKind(ctx, KindPromptVersion))
	latest, ok = s.Collections.PromptVersions.GetBy(registry.PromptVersionLatest, "p1")
	require.True(t, ok)
	require.Equal(t, 3, latest.VersionNumber)

	require.NoError(t, s.Refresh(ctx, []Ref{{Kind: KindPrompt, ID: "p1", Remove: true}}))
	_, ok = s.Collections.PromptVersions.GetBy(registry.PromptVersionByNumber, registry.PromptVersionKey("p1", 1))
	require.False(t, ok, "a prompt's versions go with it")
}

// TestUnreadablePromptVersionFailsTheLoadAndKeepsRecordsOnRefresh checks that a version whose
// stored JSON does not decode fails the boot load and a refresh of the whole kind, naming the
// version, and that refreshing its prompt by ID fails and keeps the records.
func TestUnreadablePromptVersionFailsTheLoadAndKeepsRecordsOnRefresh(t *testing.T) {
	ctx := context.Background()
	db := governanceDB(t).DB()
	require.NoError(t, db.Create(&tables.TablePrompt{ID: "p1", Name: "Support"}).Error)
	for _, v := range []*tables.TablePromptVersion{
		{PromptID: "p1", VersionNumber: 1},
		{PromptID: "p1", VersionNumber: 2, IsLatest: true},
	} {
		require.NoError(t, db.Omit(clause.Associations).Create(v).Error)
	}
	s := loadedGovernance(t, db)
	fine, ok := s.Collections.PromptVersions.GetBy(registry.PromptVersionByNumber, registry.PromptVersionKey("p1", 1))
	require.True(t, ok)

	var broken tables.TablePromptVersion
	require.NoError(t, db.Session(&gorm.Session{SkipHooks: true}).Where("version_number = ?", 2).First(&broken).Error)
	require.NoError(t, db.Model(&tables.TablePromptVersion{}).Where("version_number = ?", 2).Update("model_params_json", `{"unterminated`).Error)
	boot, err := New()
	require.NoError(t, err)
	t.Cleanup(boot.Close)
	err = boot.LoadAll(ctx, db)
	require.ErrorIs(t, err, configstore.ErrConfigUnreadable, "the boot load fails")
	require.ErrorContains(t, err, fmt.Sprintf("prompt version %d", broken.ID), "and names the version")

	require.ErrorIs(t, s.RefreshKind(ctx, KindPromptVersion), configstore.ErrConfigUnreadable, "a refresh of the whole kind fails")
	err = s.Refresh(ctx, []Ref{{Kind: KindPrompt, ID: "p1"}})
	require.ErrorIs(t, err, configstore.ErrConfigUnreadable)
	kept, ok := s.Collections.PromptVersions.GetBy(registry.PromptVersionByNumber, registry.PromptVersionKey("p1", 1))
	require.True(t, ok)
	require.Same(t, fine, kept, "a refresh that cannot read the rows keeps the records")
}

// TestUnreadableWebhookEndpointFailsTheLoadAndKeepsItsRecordOnRefresh checks that an endpoint
// stored in a form this version cannot read fails the boot load and a refresh of the whole kind,
// naming the endpoint, and that a refresh of it by ID fails and keeps its record.
func TestUnreadableWebhookEndpointFailsTheLoadAndKeepsItsRecordOnRefresh(t *testing.T) {
	ctx := context.Background()
	db := governanceDB(t).DB()
	for _, id := range []string{"broken", "fine"} {
		require.NoError(t, db.Create(&tables.TableWebhookEndpoint{ID: id, Name: id, URL: "https://example.com/" + id, EventsJSON: `[]`}).Error)
	}
	s := loadedGovernance(t, db)
	fine, ok := s.Collections.WebhookEndpoints.Get("fine")
	require.True(t, ok)

	require.NoError(t, db.Model(&tables.TableWebhookEndpoint{}).Where("id = ?", "broken").Update("events_json", `["unterminated`).Error)
	boot, err := New()
	require.NoError(t, err)
	t.Cleanup(boot.Close)
	err = boot.LoadAll(ctx, db)
	require.ErrorIs(t, err, configstore.ErrConfigUnreadable, "the boot load fails")
	require.ErrorContains(t, err, "webhook endpoint broken", "and names the endpoint")
	require.ErrorIs(t, s.RefreshKind(ctx, KindWebhookEndpoint), configstore.ErrConfigUnreadable, "a refresh of the whole kind fails")

	require.NoError(t, db.Model(&tables.TableWebhookEndpoint{}).Where("id = ?", "fine").Update("events_json", `["unterminated`).Error)
	require.ErrorIs(t, s.Refresh(ctx, []Ref{{Kind: KindWebhookEndpoint, ID: "fine"}}), configstore.ErrConfigUnreadable)
	kept, ok := s.Collections.WebhookEndpoints.Get("fine")
	require.True(t, ok)
	require.Same(t, fine, kept, "a refresh that cannot read the row keeps the record")
}
