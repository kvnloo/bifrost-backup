package configstore

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestWithDeleteAddsEachTableOnce checks the mark's own rules: tables add up in the order they were
// marked, a table marked twice is listed once, and a context with no mark, or none at all, lists none.
func TestWithDeleteAddsEachTableOnce(t *testing.T) {
	require.Nil(t, DeletesOf(context.Background()))
	require.Nil(t, DeletesOf(nil)) //nolint:staticcheck // a nil context lists no delete
	ctx := WithDelete(context.Background(), "config_providers")
	ctx = WithDelete(ctx, "config_keys")
	ctx = WithDelete(ctx, "config_providers")
	require.Equal(t, []string{"config_providers", "config_keys"}, DeletesOf(ctx))
}

// TestEveryDeleteMarksItsStatementsWithTheTableOfTheRowItDeletes checks that each store delete of a
// record other records name runs its statements under WithDelete with the deleted row's table, the
// statements that drop or rewrite the rows naming that row included: the grants of a deleted MCP
// client, Virtual MCP, agent, relay, relay route, provider key or provider, and the keys and teams
// naming a deleted team or customer. A write outside a delete carries no mark.
func TestEveryDeleteMarksItsStatementsWithTheTableOfTheRowItDeletes(t *testing.T) {
	ctx := context.Background()
	store := setupRDBTestStore(t)
	db := store.DB()
	seen := map[string][]string{}
	record := func(tx *gorm.DB) {
		seen[tx.Statement.Table] = append(seen[tx.Statement.Table], strings.Join(DeletesOf(tx.Statement.Context), ","))
	}
	require.NoError(t, db.Callback().Delete().Before("gorm:delete").Register("test:delete_marks", record))
	require.NoError(t, db.Callback().Update().Before("gorm:update").Register("test:update_marks", record))
	// marked runs write and requires that every statement it sent on each of tables carried mark, and
	// that it sent at least one on each.
	marked := func(write func() error, mark string, tables ...string) {
		t.Helper()
		clear(seen)
		require.NoError(t, write())
		for _, table := range tables {
			require.NotEmpty(t, seen[table], "no statement on %s", table)
			for _, marks := range seen[table] {
				require.Contains(t, strings.Split(marks, ","), mark, "a statement on %s", table)
			}
		}
	}

	for _, id := range []string{"vk1", "vk2"} {
		require.NoError(t, store.CreateVirtualKey(ctx, &tables.TableVirtualKey{ID: id, Name: id, Value: *schemas.NewSecretVar("sk-" + id), IsActive: schemas.Ptr(true)}))
	}

	clear(seen)
	require.NoError(t, db.Model(&tables.TableVirtualKey{ID: "vk1"}).Update("description", "plain").Error)
	require.Equal(t, []string{""}, seen["governance_virtual_keys"], "an update outside a delete carries no mark")

	require.NoError(t, store.CreateMCPClientConfig(ctx, &schemas.MCPClientConfig{ID: "m1", Name: "m1", ConnectionType: schemas.MCPConnectionTypeHTTP,
		ConnectionString: schemas.NewSecretVar("http://localhost:1")}, nil))
	var client tables.TableMCPClient
	require.NoError(t, db.Where("client_id = ?", "m1").First(&client).Error)
	require.NoError(t, db.Create(&tables.TableVirtualKeyMCPConfig{VirtualKeyID: "vk1", MCPClientID: client.ID}).Error)
	marked(func() error { return store.DeleteMCPClientConfig(ctx, "m1") }, "config_mcp_clients",
		"governance_virtual_key_mcp_configs", "config_mcp_clients")

	vmcp := &tables.TableVirtualMCP{Name: "research", Enabled: true}
	require.NoError(t, store.CreateVirtualMCP(ctx, vmcp))
	require.NoError(t, store.AttachVirtualMCPToVirtualKey(ctx, vmcp.ID, "vk1"))
	marked(func() error { return store.DeleteVirtualMCP(ctx, vmcp.ID) }, tables.TableVirtualMCP{}.TableName(),
		tables.TableVirtualKeyVirtualMCP{}.TableName(), tables.TableVirtualMCP{}.TableName())

	require.NoError(t, store.CreateAgentRegistration(ctx, &schemas.AgentRegistration{Name: "a1", AgentCardURL: "https://example.com", Enabled: true,
		VirtualKeyIDs: []string{"vk1"}, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()}))
	marked(func() error { return store.DeleteAgentRegistration(ctx, "a1") }, "config_agent_registrations",
		"governance_virtual_key_agent_grants", "config_agent_registrations")

	relay := testRelay("tavily")
	relay.Routes = append(relay.Routes, schemas.RelayRouteConfig{Method: "GET", Path: "/extract"})
	require.NoError(t, store.CreateRelay(ctx, relay, ""))
	saved, err := store.GetRelay(ctx, "tavily")
	require.NoError(t, err)
	require.Len(t, saved.Routes, 2)
	require.NoError(t, store.ReplaceVirtualKeyRelayGrants(ctx, "vk1", []tables.TableVirtualKeyRelayGrant{{RelayName: "tavily", Routes: schemas.WhiteList{saved.Routes[1].ID}}}))
	require.NoError(t, store.ReplaceVirtualKeyRelayGrants(ctx, "vk2", []tables.TableVirtualKeyRelayGrant{{RelayName: "tavily", Routes: schemas.WhiteList{saved.Routes[0].ID, saved.Routes[1].ID}}}))
	saved.Routes = saved.Routes[:1]
	marked(func() error { return store.UpdateRelay(ctx, saved, "") }, "config_relay_routes", "governance_virtual_key_relay_grants")
	marked(func() error { return store.DeleteRelay(ctx, "tavily") }, "config_relays", "governance_virtual_key_relay_grants", "config_relays")

	provider := tables.TableProvider{Name: "openai"}
	require.NoError(t, db.Create(&provider).Error)
	key := tables.TableKey{Name: "k1", KeyID: "key-1", Provider: "openai", ProviderID: provider.ID, Value: *schemas.NewSecretVar("sk-k1")}
	require.NoError(t, db.Create(&key).Error)
	require.NoError(t, store.CreateVirtualKeyProviderConfig(ctx, &tables.TableVirtualKeyProviderConfig{VirtualKeyID: "vk1", Provider: "openai", Keys: []tables.TableKey{key}}))
	marked(func() error { return store.DeleteProviderKey(ctx, "openai", "key-1") }, "config_keys",
		"governance_virtual_key_provider_config_keys", "config_keys")
	marked(func() error { return store.DeleteProvider(ctx, "openai") }, "config_providers",
		"governance_virtual_key_provider_configs", "config_providers")

	require.NoError(t, store.CreateCustomer(ctx, &tables.TableCustomer{ID: "c1", Name: "c1"}))
	require.NoError(t, store.CreateTeam(ctx, &tables.TableTeam{ID: "t1", Name: "t1"}))
	require.NoError(t, db.Model(&tables.TableVirtualKey{ID: "vk1"}).Update("team_id", "t1").Error)
	marked(func() error { return store.DeleteTeam(ctx, "t1") }, "governance_teams", "governance_virtual_keys", "governance_teams")

	require.NoError(t, store.CreateTeam(ctx, &tables.TableTeam{ID: "t2", Name: "t2", CustomerID: schemas.Ptr("c1")}))
	require.NoError(t, db.Model(&tables.TableVirtualKey{ID: "vk2"}).Update("customer_id", "c1").Error)
	marked(func() error { return store.DeleteCustomer(ctx, "c1") }, "governance_customers",
		"governance_virtual_keys", "governance_teams", "governance_customers")
}
