package registry

import (
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"io"
	"math"
	"slices"

	"github.com/maximhq/bifrost/core/schemas"
)

// GrantSetID identifies a grant set by its content: owners granted the same things hold the same
// ID.
type GrantSetID [16]byte

// GrantSet is what an owner may use: providers and their models and keys, MCP tools, virtual
// MCPs, agents and relays. It has no row of its own. A read of an owner builds it from the owner's
// grant rows, and the live store keeps one copy per content, shared by every owner granted the
// same things. It is never changed once built.
type GrantSet struct {
	// ID is the set's content hash, set when the set is built.
	ID                GrantSetID
	AllowAllProviders bool
	// Providers are the owner's provider configs' grants, in the order the configs were read.
	Providers []ProviderGrant
	// MCP are the owner's MCP configs' grants, in the order the configs were read.
	MCP []MCPGrant
	// VirtualMCPIDs are the virtual MCPs assigned to the owner, ascending.
	VirtualMCPIDs []uint
	Agents        []string
	// Relays are the owner's relay grants, each with the routes it allows.
	Relays []schemas.RelayPermit
}

// ProviderGrant is one provider config's grant: the provider, its weight, which models it allows
// and blocks, and which of the provider's keys it may use. A key is named by its key_id; the key
// itself lives on its provider's record, so a grant holds no copy of it.
type ProviderGrant struct {
	Provider          string
	Weight            *float64
	AllowedModels     schemas.WhiteList
	BlacklistedModels schemas.BlackList
	// KeyIDs lists the key_ids the grant allows, or ["*"] when it allows every key of the provider.
	KeyIDs schemas.WhiteList
}

// MCPGrant is one MCP config's grant: the client and the tools it may execute. ClientRowID is set
// only when the holder's rows reference the client's row (a virtual key's configs, and holders whose
// rows preload the client); a grant set built from rows that reference the client by client_id alone
// carries ClientID only. A grant holds no name: a reader takes the client's current name from the
// MCP clients collection by ClientID, so a rename changes no holder's record.
type MCPGrant struct {
	// ClientRowID is the client's row ID, the config's mcp_client_id; 0 when the holder's rows
	// name the client by client_id only.
	ClientRowID uint
	// ClientID is the client's client_id, always set.
	ClientID string
	Tools    schemas.WhiteList
}

// ProviderLimit is what funds one of an owner's provider configs: its row ID and the budgets and
// rate limit it holds. These differ per owner, so they stay on the owner's record.
type ProviderLimit struct {
	ConfigID    uint
	Provider    string
	BudgetIDs   []string
	RateLimitID string
}

// GrantedProviders lists the providers g's provider configs name, by name; none for a nil set.
func GrantedProviders(g *GrantSet) []string {
	if g == nil || len(g.Providers) == 0 {
		return nil
	}
	out := make([]string, 0, len(g.Providers))
	for _, p := range g.Providers {
		out = append(out, p.Provider)
	}
	return out
}

// GrantedProviderKeys lists the key_ids g's provider configs name. A config that allows every key
// of its provider ("*") names none: deleting one of those keys removes no grant row.
func GrantedProviderKeys(g *GrantSet) []string {
	if g == nil {
		return nil
	}
	var out []string
	for _, p := range g.Providers {
		for _, id := range p.KeyIDs {
			if id != "*" {
				out = append(out, id)
			}
		}
	}
	return out
}

// GrantedMCPClients lists the MCP clients g grants, by client_id.
func GrantedMCPClients(g *GrantSet) []string {
	if g == nil || len(g.MCP) == 0 {
		return nil
	}
	out := make([]string, 0, len(g.MCP))
	for _, m := range g.MCP {
		out = append(out, m.ClientID)
	}
	return out
}

// GrantedAgents lists the agents g grants, by name.
func GrantedAgents(g *GrantSet) []string {
	if g == nil {
		return nil
	}
	return g.Agents
}

// GrantedRelays lists the relays g grants, by name.
func GrantedRelays(g *GrantSet) []string {
	if g == nil || len(g.Relays) == 0 {
		return nil
	}
	out := make([]string, 0, len(g.Relays))
	for _, r := range g.Relays {
		out = append(out, r.Relay)
	}
	return out
}

// GrantedRelayRoutes lists the relay routes g grants by ID, by primary key (RelayRouteKey). A grant
// of every route of a relay names none.
func GrantedRelayRoutes(g *GrantSet) []string {
	if g == nil {
		return nil
	}
	var out []string
	for _, r := range g.Relays {
		if r.Routes.IsUnrestricted() {
			continue
		}
		for _, id := range r.Routes {
			out = append(out, RelayRouteKey(r.Relay, id))
		}
	}
	return out
}

// GrantedVirtualMCPs lists the virtual MCPs assigned in g, by primary key (VirtualMCPKey).
func GrantedVirtualMCPs(g *GrantSet) []string {
	if g == nil || len(g.VirtualMCPIDs) == 0 {
		return nil
	}
	out := make([]string, 0, len(g.VirtualMCPIDs))
	for _, id := range g.VirtualMCPIDs {
		out = append(out, VirtualMCPKey(id))
	}
	return out
}

// PoolKey is the set's key in the shared pool of grant sets: its content hash, set when the set is
// sealed.
func (g *GrantSet) PoolKey() [16]byte { return g.ID }

// SealGrantSet sets g's ID from its content and returns g. Every field is written length-prefixed,
// with nil apart from empty, so two sets that differ in anything differ in what is hashed. A set is
// sealed once, after it is built and before it is interned.
func SealGrantSet(g *GrantSet) *GrantSet {
	w := NewContentHasher()
	w.Flag(g.AllowAllProviders)
	w.Count(len(g.Providers), g.Providers == nil)
	for i := range g.Providers {
		p := &g.Providers[i]
		w.Str(p.Provider)
		w.Flag(p.Weight != nil)
		if p.Weight != nil {
			w.Num(math.Float64bits(*p.Weight))
		}
		w.Strs(p.AllowedModels)
		w.Strs(p.BlacklistedModels)
		w.Strs(p.KeyIDs)
	}
	w.Count(len(g.MCP), g.MCP == nil)
	for i := range g.MCP {
		m := &g.MCP[i]
		w.Num(uint64(m.ClientRowID))
		w.Str(m.ClientID)
		w.Strs(m.Tools)
	}
	w.Count(len(g.VirtualMCPIDs), g.VirtualMCPIDs == nil)
	for _, id := range g.VirtualMCPIDs {
		w.Num(uint64(id))
	}
	w.Strs(g.Agents)
	w.Count(len(g.Relays), g.Relays == nil)
	for i := range g.Relays {
		w.Str(g.Relays[i].Relay)
		w.Strs(g.Relays[i].Routes)
	}
	g.ID = w.Sum()
	return g
}

// The Without methods return a set as deleting one record leaves an owner's grant rows: without
// the grants that named it, sealed, or the set itself when it names none of it, so owners sharing a
// set keep sharing it. A nil set returns nil. A list that loses entries stays a list, empty or not,
// as the loaders build one for an owner whose rows were read, except the virtual MCP IDs, which a
// loader leaves nil for an owner with none assigned.

// WithoutProvider drops the grants of provider: its delete deletes the owners' provider configs
// for it.
func (g *GrantSet) WithoutProvider(provider string) *GrantSet {
	if g == nil || !slices.ContainsFunc(g.Providers, func(p ProviderGrant) bool { return p.Provider == provider }) {
		return g
	}
	next := *g
	next.Providers = slices.DeleteFunc(slices.Clone(g.Providers), func(p ProviderGrant) bool { return p.Provider == provider })
	return SealGrantSet(&next)
}

// WithoutKey drops keyID from the key lists of the provider grants: a key's delete deletes the rows
// that list it under the owners' provider configs, which stay. A grant of every key is left as it is.
func (g *GrantSet) WithoutKey(keyID string) *GrantSet {
	if g == nil {
		return g
	}
	var providers []ProviderGrant
	for i, p := range g.Providers {
		if !slices.Contains(p.KeyIDs, keyID) || slices.Contains(p.KeyIDs, "*") {
			continue
		}
		if providers == nil {
			providers = slices.Clone(g.Providers)
		}
		providers[i].KeyIDs = slices.DeleteFunc(slices.Clone(p.KeyIDs), func(id string) bool { return id == keyID })
	}
	if providers == nil {
		return g
	}
	next := *g
	next.Providers = providers
	return SealGrantSet(&next)
}

// WithoutMCPClient drops the grants of the MCP client clientID: its delete deletes the owners' MCP
// configs for it. A grant that holds another row ID than rowID names a client created again under
// the same ID since, and stays; rowID 0, or a grant holding none, matches by clientID alone.
func (g *GrantSet) WithoutMCPClient(clientID string, rowID uint) *GrantSet {
	names := func(m MCPGrant) bool {
		return m.ClientID == clientID && (rowID == 0 || m.ClientRowID == 0 || m.ClientRowID == rowID)
	}
	if g == nil || !slices.ContainsFunc(g.MCP, names) {
		return g
	}
	next := *g
	next.MCP = slices.DeleteFunc(slices.Clone(g.MCP), names)
	return SealGrantSet(&next)
}

// WithoutAgent drops the grant of the agent name: its delete deletes the owners' agent grants.
func (g *GrantSet) WithoutAgent(name string) *GrantSet {
	if g == nil || !slices.Contains(g.Agents, name) {
		return g
	}
	next := *g
	next.Agents = slices.DeleteFunc(slices.Clone(g.Agents), func(a string) bool { return a == name })
	return SealGrantSet(&next)
}

// WithoutVirtualMCP drops the virtual MCP id from the assigned ones: its delete deletes the
// owners' assignments.
func (g *GrantSet) WithoutVirtualMCP(id uint) *GrantSet {
	if g == nil || !slices.Contains(g.VirtualMCPIDs, id) {
		return g
	}
	next := *g
	next.VirtualMCPIDs = slices.DeleteFunc(slices.Clone(g.VirtualMCPIDs), func(v uint) bool { return v == id })
	if len(next.VirtualMCPIDs) == 0 {
		next.VirtualMCPIDs = nil
	}
	return SealGrantSet(&next)
}

// WithoutRelay drops the grant of the relay name: its delete deletes the owners' relay grants.
func (g *GrantSet) WithoutRelay(name string) *GrantSet {
	if g == nil || !slices.ContainsFunc(g.Relays, func(r schemas.RelayPermit) bool { return r.Relay == name }) {
		return g
	}
	next := *g
	next.Relays = slices.DeleteFunc(slices.Clone(g.Relays), func(r schemas.RelayPermit) bool { return r.Relay == name })
	return SealGrantSet(&next)
}

// WithoutRelayRoute drops the route of relay from the grants that list it: a relay save that
// drops a route prunes it from the owners' grants, and deletes a grant left naming no route. A
// grant of every route of the relay is left as it is.
func (g *GrantSet) WithoutRelayRoute(relay, route string) *GrantSet {
	if g == nil {
		return g
	}
	var relays []schemas.RelayPermit
	dropped := false
	for i, r := range g.Relays {
		if r.Relay != relay || r.Routes == nil || r.Routes.IsUnrestricted() || !slices.Contains(r.Routes, route) {
			continue
		}
		if relays == nil {
			relays = slices.Clone(g.Relays)
		}
		relays[i].Routes = slices.DeleteFunc(slices.Clone(r.Routes), func(id string) bool { return id == route })
		dropped = dropped || len(relays[i].Routes) == 0
	}
	if relays == nil {
		return g
	}
	if dropped {
		relays = slices.DeleteFunc(relays, func(r schemas.RelayPermit) bool { return r.Relay == relay && len(r.Routes) == 0 })
	}
	next := *g
	next.Relays = relays
	return SealGrantSet(&next)
}

// ContentHasher writes a value's fields into a SHA-256 hash for interning by content. Every field
// is written length-prefixed, and a nil list apart from an empty one, so two values that differ in
// anything differ in what is hashed. Any value interned by content can use it, so each only lists
// the fields it hashes.
type ContentHasher struct{ h hash.Hash }

// NewContentHasher returns an empty hasher.
func NewContentHasher() ContentHasher { return ContentHasher{h: sha256.New()} }

// Num writes n.
func (w ContentHasher) Num(n uint64) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], n)
	w.h.Write(b[:])
}

// Flag writes b.
func (w ContentHasher) Flag(b bool) {
	if b {
		w.Num(1)
		return
	}
	w.Num(0)
}

// Count writes a list's length, or a marker no length can take when the list is nil.
func (w ContentHasher) Count(n int, isNil bool) {
	if isNil {
		w.Num(math.MaxUint64)
		return
	}
	w.Num(uint64(n))
}

// Str writes s, length first.
func (w ContentHasher) Str(s string) {
	w.Num(uint64(len(s)))
	io.WriteString(w.h, s)
}

// Strs writes a list of strings.
func (w ContentHasher) Strs(ss []string) {
	w.Count(len(ss), ss == nil)
	for _, s := range ss {
		w.Str(s)
	}
}

// Sum returns the first 128 bits of the hash, the size of an interned value's ID.
func (w ContentHasher) Sum() [16]byte {
	var out [16]byte
	copy(out[:], w.h.Sum(nil))
	return out
}
