package livestore

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// refTargetRow, refHolderRow and refNoteRow are the schema of the References tests: a holder names any
// number of targets, kept as a comma-separated list, and a note belongs to one target.
type refTargetRow struct {
	ID string `gorm:"primaryKey"`
}

// TableName names the targets table.
func (refTargetRow) TableName() string { return "targets" }

type refHolderRow struct {
	ID      string `gorm:"primaryKey"`
	Targets string
}

// TableName names the holders table.
func (refHolderRow) TableName() string { return "holders" }

type refNoteRow struct {
	ID       string `gorm:"primaryKey"`
	TargetID string
}

// TableName names the notes table.
func (refNoteRow) TableName() string { return "notes" }

// refTarget, refHolder and refNote are the records the rows build.
type refTarget struct{ ID string }

type refHolder struct {
	ID      string
	Targets []string
}

type refNote struct{ ID, TargetID string }

// holderID and noteID key holders and notes; buildNote builds a note from its row.
func holderID(h *refHolder) string    { return h.ID }
func noteID(n *refNote) string        { return n.ID }
func buildNote(r refNoteRow) *refNote { return &refNote{ID: r.ID, TargetID: r.TargetID} }

// refMemberRow is a member: a record that names targets through the part it shares with other
// members.
type refMemberRow struct {
	ID     string `gorm:"primaryKey"`
	PartID string
}

// TableName names the members table.
func (refMemberRow) TableName() string { return "members" }

// refPart is what members share; refMember holds its part's shared copy.
type refPart struct{ Targets []string }

type refMember struct {
	ID   string
	Part *refPart
}

// refParts are the parts members share: part a names t1, part b names t2, and part c names both.
var refParts = map[string]*refPart{"a": {Targets: []string{"t1"}}, "b": {Targets: []string{"t2"}}, "c": {Targets: []string{"t1", "t2"}}}

// withoutTarget returns targets without the removed one, nil when none is left, as the loaders
// build an empty list.
func withoutTarget(targets []string, removed string) []string {
	out := slices.DeleteFunc(slices.Clone(targets), func(id string) bool { return id == removed })
	if len(out) == 0 {
		return nil
	}
	return out
}

// holderWithoutTarget drops the removed target from h's targets, as the target's delete rewrites
// the holder's row; h itself when it does not name it.
func holderWithoutTarget(h *refHolder, removed Removed) (*refHolder, []Ref) {
	if !slices.Contains(h.Targets, removed.ID) {
		return h, nil
	}
	next := *h
	next.Targets = withoutTarget(h.Targets, removed.ID)
	return &next, nil
}

// refFixture is a store where holders refer to targets (SetNull, found by reading every holder),
// notes refer to their target (Cascade, found through an index) and members refer to targets
// through the part they share (SetNull, a member whose part names no target left is removed).
type refFixture struct {
	db          *gorm.DB
	s           *Store
	targets     *Collection[refTarget]
	holders     *Collection[refHolder]
	notes       *Collection[refNote]
	holderReads atomic.Int32                 // calls to the holders ByID read
	holderErr   atomic.Pointer[func() error] // fails the holders ByID read when it returns an error
	holderHook  atomic.Pointer[func()]       // runs inside the holders ByID read, after the query
	noteReads   atomic.Int32                 // calls to the notes ByID read
	noteHook    atomic.Pointer[func()]       // runs inside the notes ByID read, after the query
	memberHook  atomic.Pointer[func()]       // runs inside the members ByID read, after the query
	members     *Collection[refMember]
	partChecks  atomic.Int32 // calls to the members' names, one per part checked
	partClears  atomic.Int32 // calls to the members' clearPart, one per part cleared
}

// newRefFixture registers targets, holders, notes and members over a fresh database with two
// targets, three holders, two notes and ten members, and loads it.
func newRefFixture(t *testing.T) *refFixture {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := db.AutoMigrate(&refTargetRow{}, &refHolderRow{}, &refNoteRow{}, &refMemberRow{}); err != nil {
		t.Fatal(err)
	}
	f := &refFixture{db: db, s: newStore()}
	t.Cleanup(f.s.Close)
	if f.targets, err = f.s.Register(Kind("target"), nil, rowLoader(func(t *refTarget) string { return t.ID }, func(r refTargetRow) *refTarget { return &refTarget{ID: r.ID} }, nil)); err != nil {
		t.Fatal(err)
	}
	holders := rowLoader(holderID, func(r refHolderRow) *refHolder {
		h := &refHolder{ID: r.ID}
		if r.Targets != "" {
			h.Targets = strings.Split(r.Targets, ",")
		}
		return h
	}, func() error {
		f.holderReads.Add(1)
		if fn := f.holderErr.Load(); fn != nil {
			return (*fn)()
		}
		return nil
	})
	if f.holders, err = f.s.Register(Kind("holder"), []Kind{"target"}, afterRead(holders, &f.holderHook),
		References(Kind("target"), func(h *refHolder) []string { return h.Targets }, SetNull(holderWithoutTarget)),
	); err != nil {
		t.Fatal(err)
	}
	notes := rowLoader(noteID, buildNote, func() error {
		f.noteReads.Add(1)
		return nil
	})
	if f.notes, err = f.s.Register(Kind("note"), []Kind{"target"}, afterRead(notes, &f.noteHook),
		MultiIndex("by_target", func(n *refNote) []string { return []string{n.TargetID} }),
		ReferencesByIndex[refNote](Kind("target"), "by_target", nil, Cascade),
	); err != nil {
		t.Fatal(err)
	}
	if f.members, err = f.s.Register(Kind("member"), []Kind{"target"},
		afterRead(rowLoader(func(m *refMember) string { return m.ID }, func(r refMemberRow) *refMember { return &refMember{ID: r.ID, Part: refParts[r.PartID]} }, nil), &f.memberHook),
		referencesVia(Kind("target"), func(m *refMember) *refPart { return m.Part }, func(p *refPart) []string {
			f.partChecks.Add(1)
			return p.Targets
		}, f.partWithoutTarget, memberWithPart),
	); err != nil {
		t.Fatal(err)
	}
	members := make([]refMemberRow, 0, 10)
	for i := range 10 {
		part := "a"
		if i%2 == 1 {
			part = "b"
		}
		members = append(members, refMemberRow{ID: "m" + string(rune('0'+i)), PartID: part})
	}
	mustCreate(t, db, members)
	mustCreate(t, db, []refTargetRow{{ID: "t1"}, {ID: "t2"}})
	mustCreate(t, db, []refHolderRow{{ID: "h1", Targets: "t1,t2"}, {ID: "h2", Targets: "t2"}, {ID: "h3"}})
	mustCreate(t, db, []refNoteRow{{ID: "n1", TargetID: "t1"}, {ID: "n2", TargetID: "t2"}})
	if err := f.s.LoadAll(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	f.holderReads.Store(0)
	f.noteReads.Store(0)
	f.partChecks.Store(0)
	return f
}

// afterRead returns l with hook, when set, run inside every ByID read once its query returned.
func afterRead[T any](l Loader[T], hook *atomic.Pointer[func()]) Loader[T] {
	byID := l.ByID
	l.ByID = func(ctx context.Context, db *gorm.DB, ids []string) ([]*T, error) {
		recs, err := byID(ctx, db, ids)
		if h := hook.Load(); h != nil {
			(*h)()
		}
		return recs, err
	}
	return l
}

// partWithoutTarget returns p without the removed target, counting the call; p itself when it does
// not name it.
func (f *refFixture) partWithoutTarget(p *refPart, removed Removed) *refPart {
	f.partClears.Add(1)
	if !slices.Contains(p.Targets, removed.ID) {
		return p
	}
	return &refPart{Targets: withoutTarget(p.Targets, removed.ID)}
}

// memberWithPart returns m holding part, as the delete of a target leaves it: m itself when the
// part did not change, and nil, removing the member, when its part names no target left.
func memberWithPart(m *refMember, part *refPart, _ Removed) (*refMember, []Ref) {
	if part == m.Part {
		return m, nil
	}
	if part == nil || len(part.Targets) == 0 {
		return nil, nil
	}
	next := *m
	next.Part = part
	return &next, nil
}

// rowLoader is a Loader over the table of R, building each record with build and keying it by id;
// before, when set, runs ahead of every ByID read and fails it with the error it returns.
func rowLoader[R any, T any](id func(*T) string, build func(R) *T, before func() error) Loader[T] {
	recs := func(rows []R) []*T {
		out := make([]*T, 0, len(rows))
		for _, r := range rows {
			out = append(out, build(r))
		}
		return out
	}
	return Loader[T]{
		ID: id,
		Page: func(ctx context.Context, db *gorm.DB, after string, limit int) ([]*T, string, error) {
			var rows []R
			if err := db.WithContext(ctx).Where("id > ?", after).Order("id").Limit(limit).Find(&rows).Error; err != nil {
				return nil, "", err
			}
			out := recs(rows)
			return out, nextCursor(len(out), limit, func() string { return id(out[len(out)-1]) }), nil
		},
		ByID: func(ctx context.Context, db *gorm.DB, want []string) ([]*T, error) {
			if before != nil {
				if err := before(); err != nil {
					return nil, err
				}
			}
			var rows []R
			if err := db.WithContext(ctx).Where("id IN ?", want).Find(&rows).Error; err != nil {
				return nil, err
			}
			return recs(rows), nil
		},
	}
}

// TestRemovingAReferencedRecordClearsOnlyTheRecordsNamingIt removes a target: the holder naming it
// is cleared in memory to name only the other target, a holder naming only that target keeps its
// record, and no holder is read.
func TestRemovingAReferencedRecordClearsOnlyTheRecordsNamingIt(t *testing.T) {
	f := newRefFixture(t)
	h2, _ := f.holders.Get("h2")
	if err := f.s.Refresh(context.Background(), []Ref{{Kind: "target", ID: "t1", Remove: true}}); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.targets.Get("t1"); ok {
		t.Fatal("the removed refTarget is still held")
	}
	h1, ok := f.holders.Get("h1")
	if !ok || strings.Join(h1.Targets, ",") != "t2" {
		t.Fatalf("h1 = %+v, want it cleared to name only t2", h1)
	}
	if got, _ := f.holders.Get("h2"); got != h2 {
		t.Fatalf("h2 = %+v, want the record naming only t2 left as it was", got)
	}
	if got := f.holderReads.Load(); got != 0 {
		t.Fatalf("refHolder reads = %d, want none", got)
	}
}

// TestRefreshingAReferencedRecordReadsNoRecordNamingIt refreshes a target many holders name:
// nothing naming it is read.
func TestRefreshingAReferencedRecordReadsNoRecordNamingIt(t *testing.T) {
	f := newRefFixture(t)
	if err := f.s.Refresh(context.Background(), []Ref{{Kind: "target", ID: "t2"}}); err != nil {
		t.Fatal(err)
	}
	if got := f.holderReads.Load(); got != 0 {
		t.Fatalf("refHolder reads = %d, want none", got)
	}
	if got := f.noteReads.Load(); got != 0 {
		t.Fatalf("refNote reads = %d, want none", got)
	}
}

// TestARemovalClearsTheRecordsNamingItWhileTheirReadsFail removes a target while every holder read
// fails: the target is gone, the holder naming it is cleared, and Refresh returns no error, since
// the removal reads nothing.
func TestARemovalClearsTheRecordsNamingItWhileTheirReadsFail(t *testing.T) {
	f := newRefFixture(t)
	fail := func() error { return errors.New("read failed") }
	f.holderErr.Store(&fail)
	if err := f.s.Refresh(context.Background(), []Ref{{Kind: "target", ID: "t1", Remove: true}}); err != nil {
		t.Fatalf("Refresh = %v, want the removal to read nothing that can fail", err)
	}
	if _, ok := f.targets.Get("t1"); ok {
		t.Fatal("the removal did not stand")
	}
	if h1, ok := f.holders.Get("h1"); !ok || strings.Join(h1.Targets, ",") != "t2" {
		t.Fatalf("h1 = %+v, want it cleared to name only t2", h1)
	}
	if got := f.holderReads.Load(); got != 0 {
		t.Fatalf("refHolder reads = %d, want none", got)
	}
}

// TestARemovalClearsARecordNamingItOnceThatRecordsRefreshPublished removes a target while a refresh
// of a holder naming it has read the holder's row from before the delete and waits: the removal
// holds the lock of every record it clears, so it waits for that refresh to publish and clears the
// holder after it, and the holder ends without the target.
func TestARemovalClearsARecordNamingItOnceThatRecordsRefreshPublished(t *testing.T) {
	ctx := context.Background()
	f := newRefFixture(t)
	target, holder := Ref{Kind: "target", ID: "t1"}, Ref{Kind: "holder", ID: "h1"}
	requireDistinctStripes(t, target, holder)
	queried, release := holdFirstRead(t, &f.holderHook)
	inFlight := make(chan error, 1)
	go func() { inFlight <- f.s.Refresh(ctx, []Ref{holder}) }()
	waitStarted(t, queried, inFlight)

	if err := f.db.Delete(&refTargetRow{ID: "t1"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.db.Model(&refHolderRow{ID: "h1"}).Update("targets", "t2").Error; err != nil {
		t.Fatal(err)
	}
	removal := make(chan error, 1)
	go func() { removal <- f.s.Refresh(ctx, []Ref{{Kind: target.Kind, ID: target.ID, Remove: true}}) }()
	select {
	case err := <-removal:
		t.Fatalf("the removal returned (%v) while a refresh held the lock of h1, a record it clears", err)
	case <-time.After(100 * time.Millisecond):
	}
	if _, ok := f.targets.Get("t1"); !ok {
		t.Fatal("the removal published before it held the lock of h1, a record it clears")
	}
	release()
	waitRefreshes(t, inFlight, 1)
	waitRefreshes(t, removal, 1)
	if _, ok := f.targets.Get("t1"); ok {
		t.Fatal("the removed refTarget is still held")
	}
	if h1, ok := f.holders.Get("h1"); !ok || strings.Join(h1.Targets, ",") != "t2" {
		t.Fatalf("h1 = %+v, want it naming only t2", h1)
	}
}

// TestARefreshWhoseReadAnotherRemovalOutranReadsAgain removes a target while a refresh has read, from
// before the delete, a record that names it and that memory does not hold as naming it. The removal
// finds nothing to clear and waits for no lock, and the refresh reads the record again instead of
// publishing the dead reference, however the link finds its records and whether the removal was told
// of the delete or read the row gone.
func TestARefreshWhoseReadAnotherRemovalOutranReadsAgain(t *testing.T) {
	removals := map[string]Ref{
		"a removal told of the delete":    {Kind: "target", ID: "t1", Remove: true},
		"a refresh that finds it deleted": {Kind: "target", ID: "t1"},
	}
	for removalName, remove := range removals {
		for _, tc := range []struct {
			name    string
			ref     Ref
			hook    func(*refFixture) *atomic.Pointer[func()]
			grant   func(db *gorm.DB) error // the record's row comes to name t1
			cleared func(db *gorm.DB) error // what the delete of t1 does to that row
			dead    func(*refFixture) string
		}{
			{
				name:    "a reference found by reading the collection",
				ref:     Ref{Kind: "holder", ID: "h3"},
				hook:    func(f *refFixture) *atomic.Pointer[func()] { return &f.holderHook },
				grant:   func(db *gorm.DB) error { return db.Model(&refHolderRow{ID: "h3"}).Update("targets", "t1,t2").Error },
				cleared: func(db *gorm.DB) error { return db.Model(&refHolderRow{ID: "h3"}).Update("targets", "t2").Error },
				dead: func(f *refFixture) string {
					if h, ok := f.holders.Get("h3"); !ok || strings.Join(h.Targets, ",") != "t2" {
						return fmt.Sprintf("h3 = %+v, want it naming only t2", h)
					}
					return ""
				},
			},
			{
				name:    "a reference found through an index",
				ref:     Ref{Kind: "note", ID: "n2"},
				hook:    func(f *refFixture) *atomic.Pointer[func()] { return &f.noteHook },
				grant:   func(db *gorm.DB) error { return db.Model(&refNoteRow{ID: "n2"}).Update("target_id", "t1").Error },
				cleared: func(db *gorm.DB) error { return db.Delete(&refNoteRow{ID: "n2"}).Error },
				dead: func(f *refFixture) string {
					if n, ok := f.notes.Get("n2"); ok {
						return fmt.Sprintf("n2 = %+v, want it gone with its target", n)
					}
					return ""
				},
			},
			{
				name:    "a reference through a shared part",
				ref:     Ref{Kind: "member", ID: "m1"},
				hook:    func(f *refFixture) *atomic.Pointer[func()] { return &f.memberHook },
				grant:   func(db *gorm.DB) error { return db.Model(&refMemberRow{ID: "m1"}).Update("part_id", "a").Error },
				cleared: func(db *gorm.DB) error { return db.Model(&refMemberRow{ID: "m1"}).Update("part_id", "b").Error },
				dead: func(f *refFixture) string {
					if m, ok := f.members.Get("m1"); !ok || m.Part != refParts["b"] {
						return fmt.Sprintf("m1 = %+v, want it holding part b", m)
					}
					return ""
				},
			},
		} {
			t.Run(tc.name+", "+removalName, func(t *testing.T) {
				ctx := context.Background()
				f := newRefFixture(t)
				requireDistinctStripes(t, Ref{Kind: "target", ID: "t1"}, tc.ref)
				if err := tc.grant(f.db); err != nil {
					t.Fatal(err)
				}
				queried, release := holdFirstRead(t, tc.hook(f))
				inFlight := make(chan error, 1)
				go func() { inFlight <- f.s.Refresh(ctx, []Ref{tc.ref}) }()
				waitStarted(t, queried, inFlight)

				if err := f.db.Delete(&refTargetRow{ID: "t1"}).Error; err != nil {
					t.Fatal(err)
				}
				if err := tc.cleared(f.db); err != nil {
					t.Fatal(err)
				}
				if err := f.s.Refresh(ctx, []Ref{remove}); err != nil {
					t.Fatal(err)
				}
				release()
				waitRefreshes(t, inFlight, 1)
				if _, ok := f.targets.Get("t1"); ok {
					t.Fatal("the removed target is still held")
				}
				if dead := tc.dead(f); dead != "" {
					t.Fatal(dead)
				}
			})
		}
	}
}

// TestARefreshPublishesARecordWhoseRowNamesAMissingOne refreshes, at once, a holder and the target
// its row names, which has no row: the holder is read once more, in case the target's delete came
// after its first read, and published as its row reads, with no third read.
func TestARefreshPublishesARecordWhoseRowNamesAMissingOne(t *testing.T) {
	f := newRefFixture(t)
	mustCreate(t, f.db, []refHolderRow{{ID: "h4", Targets: "t9"}})
	if err := f.s.Refresh(context.Background(), []Ref{{Kind: "holder", ID: "h4"}, {Kind: "target", ID: "t9"}}); err != nil {
		t.Fatal(err)
	}
	if h4, ok := f.holders.Get("h4"); !ok || strings.Join(h4.Targets, ",") != "t9" {
		t.Fatalf("h4 = %+v, want it as its row reads", h4)
	}
	if got := f.holderReads.Load(); got != 2 {
		t.Fatalf("holder reads = %d, want 2", got)
	}
}

// TestLinkedToListsTheRecordsNamingAnyOfTheRefsThroughAnyLink lists the records memory holds that
// name a target, through each of the links of its kind; those naming two targets, each once; and
// none for a target nothing names.
func TestLinkedToListsTheRecordsNamingAnyOfTheRefsThroughAnyLink(t *testing.T) {
	f := newRefFixture(t)
	t1, t2 := Ref{Kind: "target", ID: "t1"}, Ref{Kind: "target", ID: "t2"}
	want := []Ref{{Kind: "holder", ID: "h1"}, {Kind: "member", ID: "m0"}, {Kind: "member", ID: "m2"}, {Kind: "member", ID: "m4"},
		{Kind: "member", ID: "m6"}, {Kind: "member", ID: "m8"}, {Kind: "note", ID: "n1"}}
	if got := f.s.LinkedTo([]Ref{t1}); !slices.Equal(got, want) {
		t.Fatalf("LinkedTo(t1) = %v, want %v", got, want)
	}
	if got := f.s.LinkedTo([]Ref{t1, t2}); len(got) != 14 || slices.ContainsFunc(got, func(r Ref) bool { return r == Ref{Kind: "holder", ID: "h3"} }) {
		t.Fatalf("LinkedTo(t1, t2) = %v, want two holders, ten members and two notes, each once", got)
	}
	if got := f.s.LinkedTo([]Ref{{Kind: "target", ID: "none"}}); len(got) != 0 {
		t.Fatalf("LinkedTo(none) = %v, want none", got)
	}
}

// TestARefreshOfARecordAndTheOneItNamesReadsItAgainWhenThatOneIsGone refreshes a holder and a
// target it names in one call, with the target deleted between their two reads: the holder is read
// once more, and published without the target or, when its own row went with it, removed.
func TestARefreshOfARecordAndTheOneItNamesReadsItAgainWhenThatOneIsGone(t *testing.T) {
	for name, tc := range map[string]struct {
		holder func(*gorm.DB) error // what the target's delete does to the holder's row
		held   bool
	}{
		"the holder's row no longer names it": {
			holder: func(db *gorm.DB) error {
				return db.Model(&refHolderRow{ID: "h1"}).Update("targets", "t2").Error
			},
			held: true,
		},
		"the holder's row is gone too": {
			holder: func(db *gorm.DB) error { return db.Delete(&refHolderRow{ID: "h1"}).Error },
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			f := newRefFixture(t)
			// No other record names t5, so nothing but the holder's own read can bring the reference back.
			mustCreate(t, f.db, []refTargetRow{{ID: "t5"}})
			if err := f.s.Refresh(ctx, []Ref{{Kind: "target", ID: "t5"}}); err != nil {
				t.Fatal(err)
			}
			if err := f.db.Model(&refHolderRow{ID: "h1"}).Update("targets", "t2,t5").Error; err != nil {
				t.Fatal(err)
			}
			var once sync.Once
			drop := func() {
				once.Do(func() {
					if err := f.db.Delete(&refTargetRow{ID: "t5"}).Error; err != nil {
						t.Error(err)
					}
					if err := tc.holder(f.db); err != nil {
						t.Error(err)
					}
				})
			}
			f.holderHook.Store(&drop)
			if err := f.s.Refresh(ctx, []Ref{{Kind: "holder", ID: "h1"}, {Kind: "target", ID: "t5"}}); err != nil {
				t.Fatal(err)
			}
			h, held := f.holders.Get("h1")
			if held != tc.held {
				t.Fatalf("h1 held = %t, want %t, as its row is", held, tc.held)
			}
			if held && strings.Join(h.Targets, ",") != "t2" {
				t.Fatalf("h1 names %v, want t2 alone, as its row does", h.Targets)
			}
			if _, ok := f.targets.Get("t5"); ok {
				t.Fatal("t5, whose row is gone, is still held")
			}
		})
	}
}

// lampParentRow, lampRow and bulbRow are the schema of a record with parents of two kinds: a lamp
// has a lender and a room, both rows of one table, and a bulb belongs to its lamp. A refresh follows
// the lender first, as kinds are followed in name order.
type lampParentRow struct {
	ID string `gorm:"primaryKey"`
}

type lampRow struct {
	ID       string `gorm:"primaryKey"`
	RoomID   string
	LenderID string
}

type bulbRow struct {
	ID     string `gorm:"primaryKey"`
	LampID string
}

// lampFixture is a store with lamps under their lenders and rooms, and bulbs under their lamps.
type lampFixture struct {
	db    *gorm.DB
	s     *Store
	lamps *Collection[lampRow]
	bulbs *Collection[bulbRow]
}

// newLampFixture registers lenders, rooms, lamps and bulbs, linking a lamp to its lender and its
// room with the given options, and loads lamp l1 of room r1 and lender e1 with its bulb b1.
func newLampFixture(t *testing.T, links ...Option[lampRow]) *lampFixture {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := db.AutoMigrate(&lampParentRow{}, &lampRow{}, &bulbRow{}); err != nil {
		t.Fatal(err)
	}
	f := &lampFixture{db: db, s: newStore()}
	t.Cleanup(f.s.Close)
	for _, kind := range []Kind{"lender", "room"} {
		if _, err := f.s.Register(kind, nil, rowLoader(func(r *lampParentRow) string { return r.ID }, func(r lampParentRow) *lampParentRow { return &r }, nil)); err != nil {
			t.Fatal(err)
		}
	}
	if f.lamps, err = f.s.Register(Kind("lamp"), []Kind{"lender", "room"},
		rowLoader(func(r *lampRow) string { return r.ID }, func(r lampRow) *lampRow { return &r }, nil), links...); err != nil {
		t.Fatal(err)
	}
	if f.bulbs, err = f.s.Register(Kind("bulb"), []Kind{"lamp"},
		rowLoader(func(r *bulbRow) string { return r.ID }, func(r bulbRow) *bulbRow { return &r }, nil),
		References(Kind("lamp"), func(b *bulbRow) []string { return []string{b.LampID} }, Cascade)); err != nil {
		t.Fatal(err)
	}
	mustCreate(t, db, []lampParentRow{{ID: "r1"}, {ID: "e1"}})
	mustCreate(t, db, &lampRow{ID: "l1", RoomID: "r1", LenderID: "e1"})
	mustCreate(t, db, &bulbRow{ID: "b1", LampID: "l1"})
	if err := f.s.LoadAll(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	return f
}

// TestARecordClearedForOneParentStillGoesWithAnother deletes a lamp's lender, whose removal clears
// it, and its room, whose removal drops it, with the lamp and its bulb. One call naming both leaves
// neither the lamp nor its bulb, whether it names them to be read or with Remove.
func TestARecordClearedForOneParentStillGoesWithAnother(t *testing.T) {
	for name, remove := range map[string]bool{"read": false, "Remove": true} {
		t.Run(name, func(t *testing.T) {
			f := newLampFixture(t,
				References(Kind("lender"), func(l *lampRow) []string { return []string{l.LenderID} }, SetNull(func(l *lampRow, _ Removed) (*lampRow, []Ref) {
					next := *l
					next.LenderID = ""
					return &next, nil
				})),
				References(Kind("room"), func(l *lampRow) []string { return []string{l.RoomID} }, Cascade))
			for _, row := range []any{&bulbRow{ID: "b1"}, &lampRow{ID: "l1"}, &lampParentRow{ID: "r1"}, &lampParentRow{ID: "e1"}} {
				if err := f.db.Delete(row).Error; err != nil {
					t.Fatal(err)
				}
			}
			if err := f.s.Refresh(context.Background(), []Ref{{Kind: "lender", ID: "e1", Remove: remove}, {Kind: "room", ID: "r1", Remove: remove}}); err != nil {
				t.Fatal(err)
			}
			if l, ok := f.lamps.Get("l1"); ok {
				t.Errorf("l1, whose row went with its room, is still held: %+v", l)
			}
			if b, ok := f.bulbs.Get("b1"); ok {
				t.Errorf("b1, whose row went with its lamp, is still held: %+v", b)
			}
		})
	}
}

// TestAChildThatMovedToAParentOfAnotherKindStays takes a lamp out of its room, leaving its
// lender, both parents it would go with, and refreshes both in one call: the lender's read finds the lamp, and
// the room no longer listing it does not drop it.
func TestAChildThatMovedToAParentOfAnotherKindStays(t *testing.T) {
	lampsWhere := func(column string) func(context.Context, *gorm.DB, []string) ([]*lampRow, error) {
		return func(ctx context.Context, db *gorm.DB, ids []string) ([]*lampRow, error) {
			var found []*lampRow
			err := db.WithContext(ctx).Where(column+" IN ?", ids).Find(&found).Error
			return found, err
		}
	}
	f := newLampFixture(t,
		ChildOf(Kind("lender"), func(l *lampRow) string { return l.LenderID }, lampsWhere("lender_id"), Cascade),
		ChildOf(Kind("room"), func(l *lampRow) string { return l.RoomID }, lampsWhere("room_id"), Cascade))
	if err := f.db.Model(&lampRow{ID: "l1"}).Update("room_id", "").Error; err != nil {
		t.Fatal(err)
	}
	if err := f.s.Refresh(context.Background(), []Ref{{Kind: "lender", ID: "e1"}, {Kind: "room", ID: "r1"}}); err != nil {
		t.Fatal(err)
	}
	if l, ok := f.lamps.Get("l1"); !ok || l.RoomID != "" || l.LenderID != "e1" {
		t.Fatalf("l1 = %+v, held %t, want it held under e1 alone", l, ok)
	}
	if _, ok := f.bulbs.Get("b1"); !ok {
		t.Fatal("b1 went though its lamp stays")
	}
}

// TestARefreshEndsWhileRemovalsOfARecordItNamesKeepComing refreshes a holder whose row names a
// target that has no row, while removals of that target never stop: the refresh reads again a few
// times, then takes every record lock, so it publishes with the removals still coming.
func TestARefreshEndsWhileRemovalsOfARecordItNamesKeepComing(t *testing.T) {
	ctx := context.Background()
	f := newRefFixture(t)
	mustCreate(t, f.db, []refHolderRow{{ID: "h4", Targets: "t9"}})
	// Every read of a holder waits for a removal that began after it, but the last, whose refresh
	// holds every record lock: the removals wait for it.
	var removals atomic.Int64
	wait := func() {
		from, limit := removals.Load(), 10*time.Second
		if f.holderReads.Load() > maxLockWidenings {
			limit = 300 * time.Millisecond
		}
		for deadline := time.Now().Add(limit); removals.Load() < from+2 && time.Now().Before(deadline); {
			time.Sleep(time.Millisecond)
		}
	}
	f.holderHook.Store(&wait)
	stop, removing := make(chan struct{}), make(chan struct{})
	end := sync.OnceFunc(func() {
		close(stop)
		<-removing
	})
	t.Cleanup(end)
	go func() {
		defer close(removing)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := f.s.Refresh(ctx, []Ref{{Kind: "target", ID: "t9", Remove: true}}); err != nil {
				t.Error(err)
				return
			}
			removals.Add(1)
		}
	}()
	f.holderReads.Store(0)
	done := make(chan error, 1)
	go func() { done <- f.s.Refresh(ctx, []Ref{{Kind: "holder", ID: "h4"}}) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Error("the refresh had not ended after thirty seconds of removals")
	}
	end()
	if t.Failed() {
		return
	}
	if n := f.holderReads.Load(); n != maxLockWidenings+1 {
		t.Fatalf("holder reads = %d, want %d", n, maxLockWidenings+1)
	}
	if _, ok := f.holders.Get("h4"); !ok {
		t.Fatal("h4 is not held after its refresh")
	}
}

// TestARemovalClearsEveryRecordNamingItInOnePublish removes a target hundreds of holders name: every
// one is cleared in the removal's one publish, which each subscriber hears as one call with a change
// per cleared holder, from the record naming the target to the record without it, and no holder is
// read.
func TestARemovalClearsEveryRecordNamingItInOnePublish(t *testing.T) {
	ctx := context.Background()
	f := newRefFixture(t)
	const extra = 600
	rows := make([]refHolderRow, extra)
	refs := make([]Ref, extra)
	for i := range rows {
		rows[i] = refHolderRow{ID: fmt.Sprintf("x%d", i), Targets: "t2"}
		refs[i] = Ref{Kind: "holder", ID: rows[i].ID}
	}
	if err := f.db.CreateInBatches(rows, 500).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.s.Refresh(ctx, refs); err != nil {
		t.Fatal(err)
	}
	f.holderReads.Store(0)
	var calls int
	var changes []Change[refHolder]
	f.holders.Subscribe(func(_ context.Context, ch []Change[refHolder]) {
		calls++
		changes = append(changes, ch...)
	})
	fail := func() error { return errors.New("read failed") }
	f.holderErr.Store(&fail)
	if err := f.s.Refresh(ctx, []Ref{{Kind: "target", ID: "t2", Remove: true}}); err != nil {
		t.Fatalf("Refresh = %v, want the removal to read nothing that can fail", err)
	}
	if calls != 1 {
		t.Fatalf("the holders' subscriber was called %d times, want once for the removal's one publish", calls)
	}
	// h1 and h2 name t2 as well; h3 names nothing.
	if want := extra + 2; len(changes) != want {
		t.Fatalf("the subscriber heard %d changes, want %d, one per holder naming t2", len(changes), want)
	}
	for _, c := range changes {
		if c.Old == nil || c.New == nil || !slices.Contains(c.Old.Targets, "t2") || slices.Contains(c.New.Targets, "t2") {
			t.Fatalf("change %+v -> %+v, want a held holder naming t2 changed to one without it", c.Old, c.New)
		}
	}
	naming := 0
	f.holders.Range(func(h *refHolder) bool {
		if slices.Contains(h.Targets, "t2") {
			naming++
		}
		return true
	})
	if naming != 0 {
		t.Fatalf("%d holders name the removed target, want none", naming)
	}
	if got := f.holderReads.Load(); got != 0 {
		t.Fatalf("refHolder reads = %d, want none", got)
	}
}

// TestARemovedRecordNamingAnotherRemovedRecordIsNotCleared removes a target together with a holder
// naming it: both are gone, the holder is not published again cleared, and nothing is read.
func TestARemovedRecordNamingAnotherRemovedRecordIsNotCleared(t *testing.T) {
	f := newRefFixture(t)
	var changes []Change[refHolder]
	f.holders.Subscribe(func(_ context.Context, ch []Change[refHolder]) { changes = append(changes, ch...) })
	if err := f.s.Refresh(context.Background(), []Ref{{Kind: "target", ID: "t1", Remove: true}, {Kind: "holder", ID: "h1", Remove: true}}); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.holders.Get("h1"); ok {
		t.Fatal("the removed holder is held again")
	}
	if len(changes) != 1 || changes[0].Old == nil || changes[0].Old.ID != "h1" || changes[0].New != nil {
		t.Fatalf("holder changes = %+v, want only h1's removal", changes)
	}
	if got := f.holderReads.Load(); got != 0 {
		t.Fatalf("refHolder reads = %d, want none", got)
	}
}

// TestACascadeReferenceRemovesTheRecordsNamingItWithoutARead removes a target: the note under it in
// the index goes in the same publish, with no read, and the other note stays.
func TestACascadeReferenceRemovesTheRecordsNamingItWithoutARead(t *testing.T) {
	f := newRefFixture(t)
	if err := f.s.Refresh(context.Background(), []Ref{{Kind: "target", ID: "t1", Remove: true}}); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.notes.Get("n1"); ok {
		t.Fatal("the refNote of the removed refTarget is still held")
	}
	if _, ok := f.notes.Get("n2"); !ok {
		t.Fatal("the refNote of the other refTarget was removed")
	}
	if got := f.noteReads.Load(); got != 0 {
		t.Fatalf("refNote reads = %d, want none", got)
	}
}

// TestRemovingSeveralReferencedRecordsClearsEachRecordNamingThemOnce removes both targets in one
// refresh: every holder naming either is published once, without both, a holder naming neither is
// left alone, and nothing is read.
func TestRemovingSeveralReferencedRecordsClearsEachRecordNamingThemOnce(t *testing.T) {
	f := newRefFixture(t)
	h3, _ := f.holders.Get("h3")
	changed := make(map[string]int)
	f.holders.Subscribe(func(_ context.Context, ch []Change[refHolder]) {
		for _, c := range ch {
			changed[c.Old.ID]++
		}
	})
	err := f.s.Refresh(context.Background(), []Ref{{Kind: "target", ID: "t1", Remove: true}, {Kind: "target", ID: "t2", Remove: true}})
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]int{"h1": 1, "h2": 1}; !maps.Equal(changed, want) {
		t.Fatalf("holder changes = %v, want %v", changed, want)
	}
	for _, id := range []string{"h1", "h2"} {
		if h, ok := f.holders.Get(id); !ok || len(h.Targets) != 0 {
			t.Fatalf("%s = %+v, %v; want it kept naming no target", id, h, ok)
		}
	}
	if got, _ := f.holders.Get("h3"); got != h3 {
		t.Fatalf("h3 = %+v, want the holder naming neither left as it was", got)
	}
	if got := f.holderReads.Load(); got != 0 {
		t.Fatalf("refHolder reads = %d, want none", got)
	}
	if _, ok := f.notes.Get("n2"); ok {
		t.Fatal("the refNote of the second removed refTarget is still held")
	}
}

// TestARemovalOfManyRecordsGivesEachIndexedHolderOnlyThoseItNames removes three clients at once, which
// the grants name through an index: each grant's clear is given the clients the grant names and no
// other, so a removal of many records costs a holder what it holds of them.
func TestARemovalOfManyRecordsGivesEachIndexedHolderOnlyThoseItNames(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := db.AutoMigrate(&rowClientRow{}, &rowGrantRow{}); err != nil {
		t.Fatal(err)
	}
	s := newStore()
	t.Cleanup(s.Close)
	if _, err = s.Register(Kind("client"), nil,
		rowLoader(func(c *rowClient) string { return c.ID }, func(r rowClientRow) *rowClient { return &rowClient{ID: r.ID, RowID: r.RowID} }, nil),
	); err != nil {
		t.Fatal(err)
	}
	given := map[string][]string{}
	grants, err := s.Register(Kind("grant"), []Kind{"client"},
		rowLoader(func(g *rowGrant) string { return g.ID }, buildRowGrant, nil),
		MultiIndex("by_client", func(g *rowGrant) []string {
			var out []string
			for _, e := range g.Entries {
				out = append(out, e.ClientID)
			}
			return out
		}),
		ReferencesByIndex[rowGrant](Kind("client"), "by_client", nil, SetNull(func(g *rowGrant, removed Removed) (*rowGrant, []Ref) {
			given[g.ID] = append(given[g.ID], removed.ID)
			next := *g
			next.Entries = slices.DeleteFunc(slices.Clone(g.Entries), func(e rowEntry) bool { return e.ClientID == removed.ID })
			return &next, nil
		})),
	)
	if err != nil {
		t.Fatal(err)
	}
	mustCreate(t, db, []rowClientRow{{ID: "c1"}, {ID: "c2"}, {ID: "c3"}})
	mustCreate(t, db, []rowGrantRow{{ID: "h1", Entries: "c1@,c2@"}, {ID: "h2", Entries: "c3@"}})
	if err := s.LoadAll(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if err := s.Refresh(context.Background(), []Ref{{Kind: "client", ID: "c1", Remove: true}, {Kind: "client", ID: "c2", Remove: true}, {Kind: "client", ID: "c3", Remove: true}}); err != nil {
		t.Fatal(err)
	}
	for _, ids := range given {
		slices.Sort(ids)
	}
	if want := map[string][]string{"h1": {"c1", "c2"}, "h2": {"c3"}}; !maps.EqualFunc(given, want, slices.Equal) {
		t.Fatalf("the clears were given %v, want %v", given, want)
	}
	for _, id := range []string{"h1", "h2"} {
		if g, ok := grants.Get(id); !ok || len(g.Entries) != 0 {
			t.Fatalf("%s = %+v, %v; want it kept with no entry", id, g, ok)
		}
	}
}

// TestReferencesByIndexNeedsTheIndex registers a reference through an index the collection does not
// have: Register refuses it.
func TestReferencesByIndexNeedsTheIndex(t *testing.T) {
	for _, index := range []string{"by_target", ""} {
		s := newStore()
		t.Cleanup(s.Close)
		_, err := s.Register(Kind("note"), nil, rowLoader(noteID, buildNote, nil),
			ReferencesByIndex[refNote](Kind("target"), index, nil, Cascade),
		)
		if err == nil {
			t.Fatalf("Register accepted a reference through the missing index %q", index)
		}
	}
}

// TestKindOptionsApplyToTheKindTheyName registers a kind with an option KindOptions gave it, and
// refuses an option for records of another type.
func TestKindOptionsApplyToTheKindTheyName(t *testing.T) {
	s := newStore()
	t.Cleanup(s.Close)
	var o storeOptions
	KindOptions(Kind("note"), MultiIndex("by_target", func(n *refNote) []string { return []string{n.TargetID} }))(&o)
	s.kindOptions = o.kinds
	notes, err := s.Register(Kind("note"), nil, rowLoader(noteID, buildNote, nil))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := notes.indexes["by_target"]; !ok {
		t.Fatal("the option KindOptions gave the kind was not applied")
	}
	KindOptions(Kind("holder"), MultiIndex("by_target", func(n *refNote) []string { return []string{n.TargetID} }))(&o)
	s.kindOptions = o.kinds
	if _, err := s.Register(Kind("holder"), nil, rowLoader(holderID, func(r refHolderRow) *refHolder { return &refHolder{ID: r.ID} }, nil)); err == nil {
		t.Fatal("Register applied an option for records of another type")
	}
}

// TestAReferenceThroughASharedPartChecksEachPartOnce removes a target five of ten members name
// through the one part they share, which names nothing else: those five go, the others stay, and
// the removal checks and clears parts, not members.
func TestAReferenceThroughASharedPartChecksEachPartOnce(t *testing.T) {
	f := newRefFixture(t)
	if err := f.s.Refresh(context.Background(), []Ref{{Kind: "target", ID: "t1", Remove: true}}); err != nil {
		t.Fatal(err)
	}
	var left []string
	f.members.Range(func(m *refMember) bool {
		left = append(left, m.ID)
		return true
	})
	if len(left) != 5 {
		t.Fatalf("members left = %v, want the five on part b", left)
	}
	for _, id := range left {
		if m, _ := f.members.Get(id); m.Part != refParts["b"] {
			t.Fatalf("member %s on part a survived the removal of its target", id)
		}
	}
	if got := f.partChecks.Load(); got >= 10 {
		t.Fatalf("part checks = %d, want fewer than the ten members: each read of the collection checks a part once", got)
	}
	if got := f.partClears.Load(); got != 1 {
		t.Fatalf("part clears = %d, want one for part a, the one part naming t1", got)
	}
}

// TestAReferenceThroughASharedPartClearsEachPartOnce removes a target that two parts name, each
// shared by several members: clearPart runs once per part, however many members share it, the
// members whose part names nothing else go, and the members on the part that still names another
// target share the one cleared part.
func TestAReferenceThroughASharedPartClearsEachPartOnce(t *testing.T) {
	ctx := context.Background()
	f := newRefFixture(t)
	rows := []refMemberRow{{ID: "c0", PartID: "c"}, {ID: "c1", PartID: "c"}, {ID: "c2", PartID: "c"}, {ID: "c3", PartID: "c"}}
	mustCreate(t, f.db, rows)
	refs := make([]Ref, 0, len(rows))
	for _, r := range rows {
		refs = append(refs, Ref{Kind: "member", ID: r.ID})
	}
	if err := f.s.Refresh(ctx, refs); err != nil {
		t.Fatal(err)
	}
	if err := f.s.Refresh(ctx, []Ref{{Kind: "target", ID: "t1", Remove: true}}); err != nil {
		t.Fatal(err)
	}
	if got := f.partClears.Load(); got != 2 {
		t.Fatalf("part clears = %d, want two: one for part a and one for part c, shared by nine members", got)
	}
	var cleared *refPart
	for _, r := range rows {
		m, ok := f.members.Get(r.ID)
		if !ok {
			t.Fatalf("member %s is gone, want it kept: its part still names t2", r.ID)
		}
		if strings.Join(m.Part.Targets, ",") != "t2" {
			t.Fatalf("member %s holds part %+v, want it naming only t2", r.ID, m.Part)
		}
		if cleared == nil {
			cleared = m.Part
		} else if m.Part != cleared {
			t.Fatalf("member %s holds its own cleared part, want the one every member on part c shares", r.ID)
		}
	}
	if cleared == refParts["c"] || strings.Join(refParts["c"].Targets, ",") != "t1,t2" {
		t.Fatal("the clear changed the shared part in place, want a new part")
	}
	for i := 0; i < 10; i += 2 {
		if m, ok := f.members.Get("m" + string(rune('0'+i))); ok {
			t.Fatalf("member %s = %+v, want it removed: its part named only t1", m.ID, m)
		}
	}
}

// rowClientRow, rowToolRow, rowGrantRow and rowNoteRow are the schema of the row ID tests: a client
// has a row ID that a client created again under the same ID never reuses, a tool belongs to its
// client, a grant lists clients by ID and row ID, kept as comma-separated id@row pairs, and a note
// names its client.
type rowClientRow struct {
	ID    string `gorm:"primaryKey"`
	RowID string
}

// TableName names the clients table.
func (rowClientRow) TableName() string { return "row_clients" }

type rowToolRow struct {
	ID       string `gorm:"primaryKey"`
	ClientID string
}

// TableName names the tools table.
func (rowToolRow) TableName() string { return "row_tools" }

type rowGrantRow struct {
	ID      string `gorm:"primaryKey"`
	Entries string
}

// TableName names the grants table.
func (rowGrantRow) TableName() string { return "row_grants" }

type rowNoteRow struct {
	ID       string `gorm:"primaryKey"`
	ClientID string
}

// TableName names the notes table.
func (rowNoteRow) TableName() string { return "row_notes" }

// rowClient, rowTool, rowGrant and rowNote are the records the rows build; rowEntry is one client a
// grant lists.
type rowClient struct{ ID, RowID string }

type rowTool struct{ ID, ClientID string }

type rowEntry struct{ ClientID, RowID string }

type rowGrant struct {
	ID      string
	Entries []rowEntry
}

type rowNote struct{ ID, ClientID string }

// buildRowGrant builds a grant from its row: no entries for an empty column.
func buildRowGrant(r rowGrantRow) *rowGrant {
	g := &rowGrant{ID: r.ID}
	if r.Entries == "" {
		return g
	}
	for _, pair := range strings.Split(r.Entries, ",") {
		id, row, _ := strings.Cut(pair, "@")
		g.Entries = append(g.Entries, rowEntry{ClientID: id, RowID: row})
	}
	return g
}

// rowFixture is a store whose clients declare row IDs (RowID): tools are their children (ChildOf,
// Cascade), grants name them by ID and row ID (References, SetNull) and notes name them through an
// index (ReferencesByIndex, Cascade). It records every Removed a grant's clear is given.
type rowFixture struct {
	db         *gorm.DB
	s          *Store
	clients    *Collection[rowClient]
	tools      *Collection[rowTool]
	grants     *Collection[rowGrant]
	notes      *Collection[rowNote]
	grantReads atomic.Int32           // calls to the grants ByID read
	grantHook  atomic.Pointer[func()] // runs inside the grants ByID read, after the query

	mu      sync.Mutex
	removed []Removed // every Removed a grant's clear was given
}

// grantWithoutClient drops the entries of g naming the removed client's row, as the client's delete
// deletes the grant rows of that row; an entry naming another row of the client is a grant of a
// client created again under the same ID, and stays. g itself when no entry goes.
func (f *rowFixture) grantWithoutClient(g *rowGrant, removed Removed) (*rowGrant, []Ref) {
	f.mu.Lock()
	f.removed = append(f.removed, removed)
	f.mu.Unlock()
	names := func(e rowEntry) bool {
		return e.ClientID == removed.ID && (removed.RowID == "" || e.RowID == "" || e.RowID == removed.RowID)
	}
	if !slices.ContainsFunc(g.Entries, names) {
		return g, nil
	}
	next := *g
	next.Entries = slices.DeleteFunc(slices.Clone(g.Entries), names)
	if len(next.Entries) == 0 {
		next.Entries = nil
	}
	return &next, nil
}

// clearsGiven returns the Removed every grant clear was given since the last call, and forgets them.
func (f *rowFixture) clearsGiven() []Removed {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.removed
	f.removed = nil
	return out
}

// newRowFixture registers clients, tools, grants and notes over a fresh database and loads it:
// client c1 on row 7 with tool k1 and note n1, client c2 on row 3 with tool k2, and grants h1 of
// c1's row 7 and c2's row 3, h2 of a row 8 of c1, and h3 of c2's row 3.
func newRowFixture(t *testing.T) *rowFixture {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := db.AutoMigrate(&rowClientRow{}, &rowToolRow{}, &rowGrantRow{}, &rowNoteRow{}); err != nil {
		t.Fatal(err)
	}
	f := &rowFixture{db: db, s: newStore()}
	t.Cleanup(f.s.Close)
	if f.clients, err = f.s.Register(Kind("client"), nil,
		rowLoader(func(c *rowClient) string { return c.ID }, func(r rowClientRow) *rowClient { return &rowClient{ID: r.ID, RowID: r.RowID} }, nil),
		RowID(func(c *rowClient) string { return c.RowID }),
	); err != nil {
		t.Fatal(err)
	}
	buildTool := func(r rowToolRow) *rowTool { return &rowTool{ID: r.ID, ClientID: r.ClientID} }
	toolsOf := func(ctx context.Context, db *gorm.DB, clientIDs []string) ([]*rowTool, error) {
		var found []rowToolRow
		if err := db.WithContext(ctx).Where("client_id IN ?", clientIDs).Find(&found).Error; err != nil {
			return nil, err
		}
		out := make([]*rowTool, 0, len(found))
		for _, r := range found {
			out = append(out, buildTool(r))
		}
		return out, nil
	}
	if f.tools, err = f.s.Register(Kind("tool"), []Kind{"client"},
		rowLoader(func(k *rowTool) string { return k.ID }, buildTool, nil),
		ChildOf(Kind("client"), func(k *rowTool) string { return k.ClientID }, toolsOf, Cascade),
	); err != nil {
		t.Fatal(err)
	}
	grantClients := func(g *rowGrant) []string {
		out := make([]string, 0, len(g.Entries))
		for _, e := range g.Entries {
			out = append(out, e.ClientID)
		}
		return out
	}
	grantLoader := rowLoader(func(g *rowGrant) string { return g.ID }, buildRowGrant, func() error {
		f.grantReads.Add(1)
		return nil
	})
	if f.grants, err = f.s.Register(Kind("grant"), []Kind{"client"}, afterRead(grantLoader, &f.grantHook),
		References(Kind("client"), grantClients, SetNull(f.grantWithoutClient)),
	); err != nil {
		t.Fatal(err)
	}
	if f.notes, err = f.s.Register(Kind("row_note"), []Kind{"client"},
		rowLoader(func(n *rowNote) string { return n.ID }, func(r rowNoteRow) *rowNote { return &rowNote{ID: r.ID, ClientID: r.ClientID} }, nil),
		MultiIndex("by_client", func(n *rowNote) []string { return []string{n.ClientID} }),
		ReferencesByIndex[rowNote](Kind("client"), "by_client", nil, Cascade),
	); err != nil {
		t.Fatal(err)
	}
	mustCreate(t, db, []rowClientRow{{ID: "c1", RowID: "7"}, {ID: "c2", RowID: "3"}})
	mustCreate(t, db, []rowToolRow{{ID: "k1", ClientID: "c1"}, {ID: "k2", ClientID: "c2"}})
	mustCreate(t, db, []rowGrantRow{{ID: "h1", Entries: "c1@7,c2@3"}, {ID: "h2", Entries: "c1@8"}, {ID: "h3", Entries: "c2@3"}})
	mustCreate(t, db, &rowNoteRow{ID: "n1", ClientID: "c1"})
	if err := f.s.LoadAll(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	f.grantReads.Store(0)
	return f
}

// entriesOf returns grant id's entries as id@row pairs, and whether the grant is held.
func (f *rowFixture) entriesOf(id string) (string, bool) {
	g, ok := f.grants.Get(id)
	if !ok {
		return "", false
	}
	pairs := make([]string, 0, len(g.Entries))
	for _, e := range g.Entries {
		pairs = append(pairs, e.ClientID+"@"+e.RowID)
	}
	return strings.Join(pairs, ","), true
}

// TestARemovalGivesTheClearsTheHeldRecordsRowID removes a client: it goes with its tool and the note
// naming it, each grant's clear is given the row ID memory held, so the grant of that row goes and
// one of another row of the client stays, and no grant is read.
func TestARemovalGivesTheClearsTheHeldRecordsRowID(t *testing.T) {
	f := newRowFixture(t)
	if err := f.s.Refresh(context.Background(), []Ref{{Kind: "client", ID: "c1", Remove: true}}); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.clients.Get("c1"); ok {
		t.Fatal("c1 is still held after its removal")
	}
	if _, ok := f.tools.Get("k1"); ok {
		t.Fatal("k1 is still held after its client's removal")
	}
	if _, ok := f.notes.Get("n1"); ok {
		t.Fatal("n1 is still held after the removal of the client it names")
	}
	if entries, _ := f.entriesOf("h1"); entries != "c2@3" {
		t.Fatalf("h1 = %q, want only its grant of c2 left", entries)
	}
	if entries, _ := f.entriesOf("h2"); entries != "c1@8" {
		t.Fatalf("h2 = %q, want its grant of c1's row 8 kept", entries)
	}
	if got := f.clearsGiven(); len(got) == 0 || slices.ContainsFunc(got, func(r Removed) bool { return r != Removed{Kind: "client", ID: "c1", RowID: "7"} }) {
		t.Fatalf("the clears were given %+v, want c1 with the held record's row 7", got)
	}
	if n := f.grantReads.Load(); n != 0 {
		t.Fatalf("grant reads = %d, want none", n)
	}
}

// TestARefreshThatReadsARecordOnAnotherRowReadsTheRecordsNamingItAgain refreshes a client whose row
// was deleted and created again under the same ID, after memory already read a note created for the
// new client: the records naming the client are read again rather than cleared, so a grant of the
// old row loses it, a grant of the new row stays, the note of the old client goes, the note of the
// new one stays (it names the client by ID alone, like the old one), and the client's tools are read
// again under the new row.
func TestARefreshThatReadsARecordOnAnotherRowReadsTheRecordsNamingItAgain(t *testing.T) {
	ctx := context.Background()
	f := newRowFixture(t)
	if err := f.db.Model(&rowClientRow{}).Where("id = ?", "c1").Update("row_id", "8").Error; err != nil {
		t.Fatal(err)
	}
	if err := f.db.Delete(&rowToolRow{ID: "k1"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.db.Delete(&rowNoteRow{ID: "n1"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.db.Model(&rowGrantRow{}).Where("id = ?", "h1").Update("entries", "c2@3").Error; err != nil {
		t.Fatal(err)
	}
	mustCreate(t, f.db, &rowToolRow{ID: "k3", ClientID: "c1"})
	mustCreate(t, f.db, &rowNoteRow{ID: "n2", ClientID: "c1"})
	if err := f.s.Refresh(ctx, []Ref{{Kind: "row_note", ID: "n2"}}); err != nil {
		t.Fatal(err)
	}

	if err := f.s.Refresh(ctx, []Ref{{Kind: "client", ID: "c1"}}); err != nil {
		t.Fatal(err)
	}
	if c, ok := f.clients.Get("c1"); !ok || c.RowID != "8" {
		t.Fatalf("c1 = %+v, %v; want the record on row 8", c, ok)
	}
	if entries, _ := f.entriesOf("h1"); entries != "c2@3" {
		t.Fatalf("h1 = %q, want its grant of c1's old row 7 gone", entries)
	}
	if entries, _ := f.entriesOf("h2"); entries != "c1@8" {
		t.Fatalf("h2 = %q, want its grant of c1's new row 8 kept", entries)
	}
	if _, ok := f.notes.Get("n1"); ok {
		t.Fatal("n1, the old client's note, is still held")
	}
	if _, ok := f.notes.Get("n2"); !ok {
		t.Fatal("n2, the note of the client created again, was removed")
	}
	if _, ok := f.tools.Get("k1"); ok {
		t.Fatal("k1, the old row's tool, is still held")
	}
	if k, ok := f.tools.Get("k3"); !ok || k.ClientID != "c1" {
		t.Fatalf("k3 = %+v, %v; want the new row's tool read under c1", k, ok)
	}
	if got := f.clearsGiven(); len(got) != 0 {
		t.Fatalf("the clears were given %+v, want none: the records naming c1 are read again", got)
	}
}

// TestARefreshThatReadBeforeARecordWasCreatedAgainReadsAgain reads a grant of a client's old row,
// holds that read while the client is deleted, created again and refreshed on its new row, and then
// lets it go: the grant is read again, so the old row's entry does not come back.
func TestARefreshThatReadBeforeARecordWasCreatedAgainReadsAgain(t *testing.T) {
	ctx := context.Background()
	f := newRowFixture(t)
	mustCreate(t, f.db, &rowGrantRow{ID: "h9", Entries: "c1@7"})
	queried, release := holdFirstRead(t, &f.grantHook)
	inFlight := make(chan error, 1)
	go func() { inFlight <- f.s.Refresh(ctx, []Ref{{Kind: "grant", ID: "h9"}}) }()
	waitStarted(t, queried, inFlight)
	if err := f.db.Model(&rowClientRow{}).Where("id = ?", "c1").Update("row_id", "8").Error; err != nil {
		t.Fatal(err)
	}
	if err := f.db.Model(&rowGrantRow{}).Where("id = ?", "h9").Update("entries", "").Error; err != nil {
		t.Fatal(err)
	}
	if err := f.s.Refresh(ctx, []Ref{{Kind: "client", ID: "c1"}}); err != nil {
		t.Fatal(err)
	}
	release()
	waitRefreshes(t, inFlight, 1)
	if entries, ok := f.entriesOf("h9"); !ok || entries != "" {
		t.Fatalf("h9 = %q, %v; want it with no entry, as its row is", entries, ok)
	}
}

// TestARefreshThatFindsARecordGoneClearsTheRecordsNamingItWithItsRowID refreshes a client whose row
// is gone: the client goes with its tool, and the grants naming it are cleared in memory with no
// read, their clear given the row ID memory held for the client.
func TestARefreshThatFindsARecordGoneClearsTheRecordsNamingItWithItsRowID(t *testing.T) {
	f := newRowFixture(t)
	if err := f.db.Delete(&rowToolRow{ID: "k2"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.db.Delete(&rowClientRow{ID: "c2"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.s.Refresh(context.Background(), []Ref{{Kind: "client", ID: "c2"}}); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.clients.Get("c2"); ok {
		t.Fatal("c2, whose row is gone, is still held")
	}
	if _, ok := f.tools.Get("k2"); ok {
		t.Fatal("k2 is still held after its client was found gone")
	}
	if entries, _ := f.entriesOf("h1"); entries != "c1@7" {
		t.Fatalf("h1 = %q, want its grant of c2 cleared", entries)
	}
	if entries, ok := f.entriesOf("h3"); !ok || entries != "" {
		t.Fatalf("h3 = %q, %v; want it kept with its grant of c2 cleared", entries, ok)
	}
	if got := f.clearsGiven(); len(got) == 0 || slices.ContainsFunc(got, func(r Removed) bool { return r != Removed{Kind: "client", ID: "c2", RowID: "3"} }) {
		t.Fatalf("the clears were given %+v, want c2 with the row 3 memory held", got)
	}
	if n := f.grantReads.Load(); n != 0 {
		t.Fatalf("grant reads = %d, want none", n)
	}
}

// refPairRow is a record naming one target and one note, each through its own SetNull reference.
type refPairRow struct {
	ID       string `gorm:"primaryKey"`
	TargetID string
	NoteID   string
}

// TableName names the pairs table.
func (refPairRow) TableName() string { return "pairs" }

// TestARefreshClearsARecordOfEveryParentKindItFindsGone checks that a refresh that finds a target
// and a note gone clears both from a record naming them, as their deletes left its row, whichever
// kind's clear runs first.
func TestARefreshClearsARecordOfEveryParentKindItFindsGone(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := db.AutoMigrate(&refTargetRow{}, &refNoteRow{}, &refPairRow{}); err != nil {
		t.Fatal(err)
	}
	s := newStore()
	t.Cleanup(s.Close)
	if _, err := s.Register(Kind("target"), nil, rowLoader(func(t *refTarget) string { return t.ID }, func(r refTargetRow) *refTarget { return &refTarget{ID: r.ID} }, nil)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Register(Kind("note"), nil, rowLoader(noteID, buildNote, nil)); err != nil {
		t.Fatal(err)
	}
	pairs, err := s.Register(Kind("pair"), []Kind{"target", "note"},
		rowLoader(func(p *refPairRow) string { return p.ID }, func(r refPairRow) *refPairRow { return &r }, nil),
		References(Kind("target"), func(p *refPairRow) []string { return []string{p.TargetID} }, SetNull(func(p *refPairRow, removed Removed) (*refPairRow, []Ref) {
			next := *p
			next.TargetID = ""
			return &next, nil
		})),
		References(Kind("note"), func(p *refPairRow) []string { return []string{p.NoteID} }, SetNull(func(p *refPairRow, removed Removed) (*refPairRow, []Ref) {
			next := *p
			next.NoteID = ""
			return &next, nil
		})))
	if err != nil {
		t.Fatal(err)
	}
	mustCreate(t, db, []refTargetRow{{ID: "t1"}})
	mustCreate(t, db, []refNoteRow{{ID: "n1"}})
	mustCreate(t, db, []refPairRow{{ID: "p1", TargetID: "t1", NoteID: "n1"}})
	ctx := context.Background()
	if err := s.LoadAll(ctx, db); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete(&refTargetRow{ID: "t1"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Delete(&refNoteRow{ID: "n1"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&refPairRow{ID: "p1"}).Updates(map[string]any{"target_id": "", "note_id": ""}).Error; err != nil {
		t.Fatal(err)
	}
	if err := s.Refresh(ctx, []Ref{{Kind: "target", ID: "t1"}, {Kind: "note", ID: "n1"}}); err != nil {
		t.Fatal(err)
	}
	got, ok := pairs.Get("p1")
	if !ok {
		t.Fatal("the pair is gone")
	}
	if *got != (refPairRow{ID: "p1"}) {
		t.Fatalf("pair = %+v, want both references cleared", *got)
	}
}
