// Package layerrequirement is the SQLite-backed repository of contact layer
// requirements: what this node has learned about whether a contact's layer
// of one kind is required, which key ids are pinned per generation, the
// cached key of the best generation and the signals that bear on it.
//
// It owns SQL, row scanning and transactions for the two tables of
// migration 0010 (contact_layer_requirements and contact_layer_key_pins) and
// nothing else. The tables are created by the migration catalog of
// internal/core/storage, which also opens the database at the composition
// root and hands this package a non-owning executor; there is no DDL, no
// driver import and no Close here.
//
// The rules that change a requirement — what a signal means for it — belong
// to the service that owns the requirement. They reach the store as a
// domain.ContactLayerRequirementChange, which Update applies inside one
// transaction.
package layerrequirement

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/storage"
)

var (
	// ErrPinChanged: a change tried to replace or remove a pinned key id.
	// A pin is written once; the tables refuse the same with triggers, and
	// the store refuses it first so the whole update is rolled back with a
	// typed error rather than a driver message.
	ErrPinChanged = errors.New("layerrequirement: a pinned key id cannot change or be removed")
	// ErrKeyChanged: a change returned the state of another key than the
	// one it was applied to.
	ErrKeyChanged = errors.New("layerrequirement: a change cannot move the state to another key")
)

// seqTextWidth is the width of a stored record seq: a full unsigned 64-bit
// counter does not fit SQLite INTEGER, so it is stored as zero-padded
// decimal text, which keeps both the value and the order exact.
const seqTextWidth = 20

// rowReader is what loading needs, from the executor or from a transaction.
type rowReader interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// Store is the repository. It issues SQL against the shared state database
// but never owns it.
type Store struct {
	db storage.Executor
}

// NewStore builds the repository on an already opened and migrated shared
// database. db must not be nil.
func NewStore(db storage.Executor) *Store {
	return &Store{db: db}
}

// Load returns the stored requirement of key, or the requirement of a key
// nothing is known about (domain.NewContactLayerRequirement) when none is
// stored.
func (s *Store) Load(ctx context.Context, key domain.ContactLayerRequirementKey) (domain.ContactLayerRequirement, error) {
	if err := validateKey(key); err != nil {
		return domain.ContactLayerRequirement{}, err
	}
	return load(ctx, s.db, key)
}

// Update applies change to the stored requirement of key and stores the
// result, in one transaction. The change reads what is stored at that
// moment; an error from it rolls everything back and is returned as it is.
//
// The transaction starts by writing — it inserts the empty row of key when
// there is none — so it holds the database's write lock before it reads.
// A transaction that read first and wrote second could find, at its write,
// that another connection had committed meanwhile: SQLite then refuses the
// write at once instead of waiting, and the change would have decided from
// a state that no longer exists. Inserting the empty row changes nothing a
// reader can tell: it reads as the requirement of a key nothing is known
// about.
func (s *Store) Update(ctx context.Context, key domain.ContactLayerRequirementKey, change domain.ContactLayerRequirementChange) (domain.ContactLayerRequirement, error) {
	if err := validateKey(key); err != nil {
		return domain.ContactLayerRequirement{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.ContactLayerRequirement{}, fmt.Errorf("layerrequirement: begin update of %s: %w", key.Peer, err)
	}
	// Rollback after a commit is a no-op; on every other path it is the
	// cleanup, and its own error adds nothing to the one being returned.
	defer func() { _ = tx.Rollback() }()

	claim, err := tx.ExecContext(ctx,
		`INSERT INTO contact_layer_requirements (network, self, peer, kind) VALUES (?, ?, ?, ?)
		 ON CONFLICT (network, self, peer, kind) DO NOTHING`,
		keyArgs(key)...)
	if err != nil {
		return domain.ContactLayerRequirement{}, fmt.Errorf("layerrequirement: claim the row of %s: %w", key.Peer, err)
	}
	// Import the v32 floor and immutable pins under the same write lock.
	// Keep the original rows intact for rollback and history.
	if key.Network == domain.MainnetID {
		inserted, e := claim.RowsAffected()
		if e != nil {
			return domain.ContactLayerRequirement{}, e
		}
		if inserted == 1 {
			prior, e := load32(ctx, tx, key)
			if e != nil {
				return domain.ContactLayerRequirement{}, e
			}
			if e = writeRequirement(ctx, tx, prior); e != nil {
				return domain.ContactLayerRequirement{}, e
			}
			if e = writeNewPins(ctx, tx, key, domain.NewContactLayerRequirement(key).Pins, prior.Pins); e != nil {
				return domain.ContactLayerRequirement{}, e
			}
		}
	}
	current, err := load(ctx, tx, key)
	if err != nil {
		return domain.ContactLayerRequirement{}, err
	}
	next, err := change(current)
	if err != nil {
		return domain.ContactLayerRequirement{}, err
	}
	if next.Key != key {
		return domain.ContactLayerRequirement{}, fmt.Errorf("%w: %s", ErrKeyChanged, key.Peer)
	}
	if err := next.Validate(); err != nil {
		return domain.ContactLayerRequirement{}, err
	}
	if err := writeRequirement(ctx, tx, next); err != nil {
		return domain.ContactLayerRequirement{}, err
	}
	if err := writeNewPins(ctx, tx, key, current.Pins, next.Pins); err != nil {
		return domain.ContactLayerRequirement{}, err
	}
	if err := tx.Commit(); err != nil {
		return domain.ContactLayerRequirement{}, fmt.Errorf("layerrequirement: commit update of %s: %w", key.Peer, err)
	}
	return next, nil
}

func validateKey(key domain.ContactLayerRequirementKey) error {
	_, err := domain.NewContactLayerRequirementKey(key.Network, key.Self, key.Peer, key.Kind)
	return err
}

func keyArgs(key domain.ContactLayerRequirementKey) []any {
	return []any{key.Network.String(), key.Self.String(), key.Peer.String(), int64(key.Kind)}
}

// storedRow is one row of contact_layer_requirements as SQLite returns it.
type storedRow struct {
	requiredSeq, releasedSeq, downgradedSeq, negativeSeq sql.NullString
	negativeAt, checkedAt                                sql.NullString
	ek                                                   []byte
	ekGen                                                sql.NullInt64
	keyConflicts                                         int64
	classicUntilKeys, fileKeyRequired                    bool
}

func load32(ctx context.Context, db rowReader, key domain.ContactLayerRequirementKey) (domain.ContactLayerRequirement, error) {
	old := key
	old.Network = domain.LegacyMainnetID
	r, err := load(ctx, db, old)
	r.Key = key
	return r, err
}

func load(ctx context.Context, db rowReader, key domain.ContactLayerRequirementKey) (domain.ContactLayerRequirement, error) {
	var row storedRow
	err := db.QueryRowContext(ctx,
		`SELECT required_seq, released_seq, ek, ek_gen, downgraded_seq, negative_seq, negative_at,
		        key_conflicts, checked_at, classic_until_keys, file_key_required
		   FROM contact_layer_requirements
		  WHERE network = ? AND self = ? AND peer = ? AND kind = ?`,
		keyArgs(key)...).Scan(&row.requiredSeq, &row.releasedSeq, &row.ek, &row.ekGen, &row.downgradedSeq,
		&row.negativeSeq, &row.negativeAt, &row.keyConflicts, &row.checkedAt, &row.classicUntilKeys, &row.fileKeyRequired)
	if errors.Is(err, sql.ErrNoRows) {
		if key.Network == domain.MainnetID {
			return load32(ctx, db, key)
		}
		return domain.NewContactLayerRequirement(key), nil
	}
	if err != nil {
		return domain.ContactLayerRequirement{}, fmt.Errorf("layerrequirement: read the requirement of %s: %w", key.Peer, err)
	}
	pins, err := loadPins(ctx, db, key)
	if err != nil {
		return domain.ContactLayerRequirement{}, err
	}
	requirement, err := row.requirement(key, pins)
	if err != nil {
		return domain.ContactLayerRequirement{}, fmt.Errorf("layerrequirement: the stored requirement of %s: %w", key.Peer, err)
	}
	return requirement, nil
}

func loadPins(ctx context.Context, db rowReader, key domain.ContactLayerRequirementKey) (domain.LayerKeyPins, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT gen, kid FROM contact_layer_key_pins WHERE network = ? AND self = ? AND peer = ? AND kind = ?`,
		keyArgs(key)...)
	if err != nil {
		return domain.LayerKeyPins{}, fmt.Errorf("layerrequirement: read the pins of %s: %w", key.Peer, err)
	}
	defer func() { _ = rows.Close() }()
	byGen := make(map[domain.LayerGeneration]domain.LayerKeyID)
	for rows.Next() {
		var (
			gen int64
			kid []byte
		)
		if err := rows.Scan(&gen, &kid); err != nil {
			return domain.LayerKeyPins{}, fmt.Errorf("layerrequirement: scan a pin of %s: %w", key.Peer, err)
		}
		var id domain.LayerKeyID
		if gen < 0 || len(kid) != len(id) {
			return domain.LayerKeyPins{}, fmt.Errorf("layerrequirement: a malformed pin of %s", key.Peer)
		}
		copy(id[:], kid)
		byGen[domain.LayerGeneration(gen)] = id
	}
	if err := rows.Err(); err != nil {
		return domain.LayerKeyPins{}, fmt.Errorf("layerrequirement: read the pins of %s: %w", key.Peer, err)
	}
	return domain.NewLayerKeyPins(byGen)
}

// requirement turns a stored row back into the domain value. Every NULL is
// an absent optional, never a zero.
func (r storedRow) requirement(key domain.ContactLayerRequirementKey, pins domain.LayerKeyPins) (domain.ContactLayerRequirement, error) {
	requirement := domain.NewContactLayerRequirement(key)
	requirement.Pins = pins
	requirement.ClassicUntilKeys = r.classicUntilKeys
	requirement.FileKeyRequired = r.fileKeyRequired
	if r.keyConflicts < 0 || r.keyConflicts > math.MaxUint32 {
		return domain.ContactLayerRequirement{}, fmt.Errorf("key conflict count %d out of range", r.keyConflicts)
	}
	requirement.KeyConflicts = uint32(r.keyConflicts)

	standing, err := r.standing()
	if err != nil {
		return domain.ContactLayerRequirement{}, err
	}
	requirement.Standing = standing
	if requirement.CachedKey, err = r.cachedKey(key.Kind); err != nil {
		return domain.ContactLayerRequirement{}, err
	}
	if requirement.Downgraded, err = optionalSeq(r.downgradedSeq); err != nil {
		return domain.ContactLayerRequirement{}, err
	}
	if requirement.LastNegative, err = r.lastNegative(); err != nil {
		return domain.ContactLayerRequirement{}, err
	}
	checkedAt, err := optionalTime(r.checkedAt)
	if err != nil {
		return domain.ContactLayerRequirement{}, err
	}
	if at, present := checkedAt.Get(); present {
		requirement.CheckedAt = domain.TimeOf(at)
	}
	return requirement, nil
}

// standing reads the two exclusive columns: required_seq set is a
// requirement, released_seq set a release, neither the standing of a kind
// no record has required yet. The schema refuses both at once.
func (r storedRow) standing() (domain.LayerRequirementStanding, error) {
	required, err := optionalSeq(r.requiredSeq)
	if err != nil {
		return domain.LayerRequirementStanding{}, err
	}
	released, err := optionalSeq(r.releasedSeq)
	if err != nil {
		return domain.LayerRequirementStanding{}, err
	}
	if seq, present := required.Get(); present {
		return domain.LayerRequiredSince(seq), nil
	}
	if seq, present := released.Get(); present {
		return domain.LayerRequirementReleasedAt(seq), nil
	}
	return domain.LayerNeverRequired(), nil
}

func (r storedRow) cachedKey(kind domain.LayerKind) (domain.Optional[domain.LayerPublicKey], error) {
	if !r.ekGen.Valid {
		return domain.None[domain.LayerPublicKey](), nil
	}
	if r.ekGen.Int64 < 0 {
		return domain.None[domain.LayerPublicKey](), fmt.Errorf("cached key generation %d out of range", r.ekGen.Int64)
	}
	key, err := domain.NewLayerPublicKey(kind, domain.LayerGeneration(r.ekGen.Int64), r.ek)
	if err != nil {
		return domain.None[domain.LayerPublicKey](), fmt.Errorf("cached key: %w", err)
	}
	return domain.Some(key), nil
}

func (r storedRow) lastNegative() (domain.Optional[domain.NegativeLayerSignal], error) {
	seq, err := optionalSeq(r.negativeSeq)
	if err != nil {
		return domain.None[domain.NegativeLayerSignal](), err
	}
	at, err := optionalTime(r.negativeAt)
	if err != nil {
		return domain.None[domain.NegativeLayerSignal](), err
	}
	signalSeq, hasSeq := seq.Get()
	signalAt, hasAt := at.Get()
	if hasSeq != hasAt {
		return domain.None[domain.NegativeLayerSignal](), errors.New("negative signal without its seq or its time")
	}
	if !hasSeq {
		return domain.None[domain.NegativeLayerSignal](), nil
	}
	return domain.Some(domain.NegativeLayerSignal{Seq: signalSeq, At: signalAt}), nil
}

func optionalSeq(text sql.NullString) (domain.Optional[domain.IdentityRecordSeq], error) {
	if !text.Valid {
		return domain.None[domain.IdentityRecordSeq](), nil
	}
	if len(text.String) != seqTextWidth {
		return domain.None[domain.IdentityRecordSeq](), fmt.Errorf("record seq %q is not %d digits", text.String, seqTextWidth)
	}
	seq, err := strconv.ParseUint(text.String, 10, 64)
	if err != nil {
		return domain.None[domain.IdentityRecordSeq](), fmt.Errorf("record seq %q: %w", text.String, err)
	}
	return domain.Some(domain.IdentityRecordSeq(seq)), nil
}

func optionalTime(text sql.NullString) (domain.Optional[time.Time], error) {
	if !text.Valid {
		return domain.None[time.Time](), nil
	}
	at, err := time.Parse(time.RFC3339Nano, text.String)
	if err != nil {
		return domain.None[time.Time](), fmt.Errorf("stored time %q: %w", text.String, err)
	}
	return domain.Some(at), nil
}

// seqText is the stored form of a record seq (seqTextWidth).
func seqText(seq domain.IdentityRecordSeq) string {
	return fmt.Sprintf("%0*d", seqTextWidth, uint64(seq))
}

func timeText(at time.Time) string {
	return at.UTC().Format(time.RFC3339Nano)
}

// nullableSeq is the column value of an optional seq: NULL when absent.
func nullableSeq(seq domain.Optional[domain.IdentityRecordSeq]) any {
	if value, present := seq.Get(); present {
		return seqText(value)
	}
	return nil
}

// requirementColumns are the column values of one requirement, in the order
// writeRequirement binds them.
func requirementColumns(r domain.ContactLayerRequirement) []any {
	required, released := domain.None[domain.IdentityRecordSeq](), domain.None[domain.IdentityRecordSeq]()
	if seq, present := r.Standing.Required(); present {
		required = domain.Some(seq)
	}
	if seq, present := r.Standing.Released(); present {
		released = domain.Some(seq)
	}
	var ek, ekGen any
	if cached, present := r.CachedKey.Get(); present {
		ek, ekGen = cached.EK, int64(cached.Gen)
	}
	var negativeSeq, negativeAt any
	if signal, present := r.LastNegative.Get(); present {
		negativeSeq, negativeAt = seqText(signal.Seq), timeText(signal.At)
	}
	var checkedAt any
	if r.CheckedAt.Valid() {
		checkedAt = timeText(r.CheckedAt.Time())
	}
	return []any{
		nullableSeq(required), nullableSeq(released), ek, ekGen, nullableSeq(r.Downgraded),
		negativeSeq, negativeAt, int64(r.KeyConflicts), checkedAt, r.ClassicUntilKeys, r.FileKeyRequired,
	}
}

func writeRequirement(ctx context.Context, tx *sql.Tx, r domain.ContactLayerRequirement) error {
	args := append(requirementColumns(r), keyArgs(r.Key)...)
	if _, err := tx.ExecContext(ctx,
		`UPDATE contact_layer_requirements
		    SET required_seq = ?, released_seq = ?, ek = ?, ek_gen = ?, downgraded_seq = ?,
		        negative_seq = ?, negative_at = ?, key_conflicts = ?, checked_at = ?,
		        classic_until_keys = ?, file_key_required = ?
		  WHERE network = ? AND self = ? AND peer = ? AND kind = ?`,
		args...); err != nil {
		return fmt.Errorf("layerrequirement: write the requirement of %s: %w", r.Key.Peer, err)
	}
	return nil
}

// writeNewPins inserts the pins next adds to stored. A pin of stored that
// next changes or lacks is refused: pins only grow.
func writeNewPins(ctx context.Context, tx *sql.Tx, key domain.ContactLayerRequirementKey, stored, next domain.LayerKeyPins) error {
	before, after := stored.ByGeneration(), next.ByGeneration()
	for gen, kid := range before {
		if kept, present := after[gen]; !present || kept != kid {
			return fmt.Errorf("%w: generation %d of %s", ErrPinChanged, uint64(gen), key.Peer)
		}
	}
	for gen, kid := range after {
		if _, present := before[gen]; present {
			continue
		}
		args := append(keyArgs(key), int64(gen), kid[:])
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO contact_layer_key_pins (network, self, peer, kind, gen, kid) VALUES (?, ?, ?, ?, ?, ?)`,
			args...); err != nil {
			return fmt.Errorf("layerrequirement: pin generation %d of %s: %w", uint64(gen), key.Peer, err)
		}
	}
	return nil
}
