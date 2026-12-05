package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"

	"github.com/go-sql-driver/mysql"

	"github.com/dbsmedya/goarchive/v3/internal/database"
	"github.com/dbsmedya/goarchive/v3/internal/jobspec"
	"github.com/dbsmedya/goarchive/v3/internal/key"
	"github.com/dbsmedya/goarchive/v3/internal/logger"
	"github.com/dbsmedya/goarchive/v3/internal/preflight"
	"github.com/dbsmedya/goarchive/v3/internal/replication"
	"github.com/dbsmedya/goarchive/v3/internal/tracking"
	"github.com/dbsmedya/goarchive/v3/internal/tuning"
	"github.com/dbsmedya/goarchive/v3/internal/types"
)

// run is one job's state for the length of a run.
type run struct {
	cfg  Config
	log  *logger.Logger
	typ  jobspec.Type
	tree *jobspec.Tree
	root key.Def
	keys map[string]key.Def              // every table's key, as the source reports it (preflight)
	meta map[string]types.ColumnMetadata // every table's columns, as the source reports them
	caps caps
	// group is what preflight read about Group Replication at the start: the sides' size limits and
	// the source's membership, for the message of a commit that the group refused (GRT-1).
	group preflight.Group
	// dstPacket is the destination's max_allowed_packet as preflight read it, the baseline the copy
	// sizes its INSERTs under with the writer's own (L2); 0 when preflight's policy was skipped.
	dstPacket uint64
	job       *tracking.Job
	// locks are the run's lock sets; every commit checks them (spec §4 step 4). Explain's
	// run has none and never commits.
	locks *locks

	report   *Report
	progress *Progress // the run's tracker: cfg.Tracker, or one of its own

	// tune is the settings store: cfg.Tuning, or a store that never changes. size is the
	// batch_size the loop or a recovery page loaded for the batch or page in flight; every
	// statement of that batch or page is chunked by it, so no function below the loop reads the
	// store for it (spec fact 1).
	tune *tuning.Store
	size int
}

// caps are the statement caps preflight computed (spec §4.3), by table. The engine never
// sends a key-addressed statement with more tuples than the cap of the index it addresses
// (M5-1): the table's PRIMARY KEY on each server for reads, verification and deletes, the
// child's foreign_key columns for discovery.
type caps struct {
	source, destination, discovery map[string]int
}

func capsOf(res *preflight.Result) caps {
	c := caps{source: map[string]int{}, destination: map[string]int{}, discovery: map[string]int{}}
	for _, cp := range res.Caps {
		switch {
		case cp.Server == "source" && cp.Statement == "by key":
			c.source[cp.Table] = cp.Tuples
		case cp.Server == "source" && cp.Statement == "discovery":
			c.discovery[cp.Table] = cp.Tuples
		case cp.Server == "destination" && cp.Statement == "by key":
			c.destination[cp.Table] = cp.Tuples
		}
	}
	return c
}

// newRun builds a run from preflight's result. sourceDatabase is the source pool's
// database, which prepare has already read (M5-F4).
func newRun(ctx context.Context, cfg Config, res *preflight.Result, job *tracking.Job, sourceDatabase string) (*run, error) {
	r := &run{
		cfg: cfg, log: cfg.Logger, typ: cfg.Spec.Type, tree: jobspec.NewTree(cfg.Spec),
		keys: res.Keys, caps: capsOf(res), group: res.Group, dstPacket: res.DestinationMaxAllowedPacket, job: job,
		report: &Report{Copied: map[string]int64{}, Deleted: map[string]int64{}, Conversions: map[string]map[uint16]uint64{},
			Verified: map[string]int64{}},
		tune: cfg.Tuning, size: cfg.Processing.BatchSize, progress: cfg.Tracker,
	}
	if r.progress == nil {
		r.progress = NewProgress(cfg.began)
	}
	if r.tune == nil {
		p := cfg.Processing
		r.tune = tuning.Constant(tuning.Settings{BatchSize: p.BatchSize, BatchDeleteSize: p.BatchDeleteSize,
			SleepSeconds: p.SleepSeconds, DeleteSleepSeconds: p.DeleteSleepSeconds})
	}
	if r.typ != jobspec.Purge {
		r.report.Verification = cfg.Verification
	}
	r.root = res.Keys[cfg.Spec.RootTable]
	var tables []string
	for _, n := range r.tree.CopyOrder() {
		tables = append(tables, n.Table)
		if _, ok := r.keys[n.Table]; !ok {
			return nil, fmt.Errorf("engine: preflight returned no key for %s", n.Table)
		}
		if r.caps.source[n.Table] < 1 {
			return nil, fmt.Errorf("engine: preflight returned no statement cap for %s", n.Table)
		}
		if n.Parent != nil && r.caps.discovery[n.Table] < 1 {
			return nil, fmt.Errorf("engine: preflight returned no discovery cap for %s", n.Table)
		}
		if r.typ != jobspec.Purge && r.caps.destination[n.Table] < 1 {
			return nil, fmt.Errorf("engine: preflight returned no destination statement cap for %s", n.Table)
		}
	}
	if r.typ != jobspec.Purge {
		meta, err := sourceColumns(ctx, cfg.Source, sourceDatabase, tables)
		if err != nil {
			return nil, err
		}
		r.meta = meta
	}
	return r, nil
}

// byKeyChunk is how many keys of table one read, verification statement carries: within
// the batch size, the source cap and the destination cap, so both servers see the same
// chunks in the same order.
func (r *run) byKeyChunk(table string) int {
	n := min(r.pageSize(), r.caps.source[table])
	if d, ok := r.caps.destination[table]; ok {
		n = min(n, d)
	}
	return n
}

func (r *run) discoveryChunk(table string) int {
	return min(r.pageSize(), r.caps.discovery[table])
}

// deleteChunk is how many keys the next DELETE on table carries: batch_delete_size as the store
// holds it now, within the statement cap. It is read after the DELETE's sleep and gate decision
// (deleteTree, step 4), so a size changed during either applies to this DELETE.
func (r *run) deleteChunk(table string) int {
	return min(r.deleteSetting(), r.caps.source[table])
}

// deleteSetting is batch_delete_size as the store holds it now.
func (r *run) deleteSetting() int {
	n := r.cfg.Processing.BatchDeleteSize
	if r.tune != nil {
		n = r.tune.Load().BatchDeleteSize
	}
	return n
}

// pageSize is the batch_size of the batch or recovery page in flight: the value loadSize read
// when it began, or the starting value before the first.
func (r *run) pageSize() int {
	if r.size > 0 {
		return r.size
	}
	return r.cfg.Processing.BatchSize
}

// loadSize reads batch_size once, at the top of a batch or a recovery page, and keeps it for the
// whole of it: the fetch limit, the end test and the chunk size of every read, discovery and
// verification statement (spec fact 1). A change made during the batch applies to the next.
func (r *run) loadSize() int {
	if r.tune != nil {
		r.size = r.tune.Load().BatchSize
	}
	return r.pageSize()
}

// pauseGate is the run's pause gate: the sentinel file and the store's socket pause.
func (r *run) pauseGate() *sentinelGate {
	g := newSentinelGate(r.cfg.Processing.SentinelFile, r.log)
	g.tune = r.tune
	g.progress = r.progress
	return g
}

// execute recovers the job's logged work, then runs the loop.
func (r *run) execute(ctx context.Context) error {
	r.progress.setPhase(PhaseRecovering)
	if err := r.recover(ctx); err != nil {
		return &stageError{stage: "recovery", err: err}
	}
	r.progress.setPhase(PhaseRunning)
	if r.report.Stopped {
		return nil
	}
	if r.cfg.Progress > 0 {
		stop, err := r.startProgress(ctx)
		if err != nil {
			return err
		}
		defer stop()
	}
	return r.loop(ctx)
}

// startProgress reads the optimizer's estimate of the where range, now that recovery is done,
// and starts the --progress reporter (R50, PRC-1): an EXPLAIN of the count, never the count.
// The returned stop prints the final line.
func (r *run) startProgress(ctx context.Context) (func(), error) {
	p, err := explainOne(ctx, r.cfg.Source, r.root.Table, rangeCountSQL(r.root, r.cfg.Spec.Where))
	if err != nil {
		return nil, fmt.Errorf("engine: --progress estimate on %s: %w", r.root.Table, err)
	}
	total, err := estimateRoots(p.Rows, r.root.Table)
	if err != nil {
		return nil, fmt.Errorf("engine: --progress estimate on %s: %w", r.root.Table, err)
	}
	r.progress.setEstimate(total)
	out := r.cfg.Out
	if out == nil {
		out = os.Stdout
	}
	rep := newProgressReporter(r.progress, r.cfg.Progress, r.typ, out)
	if r.cfg.ProgressLog {
		rep.log = r.log
	}
	rep.start()
	return rep.stop, nil
}

// loop runs batches from the start of the where range (spec §6.5): each fetch continues
// after the last key of the previous batch, held in memory only.
func (r *run) loop(ctx context.Context) error {
	sentinel := r.pauseGate()
	var last key.Key
	for {
		if stopRequested(r.cfg.Stop) {
			r.report.Stopped = true
			return nil
		}
		if err := sentinel.wait(ctx, r.cfg.Stop); err != nil {
			return err
		}
		if stopRequested(r.cfg.Stop) {
			r.report.Stopped = true
			return nil
		}
		size := r.loadSize()
		r.progress.at("fetch", r.root.Table)
		roots, err := r.fetch(ctx, r.cfg.Source, last, size)
		if err != nil {
			return err
		}
		if len(roots) == 0 {
			r.progress.markComplete()
			return nil
		}
		last = roots[len(roots)-1]
		if err := r.batch(ctx, roots); err != nil {
			if errors.Is(err, errHoldStopped) {
				r.report.Stopped = true
				return nil
			}
			return &stageError{stage: fmt.Sprintf("batch %d", r.report.Batches+1), err: err}
		}
		r.report.Batches++
		r.progress.addBatch()
		if len(roots) < size {
			r.progress.markComplete()
			return nil
		}
		r.progress.at("sleep", "")
		if err := followSleep(ctx, r.cfg.Stop, r.tune, func(s tuning.Settings) float64 { return s.SleepSeconds }); err != nil {
			return err
		}
	}
}

// fetch reads the next batch of root keys (spec §7.2) on q: the source pool for a run, the
// connection Explain already holds for dry-run (Codex M6 B1).
func (r *run) fetch(ctx context.Context, q reader, last key.Key, size int) ([]key.Key, error) {
	var args []any
	if last != nil {
		args = key.AfterArgs(last)
	}
	args = append(args, size)
	rows, err := q.QueryContext(ctx, fetchSQL(r.root, r.cfg.Spec.Where, last != nil), args...)
	if err != nil {
		return nil, onSource(fmt.Errorf("engine: root fetch on %s: %w", r.root.Table, err))
	}
	defer func() { _ = rows.Close() }()
	var out []key.Key
	for rows.Next() {
		k, err := r.root.Scan(rows)
		if err != nil {
			return nil, onSource(fmt.Errorf("engine: root fetch on %s: %w", r.root.Table, err))
		}
		out = append(out, k)
	}
	if err := rows.Err(); err != nil {
		return nil, onSource(fmt.Errorf("engine: root fetch on %s: %w", r.root.Table, err))
	}
	return out, nil
}

// onSource and onDestination mark MySQL error 3024 from a read with the endpoint whose pool ran
// it (MXE-1), where the read returns, for the command's diagnostic; the error's text is unchanged.
// A read they do not mark reaches the diagnostic without an endpoint, which then names both
// configured values.
func onSource(err error) error { return database.OnEndpoint(database.EndpointSource, err) }

func onDestination(err error) error { return database.OnEndpoint(database.EndpointDestination, err) }

// batch runs the job type's phases over one batch of root keys (spec §7.1). Its source reads
// run on one session that readBatch releases before the first gate wait; each delete chunk
// takes its own (LAG-1).
func (r *run) batch(ctx context.Context, roots []key.Key) error {
	if r.typ == jobspec.CopyOnly && r.cfg.Spec.ResumeEnabled() {
		var err error
		if roots, err = r.dropLogged(ctx, roots); err != nil || len(roots) == 0 {
			return err
		}
	}
	t, err := r.readBatch(ctx, roots)
	if err != nil {
		return err
	}
	switch r.typ {
	case jobspec.Archive:
		if err := r.deleteTree(ctx, t); err != nil {
			return err
		}
		if err := r.complete(ctx, tracking.StatusCopied, roots); err != nil {
			return err
		}
	case jobspec.Purge:
		if err := r.waitForLag(ctx); err != nil {
			return err
		}
		if err := r.logDeleting(ctx, roots); err != nil {
			return err
		}
		r.reached(atLogged)
		if err := r.deleteTree(ctx, t); err != nil {
			return err
		}
		if err := r.complete(ctx, tracking.StatusDeleting, roots); err != nil {
			return err
		}
	}
	r.report.Roots += int64(len(roots))
	r.progress.addRoots(int64(len(roots)))
	r.log.Infof("Batch %d: %d roots of %s (%s)", r.report.Batches+1, len(roots), r.root.Table, r.typ)
	return nil
}

// readBatch runs a batch's source reads on one pinned session, which it closes on return,
// before any gate wait or delete (LAG-1): a session held idle through a long replication
// hold is closed by the server under the run. It discovers the batch's tree and, for archive
// and copy-only, copies it.
func (r *run) readBatch(ctx context.Context, roots []key.Key) (*tree, error) {
	src, err := r.cfg.Source.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = src.Close() }()
	t, err := r.discover(ctx, src, roots)
	if err != nil {
		return nil, err
	}
	switch r.typ {
	case jobspec.Archive:
		if err := r.copy(ctx, src, t, tracking.StatusCopied); err != nil {
			return nil, err
		}
		r.reached(atCommitted)
	case jobspec.CopyOnly:
		if err := r.copy(ctx, src, t, tracking.StatusCompleted); err != nil {
			return nil, err
		}
		r.reached(atCommitted)
	}
	return t, nil
}

func (r *run) reached(p point) {
	if r.cfg.at != nil {
		r.cfg.at(p)
	}
}

// errHoldStopped is a first signal that ended a replication hold (LAG-1). loop and recover
// map it to a stopped run: what the batch or page committed stays logged, and the next run's
// recovery finishes it.
var errHoldStopped = errors.New("engine: replication hold ended by a stop request")

func (r *run) waitForLag(ctx context.Context) error {
	if r.cfg.Lag == nil || r.typ == jobspec.CopyOnly {
		return nil
	}
	r.progress.at("wait", "")
	err := r.cfg.Lag.WaitForLag(ctx, r.cfg.Stop)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, replication.ErrStopped):
		return errHoldStopped
	}
	return fmt.Errorf("engine: replication lag gate: %w", err)
}

// inDestinationTx runs f in a destination transaction and commits it through the guard. c says
// which log write it is, and roots what the batch's roots are logged as when the commit fails, for the
// message of a commit that Group Replication refused (GRT-1).
func (r *run) inDestinationTx(ctx context.Context, c Commit, roots tracking.Status, f func(*sql.Tx) error) error {
	tx, err := r.cfg.Destination.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := f(tx); err != nil {
		_ = tx.Rollback()
		// A statement refused with 3231 ends the transaction as a GroupWriteSetError; the transaction is
		// rolled back above and never committed after a failed statement.
		return r.endedBy(err, c, "log write", roots)
	}
	if err := r.commit(ctx, tx, atLogWritten); err != nil {
		_ = tx.Rollback()
		if g := r.groupCommitError(err, c, "log write", roots); g != nil {
			return g
		}
		return err
	}
	return nil
}

// groupErrno is MySQL error 3100, the replication hook's failure ("Error on observer while running
// replication hook 'before_commit'"), which Group Replication returns for a commit it refuses.
const groupErrno = 3100

// rootsStatus is what a batch's roots are logged as while its deletes run: copied for an archive,
// deleting for a purge. A copy-only run deletes nothing.
func (r *run) rootsStatus() tracking.Status {
	if r.typ == jobspec.Purge {
		return tracking.StatusDeleting
	}
	return tracking.StatusCopied
}

// groupWriteSetErrno is MySQL error 3231: a statement took the transaction's write set over the limit Group
// Replication sets (fact 25).
const groupWriteSetErrno = 3231

// groupSide is the side a transaction of commit c runs on, that side's limit and membership at the start, and
// the setting that sizes the transaction with its value now: batch_delete_size for a delete chunk, batch_size
// for the rest.
func (r *run) groupSide(c Commit) (side string, limit preflight.SizeLimit, setting string, value int) {
	if c == CommitDelete {
		return "source", r.group.SourceSizeLimit(), "batch_delete_size", r.deleteSetting()
	}
	return "destination", r.group.DestinationSizeLimit(), "batch_size", r.pageSize()
}

// mysqlErrno reports whether err holds a MySQL error of number n, through any wrapper.
func mysqlErrno(err error, n uint16) bool {
	var me *mysql.MySQLError
	return err != nil && errors.As(err, &me) && me.Number == n
}

// groupCommitError returns err as a *GroupCommitError when it is MySQL error 3100 at commit c and the
// limit of the side that commit ran on was known at the start; otherwise nil, and the caller keeps
// the error as it was (spec §4.4, fact 12). what leads the message; roots is what the batch's roots are
// logged as after a failure of c.
func (r *run) groupCommitError(err error, c Commit, what string, roots tracking.Status) *GroupCommitError {
	if !mysqlErrno(err, groupErrno) {
		return nil
	}
	g := &GroupCommitError{Commit: c, What: what, Roots: roots, Err: err}
	g.Side, g.Limit, g.Setting, g.Value = r.groupSide(c)
	if !g.Limit.Known {
		return nil
	}
	return g
}

// groupWriteSetError returns err as a *GroupWriteSetError when it holds MySQL error 3231, through any
// wrapper, in a transaction of commit c whose side's limit was known at the start; otherwise nil
// (spec §4.4, rev 5.2). A site calls it on the error its transaction ends with, so a statement added to that
// transaction later is covered without a new wrap. The other errors of these transactions are other errors.
func (r *run) groupWriteSetError(err error, c Commit, what string, roots tracking.Status) *GroupWriteSetError {
	if !mysqlErrno(err, groupWriteSetErrno) {
		return nil
	}
	g := &GroupWriteSetError{Commit: c, What: what, Roots: roots, Err: err}
	g.Side, g.Limit, g.Setting, g.Value = r.groupSide(c)
	if !g.Limit.Known {
		return nil
	}
	return g
}

// endedBy is err, or the GroupWriteSetError it becomes: the end of a transaction's function, on the error
// it ends with.
func (r *run) endedBy(err error, c Commit, what string, roots tracking.Status) error {
	if g := r.groupWriteSetError(err, c, what, roots); g != nil {
		return g
	}
	return err
}

// commit is the guarded commit (spec §4 step 4): after the transaction's writes, the run
// checks that it still holds both lock sets, then commits. A failed check leaves tx to the
// caller's rollback. The check is a separate SELECT on the lock sessions, never part of the
// DML. at is the crash point between the writes and the check.
func (r *run) commit(ctx context.Context, tx *sql.Tx, at point) error {
	r.reached(at)
	if err := r.locks.check(ctx); err != nil {
		return err
	}
	return tx.Commit()
}

// logDeleting logs purge roots as deleting, in their own transaction, before any delete
// (spec §6.3). A root the log already holds fails as RecurringRootError (RKP-2).
func (r *run) logDeleting(ctx context.Context, roots []key.Key) error {
	r.progress.at("log", "")
	return r.inDestinationTx(ctx, CommitLogBefore, tracking.StatusDeleting, func(tx *sql.Tx) error {
		return r.logInsertError(r.job.Insert(ctx, tx, tracking.StatusDeleting, roots))
	})
}

// complete moves roots from status from to completed after their deletes (spec §6.3).
func (r *run) complete(ctx context.Context, from tracking.Status, roots []key.Key) error {
	r.progress.at("log", "")
	return r.inDestinationTx(ctx, CommitLogAfter, from, func(tx *sql.Tx) error {
		return r.job.Transition(ctx, tx, from, tracking.StatusCompleted, roots)
	})
}

// prepare passes st through the fault seam.
func (r *run) prepare(st *statement) {
	if r.cfg.fault != nil {
		r.cfg.fault(st)
	}
}

// queryKeys runs a statement that reads keys of d on q, then checks for warning 3170 on the
// same session (spec §7.1a).
func (r *run) queryKeys(ctx context.Context, q queryer, d key.Def, st statement) ([]key.Key, error) {
	r.prepare(&st)
	rows, err := q.QueryContext(ctx, st.query, st.args...)
	if err != nil {
		return nil, fmt.Errorf("engine: %s on %s: %w", st.op, st.table, err)
	}
	var out []key.Key
	for rows.Next() {
		k, err := d.Scan(rows)
		if err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("engine: %s on %s: %w", st.op, st.table, err)
		}
		out = append(out, k)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("engine: %s on %s: %w", st.op, st.table, err)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := key.CheckRangeWarning(ctx, q); err != nil {
		return nil, fmt.Errorf("engine: %s on %s: %w", st.op, st.table, err)
	}
	return out, nil
}

// reader is a pool, a pinned connection or a transaction, for a read that checks no warning.
type reader interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// queryer is a pinned connection or a transaction: never a pool, whose SHOW WARNINGS might
// run on another session (key.CheckRangeWarning refuses one).
type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}
