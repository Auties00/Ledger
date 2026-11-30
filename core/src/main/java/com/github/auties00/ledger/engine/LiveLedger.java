package com.github.auties00.ledger.engine;

import com.github.auties00.ledger.Commit;
import com.github.auties00.ledger.Entry;
import com.github.auties00.ledger.KeyCodec;
import com.github.auties00.ledger.KeyRange;
import com.github.auties00.ledger.Keyspace;
import com.github.auties00.ledger.Ledger;
import com.github.auties00.ledger.LedgerException;
import com.github.auties00.ledger.Snapshot;
import com.github.auties00.ledger.Transaction;
import com.github.auties00.ledger.ValueCodec;
import com.github.auties00.ledger.WriteBatch;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntConsumer;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

/// A store: the engine of [Ledger.Builder#memory()], and of a store in a directory, which also journals every commit
/// to a [LogWriter] and checkpoints it into the trees of a [PageFile].
///
/// A batch commits through a pipeline that holds no lock ([PendingCommit]): the committing thread prepares it, the
/// thread holding the sequencing role gives it the next sequence in the order commits arrive, the committing thread
/// applies its writes once the commits before it on the same keys have applied theirs, and the thread holding the
/// publishing role publishes the applied commits in the order of their sequences by advancing [#latest]. Readers see
/// a commit whole or not at all. Transactions and batches with a range removal run alone instead: they hold both roles
/// once every commit given a sequence has published. So does a bulk commit: a batch of at least [#BULK_RUN_WRITES]
/// puts to a paged key space whose latest tree holds none of its entries, or of at least [#RUN_APPEND_WRITES] to a
/// paged key space whose latest tree holds some, if it finds the store idle, which keeps its puts of new keys in a
/// [PackedRun] rather than on chains, appending them to the run of the commits before it until a checkpoint's cut
/// closes that run. A batch's range removal counts the entries it removes after the commit, on a thread of its own,
/// against a read registered at the commit before ([PendingRanges]).
///
/// After publishing, the publisher prunes the versions no reader can need any more, applies the range removals every
/// reader has passed, and sweeps a few keys of the whole store; prunes and drops of chains happen only while holding
/// the publishing role, so a chain is dropped only once its last writer has published.
///
/// A store in a directory reads each key space's tree under the writes in memory ([ReadPoint]). Once every reader's
/// tree holds a version, the writer drops it from memory, except in resident key spaces, which keep every entry; a
/// range removal stays as a record while a reader's tree may hold keys it removed. A resident key space gets the
/// entries of the checkpoint the store opened from through its [ResidentLoader], from its first use on a thread of the
/// loader's own, or while the store opens; a write of a key the loader has not reached waits for it.
public final class LiveLedger implements Ledger {
    /// The bytes by which the array a resident value came in may exceed it before the value takes an array of its own.
    private static final int RESIDENT_SLACK = 64;
    private static final int READER_SLOTS = 256;
    private static final int SWEEP_BUDGET = 64;
    /// The chains [#finishSweep()] prunes per hold of the publishing role: a commit that finds the role held waits for at
    /// most this many, a few tens of microseconds.
    private static final int SWEEP_CHUNK = 256;
    /// The ends of a pass [#finishSweep()] goes to: the pass it finds under way began under older readers, and only the
    /// next one is whole under those of now.
    private static final int SWEEP_PASSES = 2;
    private static final int PRUNE_CHUNK = 1_024;
    /// The dropped chains a commit takes out of the ordered maps, more than the sweep and its own writes drop.
    private static final int COMMIT_REMOVALS = 256;
    /// The passes of the publisher between two maintenances when nothing asks for one sooner: the counts and trees
    /// readers no longer need wait that long to go.
    private static final int MAINTAIN_EVERY = 16;
    /// The writes from which a commit of the pipeline looks up the chains of its keys a block at a time
    /// ([ChainIndex.Lookups]): fewer go one at a time, which a commit of one or two writes, the most common, keeps to.
    private static final int BLOCK_OPENS = 8;
    /// The writes up to which a commit's lookups also load the newest version of each key they find, which its writes
    /// read once the commit has a sequence: the lines of a larger commit's first writes leave the caches before then.
    private static final int TOUCHED_HEADS = 256;
    /// The blocks a commit opens one write at a time, at most, after a block whose lookups found none of their keys, as
    /// the blocks of a batch of new keys do: their lookups probe for nothing that the open then probes for again, in an
    /// index the caches hold when a commit is filling it. Each such block doubles the blocks it skips, from one, and a
    /// block that found a key takes the next one back to one; a block of a batch overwriting keys that memory holds one
    /// in three of finds none about once in 600.
    private static final int SKIPPED_BLOCKS = 64;
    /// The writes from which a commit of the pipeline lets go of itself as the pipeline's last commit once it is
    /// published ([#forgetLastCommits()]): the commit holds about 100 bytes of state per write (its batch's arrays, its
    /// chains, its key spaces and the writes as applied), 100 KiB at this many, against two compare-and-sets of the
    /// roles and one small allocation.
    static final int FORGET_AFTER_WRITES = 1_024;
    /// The spill room of the [Applier] of a commit a recovery replays.
    private static final int REPLAYED = -1;
    /// The puts to one paged key space from which a batch is a bulk commit there, if the latest tree holds none of the
    /// key space's entries: it runs alone and keeps its puts of new keys in a [PackedRun], about 60 bytes over the key
    /// each, where a chain, a version and the commit's record of the write took about 160. Fewer go to chains, which a
    /// commit of a few writes holds no lock for.
    static final int BULK_RUN_WRITES = 2_048;
    /// The puts to one paged key space whose latest tree holds entries of it from which a batch that finds the store
    /// idle keeps its puts of new keys in a [PackedRun] too, appended to the key space's run and counted against that
    /// tree rather than looked up in it: a steady writer's batches of a hundred messages, a put to the messages and one
    /// to their index each, then keep about 340 bytes per message where chains kept about 534.
    ///
    /// A batch that finds another commit under way, or the requests lock held, keeps its writes on chains, so writers
    /// that meet never run alone for it. So does one of fewer than [#BULK_RUN_WRITES] puts to a key space no tree holds
    /// entries of, as a new store's history arrives: its batches would run alone into a run only until
    /// [#MEDIUM_RUN_ENTRIES] and take chains after it, and compiling both paths and the checkpoint of both in the first
    /// seconds of the process added 150 to 420 ms of writer time to the second of the first ingests of a history of
    /// 200,000 messages in batches of a thousand, each of about 600 ms, while the run kept that heap only until the
    /// first checkpoint.
    static final int RUN_APPEND_WRITES = 64;
    /// The entries a run counted against a populated tree takes at most, from the commit that makes it and from those
    /// that append to it: past three quarters of 2^17, its hash table would take an array of 2^18 slots, which with the
    /// ends of its keys would be humongous in a heap of 2 MiB regions, and each doubling another one.
    static final int MEDIUM_RUN_ENTRIES = 3 << 15;
    private static final VarHandle LAST_PUBLISHED;
    private static final VarHandle LATEST;

    static {
        try {
            LAST_PUBLISHED = MethodHandles.lookup().findVarHandle(Padded.PublishedFields.class, "last", PendingCommit.class);
            LATEST = MethodHandles.lookup().findVarHandle(Padded.PublishedFields.class, "latest", long.class);
        } catch (ReflectiveOperationException exception) {
            throw new ExceptionInInitializerError(exception);
        }
    }
    /// The most threads a commit reads tree pages with before it is given a sequence, its own included, about the queue
    /// depth that keeps a solid-state drive busy.
    private static final int PREFETCH_THREADS = 32;

    private final Map<String, KeyspaceState> states;
    private List<KeyspaceState> sweepOrder;
    private final Map<String, Keyspace<?, ?>> keyspaces;
    private final HeapPool pool;
    // The last commit to arrive for a sequence: an arrival swaps itself in, then links the commit it replaced to
    // itself through PendingCommit.arrival, so the arrivals form a list in the order of the swaps
    private final Padded.CommitReference arrivalTail;
    // The last arrival the sequencer took off the list, from which it follows the links; written holding the
    // sequencing role
    private final Padded.CommitReference arrivalCursor;
    // Held by the thread giving sequences to the arrived commits, or by an exclusive operation
    private final Padded.Role sequencing;
    // Held by the thread publishing applied commits in order, by maintenance, or by an exclusive operation
    private final Padded.Role publishing;
    // The last commit given a sequence and the next sequence; guarded by sequencing
    private final Padded.Sequenced sequenced;
    // The latest sequence and the last commit published, which an exclusive operation waits to reach the last
    // sequenced; written under publishing
    private final Padded.Published published;
    // Raised by the thread that waits for the sequencing role, or holds it, for an exclusive operation: the commits
    // then leave the role to it, so it is not starved by threads that take the role again and again
    private final Padded.Role sequencingWanted;
    // Raised by the thread that waits for the publishing role, or holds it, for an exclusive operation or the work of
    // a checkpoint
    private final Padded.Role publishingWanted;
    // Taken by the threads that want the roles for exclusive operations and checkpoints; barging, so transactions
    // that follow each other hand it on without parking, except while a checkpoint waits for it
    private final ReentrantLock requests;
    // Raised while the work of a checkpoint waits for the requests lock: transactions then stop barging
    private final Padded.Role checkpointWaiting;
    // publishApplied, which waiting commits run to help, made once
    private final Runnable publishHelper;
    // What every batch of the store shares, made once rather than with each batch
    private final ArrayWriteBatch.Scope batchScope;
    // The frames of a pass of the publisher, queued in the log together; guarded by the publishing role
    private final LogWriter.Batch passFrames;
    // The passes of the publisher since the last maintenance; guarded by the publishing role
    private int passesSinceMaintenance;
    // The cut of a checkpoint whose trees are not published yet, or null; written holding the publishing role. No
    // uncounted run is made while it is set: the run's base would not be the latest tree once those trees publish
    private volatile Cut outstandingCut;
    // The thread running an exclusive operation, or null
    private volatile Thread exclusiveOwner;
    // The failure of the log that stopped publication, after which no commit publishes, or null
    private volatile RuntimeException broken;
    private final ReaderTable readers;
    // The latest sequence, for the drops of chains
    private final LongSupplier latestSequence;
    // Raised by a prune that left a chain a later one may shorten, so the sweep starts a pass; lowered when it does
    private final Padded.Role sweepWanted;
    private volatile boolean closed;
    private int sweepIndex;
    private MemorySegment sweepAfter;
    // Where the sweep stands in the index of a key space it walks by index ([KeyspaceState#sweepsIndex()]), or null
    // before it starts there
    private ChainIndex.Cursor sweepCursor;
    // The log bytes, and the heap by the log's estimate, of the commits the open replayed, which the trees lack
    private long replayedBytes;
    private long replayedHeap;
    // Whether the open is replaying its log, from its first replayed commit, before the store attaches its log, until
    // endReplay: a replayed put of a resident key space of byte arrays then overwrites in place the array of the version
    // it replaces ([Applier#replayedArray(Version, int)])
    private boolean replayingOpen;
    // The replayed puts of the open that made a version on the array of the version they replace, for tests; a put that
    // restamps the head of its chain replaces no version and is counted in restamped instead
    private int replayedInPlace;
    // The stamp of the open's first replayed write, or Long.MAX_VALUE outside the open's replay: a version stamped at or
    // after it was made by a replayed commit, which listed its chain for the next checkpoint. The resident loader's
    // versions are below it, as the loader stamps them as the checkpoint they come from and the replay skips every
    // commit at or below the checkpoint
    private long replayFloor = Long.MAX_VALUE;
    // The replayed puts of the open that gave the head of their chain their value and stamp, making no version
    // (Applier.putReplayedBytes); the heap the log's estimate gives them counts toward the first checkpoint
    private long restamped;
    // The rooms the open's replay asked its runs' builders for ([ReplayValues#reserve(PackedRun.Builder, long)]), for
    // tests
    private int replayReservations;
    // Whether a prune left a chain that a later one may shorten, so the sweep has work; guarded by the publishing role
    private boolean sweepPending;
    // Whether the sweep's current pass over the store found such a chain
    private boolean sweepFound;
    // The passes the sweep has ended; guarded by the publishing role
    private long sweepEnds;
    // The reader bounds and floor the current pass started under
    private long[] passBounds;
    private long passCutBound;
    // The bounds and floor of the last complete pass that left chains, or null: under the same ones a pass frees nothing
    private long[] sweptBounds;
    private long sweptCutBound;
    private final Map<Integer, KeyspaceState> byId;
    private int maxId;
    private LogWriter log;
    private AutoCloseable[] resources;
    private PageFile pages;
    private FreeSpace space;
    private Checkpointer checkpointer;
    // The trees of the latest published checkpoint, or null
    private volatile TreeVersion tree;
    // The views commits have published of the runs of their puts of new keys, counted holding the roles after each
    // view is the key space's run: a lookup made before a commit's turn holds while this and the trees are unchanged
    private volatile long runViews;
    // The file of large values, or null for a store in memory
    private BlobFile blobs;
    // The threshold of the key spaces the store finds in its catalog without being opened with them
    private long largeValues = Long.MAX_VALUE;
    // The smallest threshold of a key space of the store: a batch whose values are all smaller writes none to the
    // file of large values
    private long minLargeValues = Long.MAX_VALUE;
    // The versions whose units of the file of large values no published checkpoint has taken; guarded by the
    // publishing role
    private final ArrayList<InFlight> inFlight;
    // The resident key spaces whose loaders have not put every entry in memory yet: while there is none, a commit
    // looks for no key to wait for
    private final AtomicInteger unloaded;
    // Held shared by each count of a range removal that runs on a thread of its own, and exclusively by a close once its
    // last checkpoint is done, so no such count reads the files as they close
    private final ReentrantReadWriteLock rangeCountGate;
    // Starts the counts of range removals that run on threads of their own
    private volatile Executor rangeCounts;
    // The chunks the values of the fastest commits of a store with pages share
    private final ValueSlab valueSlab;
    // The paged values waiting for a checkpoint that may leave the heap for the log, or null for a store that moves none
    private SpillQueue spills;
    // What a pipelined commit calls with its sequence once it has one, before it applies, or null; for tests that hold
    // a commit there. Plain: set before the committing threads start
    private LongConsumer sequencedHookForTests;
    // What a prune on a committing thread runs once it found the version a reader keeps below another it keeps, before
    // it links the two, or null; for tests that run a maintenance there. Plain: set before the committing threads start
    private Runnable pruneHookForTests;
    // What a prune on a committing thread runs after checking the reader table and before computing the tree floor, or
    // null; for tests that open a snapshot and publish a checkpoint there. Plain: set before the committing threads start
    private Runnable pruneFloorHookForTests;
    // What a commit that keeps puts in runs runs once it planned them and looked its keys up, before it takes the roles,
    // or null; for tests that change the store there. Plain: set before the committing threads start
    private Runnable planHookForTests;
    // Whether a commit that finds the store idle may keep its puts in runs ([#RUN_APPEND_WRITES]); cleared only by tests
    // of the chains such commits would otherwise take. Plain: set before the committing threads start
    private boolean idleRuns = true;

    /// Creates an empty store with `keyspaces`.
    ///
    /// @param keyspaces the key spaces, with unique names
    /// @param pool the memory of the store's write batches
    public LiveLedger(Collection<Keyspace<?, ?>> keyspaces, HeapPool pool) {
        this.states = new LinkedHashMap<>();
        this.keyspaces = new LinkedHashMap<>();
        for (var keyspace : keyspaces) {
            this.states.put(keyspace.name(), new KeyspaceState(keyspace));
            this.keyspaces.put(keyspace.name(), keyspace);
        }
        this.sweepOrder = List.copyOf(states.values());
        this.pool = pool;
        var arrivalStart = new PendingCommit(0);
        this.arrivalTail = new Padded.CommitReference(arrivalStart);
        this.arrivalCursor = new Padded.CommitReference(arrivalStart);
        this.sequencing = new Padded.Role();
        this.publishing = new Padded.Role();
        this.sequenced = new Padded.Sequenced();
        this.published = new Padded.Published();
        sequenced.last = new PendingCommit(0);
        published.last = sequenced.last;
        this.latestSequence = this::latest;
        this.readers = new ReaderTable(READER_SLOTS, latestSequence);
        this.sweepWanted = new Padded.Role();
        this.sequencingWanted = new Padded.Role();
        this.publishingWanted = new Padded.Role();
        this.requests = new ReentrantLock();
        this.checkpointWaiting = new Padded.Role();
        this.publishHelper = this::publishApplied;
        this.batchScope = new ArrayWriteBatch.Scope(this, pool, this.keyspaces, this::borrowFrom);

        this.passFrames = new LogWriter.Batch();
        sequenced.next = 1;
        this.byId = new HashMap<>();
        this.resources = new AutoCloseable[0];
        this.inFlight = new ArrayList<>();
        this.unloaded = new AtomicInteger();
        this.rangeCountGate = new ReentrantReadWriteLock();
        this.rangeCounts = task -> Thread.ofVirtual().name("ledger-range-count").start(task);
        this.valueSlab = new ValueSlab();
    }

    /// Makes this store one in a directory, whose checkpoints are in `pages`; called before anything is recovered.
    void useDataFile(PageFile pages, FreeSpace space) {
        this.pages = pages;
        this.space = space;
        for (var state : states.values()) {
            state.lazy = true;
        }
    }

    /// Makes `spills` the queue of the paged values that may leave the heap for the log until a checkpoint takes them;
    /// called before anything is recovered, in a store in a directory.
    void useSpills(SpillQueue spills) {
        this.spills = spills;
    }

    /// {@return the queue of the paged values that may leave the heap for the log, or `null`}
    SpillQueue spills() {
        return spills;
    }

    /// Makes `blobs` the file of large values: a batch writes there each value of at least `threshold` bytes, or of
    /// the bytes `overrides` gives for its key space by name; called before anything is recovered.
    void useBlobs(BlobFile blobs, long threshold, Map<String, Long> overrides) {
        this.blobs = blobs;
        this.largeValues = threshold;
        var smallest = Long.MAX_VALUE;
        for (var state : states.values()) {
            state.largeValues = overrides.getOrDefault(state.keyspace.name(), threshold);
            smallest = Math.min(smallest, state.largeValues);
        }
        this.minLargeValues = smallest;
    }

    /// Records that the store knows the key space `name` as `id`.
    ///
    /// A key space the store was not opened with is kept as a hidden one, so its entries survive the checkpoints of
    /// this open.
    void bind(int id, String name) {
        maxId = Math.max(maxId, id);
        var state = states.get(name);
        if (state == null) {
            if (pages == null) {
                return;
            }
            state = new KeyspaceState(Keyspace.paged(name, KeyCodec.bytes(), ValueCodec.bytes()));
            state.largeValues = largeValues;
            minLargeValues = Math.min(minLargeValues, largeValues);
            state.lazy = true;
            states.put(name, state);
            sweepOrder = List.copyOf(states.values());
        }
        state.id = id;
        byId.put(id, state);
    }

    /// Starts from the checkpoint `superblock` names, whose catalog is `catalog`: binds its key spaces, publishes its
    /// trees and gives each resident key space with entries its [ResidentLoader].
    ///
    /// @param residentAtOpen whether the loaders put the entries in memory now, rather than from the first use of
    ///                       their key spaces
    /// @param failures receives the failures of the loaders that run beside the store
    void loadCheckpoint(Superblock superblock, Catalog.Contents catalog, boolean residentAtOpen,
                        Consumer<? super LedgerException> failures) {
        maxId = Math.max(maxId, catalog.maxId());
        var roots = new TreeRoot[catalog.maxId() + 1];
        for (var entry : catalog.entries()) {
            bind(entry.id(), entry.name());
            roots[entry.id()] = entry.root();
        }
        var sequence = superblock.sequence();
        tree = new TreeVersion(superblock.number(), sequence, sequence, roots, superblock.catalog(), superblock.freeList(),
                superblock.blobFreeList(), null);
        published.latest = sequence;
        sequenced.next = sequence + 1;
        var stamp = Reads.stamp(sequence, 0);
        for (var entry : catalog.entries()) {
            var state = byId.get(entry.id());
            state.counts.reset(sequence, entry.root() == null ? 0 : entry.root().count());
            if (!state.resident || entry.root() == null) {
                continue;
            }
            var loader = new ResidentLoader(this, pages, state, stamp, failures);
            state.loading = loader;
            unloaded.incrementAndGet();
            if (residentAtOpen) {
                loader.loadNow();
            }
        }
    }

    /// Records that a loader put every entry of its key space in memory.
    void residentLoaded() {
        unloaded.decrementAndGet();
    }

    /// Makes the loaders of the resident key spaces call `hook` after they register their read, with 0, and after
    /// each run of leaves they install, with the runs installed so far; for tests that pause them there.
    void hookResidentLoadsForTests(IntConsumer hook) {
        for (var state : states.values()) {
            var loader = state.loading;
            if (loader != null) {
                loader.stepHookForTests = hook;
            }
        }
    }

    /// Makes each pipelined commit call `hook` with its sequence once it has one, before it applies, or none if `null`;
    /// for tests that hold a commit between the two, set before the threads that commit start.
    void hookSequencedForTests(LongConsumer hook) {
        sequencedHookForTests = hook;
    }

    /// Makes each prune on a committing thread run `hook` once it found the version a reader keeps below another it
    /// keeps, before it links the two, or nothing if `null`; for tests that run a maintenance there, set before the
    /// threads that commit start.
    void hookPruneForTests(Runnable hook) {
        pruneHookForTests = hook;
    }

    /// Makes each prune on a committing thread run `hook` after checking the reader table and before computing the tree
    /// floor, or nothing if `null`; for tests that open a snapshot and publish a checkpoint there, set before the
    /// threads that commit start.
    void hookPruneFloorForTests(Runnable hook) {
        pruneFloorHookForTests = hook;
    }

    /// Makes each commit that keeps puts in runs run `hook` once it planned them and looked its keys up, before it takes
    /// the roles, or nothing if `null`; for tests that change the store there, set before the threads that commit start.
    void hookPlanForTests(Runnable hook) {
        planHookForTests = hook;
    }

    /// Keeps the puts of commits that find the store idle on chains, as those of a contended store, so only bulk
    /// commits over key spaces no tree holds an entry of make runs; for tests of the chains, set before any commit.
    void keepIdleCommitsOnChainsForTests() {
        idleRuns = false;
    }

    /// {@return whether memory holds every entry of the key space `keyspace`, for tests of its loader}
    boolean residentLoadedForTests(Keyspace<?, ?> keyspace) {
        return states.get(keyspace.name()).loading == null;
    }

    /// Replays the commit `sequence` the log holds, the `length` bytes at `start` of `body`, unless the file of large
    /// values lacks one of its units.
    ///
    /// The units are read before anything applies, and taken again from the free pages once the commit applies. What
    /// the commit leaves in memory until a checkpoint takes it keeps nothing of `body`, whose array the open opens a
    /// later frame into once the frame's commits apply, unless `values` was told to keep it
    /// ([ReplayValues#keepFrame()]): the keys are copied by their chains and runs, the bounds of range removals into
    /// arrays of their own, resident values as at every put, and the values of paged key spaces into the chunks of
    /// `values`, but in a store that moves values off the heap. The decoder of a resident key space reads its value
    /// where it lies in `body`: an untrusted one gets a copy, which it may keep, and a trusted one must copy what it
    /// keeps ([ValueCodec#ofTrusted]), as the store reuses its memory once the call returns.
    ///
    /// There `body` is that of the frame at `frameOffset` of `segment`, which holds it durably, and at most `logFrom`
    /// bytes of log start at the frame. A value of the log's last budget ([SpillQueue#keepsReplayed(long)]) is copied
    /// into a chunk and listed in the queue of values that may leave the heap, as the values of a live commit are; one
    /// before it moves to the log at once, tagged where it lies in `body`, from [SpillQueue#LOG_VALUE_MIN] bytes whether
    /// the run of its key space takes it or it goes to a chain, so the values of a long log neither stay in the heap
    /// until the first checkpoint nor are copied, and no body outlives its commit.
    ///
    /// The puts and removals before the log's last budget of a paged key space go, for the keys memory holds no chain
    /// of, to a [PackedRun] of the key space rather than to chains: a value in the log, or in a chunk if shorter, and the
    /// key, in arrays with no object per write, where a logged value costs less than a chain's version and [LogValue].
    /// [#endReplay(ReplayValues)] publishes the runs. A run's arrays, once full, grow to the entries the log's frames
    /// up to its last budget are expected to give it at the rate the frames replayed so far gave them
    /// ([ReplayValues#reserve(PackedRun.Builder, long)]), so a long log copies them a few times rather than at every
    /// doubling. A key space's first range removal publishes its run before it counts what it removes, and the key
    /// space's later writes go to chains, so every range removal stamped after the run's writes is newer than all of
    /// them. A write that goes to a chain while the run of its key space is still being built, of the log's last
    /// budget, of a value in the file of large values or refused by the run, takes what the run holds of its key as
    /// the tree's state of it ([#replayHint(KeyspaceState, MemorySegment, ReplayValues)]), as the trees the open found
    /// lack the run's writes.
    ///
    /// A split commit's body is its head's, and `section` its value frames, which hold the values its puts left to the
    /// section: each such value is replayed as the others, from the value frame that holds it, which takes the place of
    /// `body` and `frameOffset` for it.
    ///
    /// @param section the value frames of a split commit, those of a frame of type [FrameBody#COMMIT_SPLIT], or `null`
    /// @param values the chunks and the state of this open's replay
    /// @param segment the use of the segment that holds the frame, or `null` to move no value
    /// @return whether it replayed the commit
    boolean replay(long sequence, byte[] body, int start, int length, FrameBody.ValueFrames section, ReplayValues values,
                   LogSegmentView segment, long frameOffset, long logFrom) {
        var view = values.frame(body);
        values.reached(logFrom);
        // Where each value frame's bytes start in the section, and the bytes of the section
        var sectionStarts = section == null ? null : new int[section.count()];
        var sectionBytes = 0L;
        for (var frame = 0; section != null && frame < section.count(); frame++) {
            sectionStarts[frame] = (int) sectionBytes;
            sectionBytes += section.length(frame);
        }
        var queue = segment == null ? null : spills;
        // Whether the values go to the log at once rather than to chunks the queue lists
        var moves = queue != null && !queue.keepsReplayed(logFrom);
        // The plaintext of each unit of a resident key space, whose version keeps the value; null for one of a paged
        // key space, which the version names alone, or of a key space that no longer exists
        var units = new ArrayList<byte[]>();
        // The bytes of the units, and of those memory keeps
        var unitBytes = new long[2];
        var missing = new boolean[1];
        // The puts the queue lists, for the room of the commit's record
        var listed = new int[1];
        // The writes that may go to chains, which size the applier's list of the keys the commit touched: not those of
        // a key space whose writes go to its run, nearly all of a long log's, but all of one that replays to chains
        var chained = new int[1];
        // The kinds and key spaces of the writes alone, with no slice of a key or a value
        FrameBody.readCommitKinds(body, start, length, section != null, new FrameBody.KindVisitor() {
            @Override
            public void put(int keyspace) {
                loadForReplay(keyspace);
                var state = byId.get(keyspace);
                if (state == null) {
                    return;
                }
                var blind = replayHint(state) == TreeSearch.BLIND;
                if (!blind || !moves || values.toChains(state)) {
                    chained[0]++;
                }
                if (blind && queue != null && !moves) {
                    listed[0]++;
                }
            }

            @Override
            public void remove(int keyspace) {
                loadForReplay(keyspace);
                var state = byId.get(keyspace);
                if (state != null && (!moves || replayHint(state) != TreeSearch.BLIND || values.toChains(state))) {
                    chained[0]++;
                }
            }

            @Override
            public void putExternal(int keyspace, long length, PageRef ref) {
                chained[0]++;
                loadForReplay(keyspace);
                if (blobs == null || missing[0]) {
                    missing[0] = true;
                    return;
                }
                // Every unit of the commit authenticates, with its length, before any of its writes applies
                var state = byId.get(keyspace);
                if (state != null && state.resident) {
                    var unit = blobs.readUnit(ref);
                    if (unit == null || Bytes.i32(unit, PageFormat.LENGTH) != length) {
                        missing[0] = true;
                        return;
                    }
                    units.add(unit);
                    unitBytes[1] += unit.length;
                } else if (blobs.authenticates(ref, length)) {
                    units.add(null);
                } else {
                    missing[0] = true;
                    return;
                }
                unitBytes[0] += (long) ref.pages() * PageFormat.SIZE;
            }
        });
        if (missing[0]) {
            return false;
        }
        var next = new int[1];
        // Only for the open's replay, before the store attaches its log and starts the threads that read, checkpoint
        // or tick: a commit replayed into an open store overwrites no array
        if (!replayingOpen && log == null && checkpointer == null) {
            replayingOpen = true;
            replayFloor = Reads.stamp(sequence, 0);
        }
        var restampedBefore = restamped;
        var applier = new Applier(sequence, null, chained[0], false, false, 0, true);
        // The writes that went to runs rather than to chains
        var runWrites = new int[1];
        // Made at the first put the queue lists, so a commit with none allocates no record
        var record = new SpillQueue.Record[1];
        // Whether the segment recorded the commit, before its first value moves there
        var noted = new boolean[1];
        FrameBody.readCommit(body, view, start, length, section, new FrameBody.Visitor() {
            @Override
            public void putExternal(int keyspace, MemorySegment key, long length, PageRef ref) {
                var unit = units.get(next[0]++);
                var state = byId.get(keyspace);
                if (state == null) {
                    return;
                }
                if (unit == null) {
                    applier.putUnit(state, key, Math.toIntExact(length), replayHint(state, key, values), ref);
                } else {
                    var value = MemorySegment.ofArray(unit).asSlice(PageFormat.HEADER, length).asReadOnly();
                    applier.put(state, key, value, residentValue(state, null, value), replayHint(state, key, values), ref);
                }
                blobs.claim(ref);
            }

            @Override
            public void put(int keyspace, int keyAt, int keyLength, int valueAt, int bytes) {
                put(keyspace, keyAt, keyLength, body, view, frameOffset, -1, valueAt, bytes);
            }

            @Override
            public void putSection(int keyspace, int keyAt, int keyLength, int frame, int valueAt, int bytes) {
                put(keyspace, keyAt, keyLength, section.body(frame), section.view(frame), section.offset(frame),
                        sectionStarts[frame], valueAt, bytes);
            }

            /// Replays a put whose key is the `keyLength` bytes at `keyAt` of the commit's body and whose value is the
            /// `bytes` bytes at `valueAt` of `frameArray`, the opened body of the frame at `valueFrame` of the segment,
            /// `frameView` a read-only segment of all of it: the commit's own, or a value frame of its section, whose
            /// bytes start at `sectionStart` of the section, -1 for the commit's own.
            private void put(int keyspace, int keyAt, int keyLength, byte[] frameArray, MemorySegment frameView,
                             long valueFrame, int sectionStart, int valueAt, int bytes) {
                var state = byId.get(keyspace);
                if (state == null) {
                    return;
                }
                if (replayHint(state) != TreeSearch.BLIND) {
                    if (state.resident && state.keyspace.values() == BuiltinCodecs.BYTES_VALUE) {
                        var hash = Segments.hash(body, keyAt, keyLength);
                        // A value of the section lies in another body than its key, which the in-place path needs
                        if (frameArray != body
                                || !applier.putReplayedBytes(state, body, keyAt, keyLength, hash, valueAt, bytes)) {
                            var key = view.asSlice(keyAt, keyLength);
                            applier.put(state, applier.claim(state, key, hash), key, frameView.asSlice(valueAt, bytes),
                                    null, false, null, null, 0, null, TreeSearch.UNKNOWN, null);
                        }
                        return;
                    }
                    var value = frameView.asSlice(valueAt, bytes);
                    applier.put(state, view.asSlice(keyAt, keyLength), value,
                            state.resident ? residentValue(state, null, value) : null);
                    return;
                }
                // Hashed once for both the lookup of its chain and the run's table
                var hash = moves ? Segments.hash(body, keyAt, keyLength) : 0;
                var run = moves ? runFor(state, body, keyAt, keyLength, hash, values,
                        bytes >= SpillQueue.LOG_VALUE_MIN ? segment : null, bytes) : null;
                if (run != null) {
                    var stamp = applier.nextStamp();
                    if (bytes >= SpillQueue.LOG_VALUE_MIN) {
                        if (!noted[0]) {
                            queue.noteReplayed(sequence, segment);
                            noted[0] = true;
                        }
                        var crypto = values.crypto(queue);
                        queue.tagReplayedInto(crypto, stamp, frameArray, valueAt, bytes);
                        run.putLogged(body, keyAt, keyLength, hash, stamp, segment, valueFrame, valueAt,
                                crypto.tagHigh(), crypto.tagLow(), bytes);
                    } else if (ReplayValues.shared(bytes)) {
                        var at = values.copy(frameArray, valueAt, bytes);
                        run.put(body, keyAt, keyLength, hash, stamp, values.view(), at, bytes);
                    } else {
                        run.put(body, keyAt, keyLength, hash, stamp, null, 0, 0);
                    }
                    values.reserve(run, queue.replayBudget());
                    runWrites[0]++;
                    return;
                }
                var key = view.asSlice(keyAt, keyLength);
                var value = frameView.asSlice(valueAt, bytes);
                if (moves && bytes >= SpillQueue.LOG_VALUE_MIN) {
                    // On the frame's body for as long as it takes to tag it there: a slice of its view, at valueAt
                    applier.put(state, applier.claim(state, key, hash), key, value, null, false, frameView, null, valueAt,
                            null, replayHint(state, key, values), null);
                    if (!noted[0]) {
                        queue.noteReplayed(sequence, segment);
                        noted[0] = true;
                    }
                    if (!queue.moveReplayed(values.crypto(queue), applier.lastVersion(), segment, valueFrame, valueAt,
                            frameArray)) {
                        // The version stays on the body, which no later frame may then be opened into
                        values.keepFrame();
                    }
                    return;
                }
                // The key's hash, when the run's lookup took it, serves the claim of its chain too
                var chain = moves ? applier.claim(state, key, hash) : applier.claim(state, key);
                var at = replayPaged(applier, state, chain, key, value, values, replayHint(state, key, values));
                if (queue != null && !moves) {
                    if (record[0] == null) {
                        record[0] = queue.record(sequence, listed[0]);
                    }
                    // Where the value starts in the frame's body, or in the section
                    record[0].add(applier.lastVersion(), sectionStart < 0 ? valueAt : -1 - (sectionStart + valueAt),
                            bytes);
                }
            }

            @Override
            public void delete(int keyspace, int keyAt, int keyLength) {
                var state = byId.get(keyspace);
                if (state != null) {
                    var hint = replayHint(state);
                    if (hint == TreeSearch.BLIND) {
                        var hash = moves ? Segments.hash(body, keyAt, keyLength) : 0;
                        var run = moves ? runFor(state, body, keyAt, keyLength, hash, values, null, 0) : null;
                        if (run != null) {
                            run.delete(body, keyAt, keyLength, hash, applier.nextStamp());
                            values.reserve(run, queue.replayBudget());
                            runWrites[0]++;
                            return;
                        }
                        // On the key's chain, opened as a commit of the pipeline opens it: the other path checks first
                        // that the key exists, which a blind hint answers no for any key memory holds no version of
                        var key = view.asSlice(keyAt, keyLength);
                        applier.delete(state, moves ? applier.claim(state, key, hash) : applier.claim(state, key), key,
                                replayHint(state, key, values));
                    } else {
                        applier.delete(state, view.asSlice(keyAt, keyLength));
                    }
                }
            }

            @Override
            public void deleteRange(int keyspace, MemorySegment from, MemorySegment to) {
                var state = byId.get(keyspace);
                if (state != null) {
                    // Counted over the run of the writes before it, and newer than every write the run takes
                    publishRun(state, values.stopRun(state));
                    // The removal keeps its bounds until a checkpoint takes it
                    applier.deleteRange(state, from == null ? null : Segments.copy(from), to == null ? null : Segments.copy(to));
                }
            }
        });
        applier.publish();
        sequenced.next = sequence + 1;
        var listing = record[0];
        if (listing != null) {
            // The values lie at their addresses in the frame's body, so the commit's body starts at 0 of it
            listing.locate(segment, frameOffset, 0, 0, false);
            if (section != null) {
                var offsets = new long[section.count()];
                var lengths = new int[section.count()];
                for (var frame = 0; frame < offsets.length; frame++) {
                    offsets[frame] = section.offset(frame);
                    lengths[frame] = section.length(frame);
                }
                listing.valueFrames(sectionStarts, lengths);
                listing.locateValueFrames(offsets);
            }
            // The log's last budget, which the queue holds without moving any
            queue.add(listing);
        }
        // The section counts as the writer counted it, as part of the commit's body
        var bodyBytes = length + sectionBytes;
        replayedBytes += 13 + bodyBytes + unitBytes[0];
        // As the writes would have held on chains, so the first checkpoint comes when it would have: a put that restamped
        // its chain's head counts as one that made a version
        replayedHeap += LogWriter.heapOf(bodyBytes, unitBytes[1],
                applier.touched.size() + runWrites[0] + Math.toIntExact(restamped - restampedBefore), false);
        return true;
    }

    /// Ends the open's replay: publishes the runs of the writes it kept in arrays, and `values` gives back what it took
    /// of the queue of values that may leave the heap and forgets the last frame body.
    void endReplay(ReplayValues values) {
        // One at a time, each builder let go of before the next run is built
        for (var state : values.runStates()) {
            publishRun(state, values.stopRun(state));
        }
        values.end(spills);
        replayReservations += values.reservations();
        // No write overwrites a version's array, or restamps a version, from now on
        replayingOpen = false;
        replayFloor = Long.MAX_VALUE;
    }

    /// {@return the builder of the run of `state` that takes a replayed write of the key that is the `keyLength` bytes at
    /// `keyAt` of `body`, whose hash is `hash` ([Segments#hash(byte\[\], int, int)]), or `null` if the write goes to a
    /// chain: the key space replays to chains from its first range removal, memory holds a chain of the key, or the
    /// builder is full}
    ///
    /// A key the replay wrote to a chain never goes to the run: during the replay the chains of such a key space are
    /// dropped only by its range removals, after which it replays to chains, so the run's entry of a key is always older
    /// than the versions of its chain.
    ///
    /// @param segment the log segment of the value the write moves there, or `null` for a write of none
    /// @param length the bytes of the value the write puts, 0 for a removal
    private static PackedRun.Builder runFor(KeyspaceState state, byte[] body, int keyAt, int keyLength, int hash,
                                            ReplayValues values, LogSegmentView segment, int length) {
        var run = values.run(state);
        return run != null && run.takes(keyLength, segment, length) && state.chain(body, keyAt, keyLength, hash) == null
                ? run : null;
    }

    /// Publishes the run `builder` of `state` holds, the open's writes of the key space kept in arrays, over the tree the
    /// store opened from; nothing if `builder` is `null` or empty.
    private void publishRun(KeyspaceState state, PackedRun.Builder builder) {
        if (builder == null || builder.isEmpty()) {
            return;
        }
        var trees = tree;
        state.publishRun(builder.build(trees == null ? null : trees.root(state.id), pages));
    }

    /// Applies a replayed put of `value`, a slice of a frame body, to `state`, a paged key space of a store with pages,
    /// on a copy the version keeps: in a chunk of `values`, or on an array of its own.
    ///
    /// @param chain the chain of `key`, which the caller claimed ([Applier#claim(KeyspaceState, MemorySegment)])
    ///
    /// @param inTree the state of `key` before the put, as [#replayHint(KeyspaceState, MemorySegment, ReplayValues)]
    ///               gives it
    /// @return where the copy starts in the chunk, or 0 on an array of its own
    private static int replayPaged(Applier applier, KeyspaceState state, Chain chain, MemorySegment key,
                                   MemorySegment value, ReplayValues values, byte inTree) {
        var length = Math.toIntExact(value.byteSize());
        if (!ReplayValues.shared(length)) {
            var own = Segments.toBytes(value);
            applier.put(state, chain, key, MemorySegment.ofArray(own).asReadOnly(), own, false, null, null, 0, null, inTree, null);
            return 0;
        }
        var at = values.copy(value, 0, length);
        var view = values.view();
        // No array for the frame: the replay has none, and the chunk takes more values after this one
        applier.put(state, chain, key, view.asSlice(at, length), null, false, view, null, at, null, inTree, null);
        return at;
    }

    /// {@return how the replay applies a write of `state`: [TreeSearch#BLIND] for a paged key space of a store with a
    /// data file, [TreeSearch#UNKNOWN] for any other}
    ///
    /// A blind write looks its key up in memory only, as the pipeline's commits write paged key spaces
    /// ([#prepareValue(ArrayWriteBatch, int, KeyspaceState, byte\[\], Object\[\])]), so the replay reads no leaf of a
    /// paged tree: a lookup would read one a write and leave it in the page cache until the cache's idle eviction,
    /// every leaf the log's writes reach. The tree settles what the write does to the count ([BlindWrites]), at the
    /// first count or checkpoint that needs it, from the trees the open found, which no replayed commit changes.
    private byte replayHint(KeyspaceState state) {
        return pages != null && !state.resident ? TreeSearch.BLIND : TreeSearch.UNKNOWN;
    }

    /// {@return how the replay applies a write of `key` to `state` that goes to a chain: as
    /// [#replayHint(KeyspaceState)] gives, unless the run `values` is building of `state` holds `key`, whose entry then
    /// gives the key's state before the write: [TreeSearch#FOUND] after a put, [TreeSearch#ABSENT] after a removal}
    ///
    /// The run is no part of the trees until [#endReplay(ReplayValues)] publishes it, so a blind write of such a key
    /// would take the trees' state of the key instead: a put of a key the trees lack would count twice, and a removal
    /// would be dropped as a removal of nothing when no tree holds the key space.
    private byte replayHint(KeyspaceState state, MemorySegment key, ReplayValues values) {
        var hint = replayHint(state);
        if (hint == TreeSearch.BLIND) {
            var run = values.building(state);
            var entry = run == null ? -1 : run.find(key);
            if (entry >= 0) {
                return run.removes(entry) ? TreeSearch.ABSENT : TreeSearch.FOUND;
            }
        }
        return hint;
    }

    /// Puts in memory every entry of the key space `id` if it is a resident one whose loader has not, before the log's
    /// replay writes it: the replay writes as an exclusive operation does, without waiting for keys.
    private void loadForReplay(int id) {
        if (unloaded.get() == 0) {
            return;
        }
        var state = byId.get(id);
        var loader = state == null ? null : state.loading;
        if (loader != null) {
            loader.loadNow();
        }
    }

    /// {@return the log bytes of the commits the open replayed, which the trees lack}
    long replayedBytes() {
        return replayedBytes;
    }

    /// {@return the heap the commits the open replayed hold until a checkpoint takes them, as [LogWriter#appendedHeap()]
    /// estimates it}
    long replayedHeap() {
        return replayedHeap;
    }

    /// {@return the replayed puts of the open that made a version on the array of the version they replaced
    /// ([Applier#replayedArray(Version, int)]), not counting those [#restampedForTests()] counts; for tests}
    int replayedInPlaceForTests() {
        return replayedInPlace;
    }

    /// {@return the replayed puts of the open that gave the head of their key's chain their value and stamp, making no
    /// version ([Applier#putReplayedBytes(KeyspaceState, byte\[\], int, int, int, int, int)]); for tests}
    long restampedForTests() {
        return restamped;
    }

    /// {@return the rooms the open's replay asked its runs' builders for ([ReplayValues#reserve(PackedRun.Builder,
    /// long)]); for tests}
    int replayReservationsForTests() {
        return replayReservations;
    }

    /// Gives an id to every key space the store does not know yet.
    ///
    /// @return the body of the catalog frame naming them, or `null` if there is none
    FrameBody assignIds() {
        FrameBody catalog = null;
        for (var state : states.values()) {
            if (state.id == -1) {
                state.id = ++maxId;
                byId.put(state.id, state);
                if (catalog == null) {
                    catalog = new FrameBody();
                }
                catalog.catalog(state.id, state.keyspace.name());
            }
        }
        return catalog;
    }

    /// Starts journaling to `log`, which holds every commit replayed so far, checkpointing through `checkpointer`, and
    /// makes the store close `resources` after the log when it closes.
    void attach(LogWriter log, FrameBody catalog, Checkpointer checkpointer, AutoCloseable... resources) {
        this.log = log;
        this.checkpointer = checkpointer;
        this.resources = resources;
        if (spills != null) {
            // Before the first frame, so the writer locates the frames of every commit
            log.useSpills(spills);
            spills.useLog(log);
        }
        if (catalog != null) {
            log.append(FrameBody.CATALOG, latest(), catalog);
        }
        if (blobs != null) {
            // Durable before this open's first unit, so no later open reuses its nonces; it goes to the log with the
            // first commit, whose force it then shares, and a close with no commit drops it, as no unit took the epoch
            log.defer(FrameBody.EPOCH, latest(), FrameBody.epoch(blobs.epoch()));
            blobs.epochGate(() -> log.awaitFrames(log.flushDeferred()));
            log.useBlobs(blobs);
        }
    }

    KeyspaceState state(Keyspace<?, ?> keyspace) {
        Objects.requireNonNull(keyspace, "keyspace");
        var state = states.get(keyspace.name());
        if (state == null || !state.keyspace.equals(keyspace)) {
            throw new IllegalArgumentException("The store was not opened with " + keyspace);
        }
        // The first use of a resident key space starts its loader
        var loader = state.loading;
        if (loader != null) {
            loader.start();
        }
        return state;
    }

    void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("The store is closed");
        }
    }

    ReaderTable readers() {
        return readers;
    }

    long latest() {
        return published.latest;
    }

    /// {@return the log the store journals to, or `null` for a store in memory}
    LogWriter log() {
        return log;
    }

    /// {@return the data file of a store in a directory, or `null` for a store in memory; for tests}
    PageFile pagesForTests() {
        return pages;
    }

    /// {@return the checkpointer of a store in a directory, or `null` for a store in memory}
    Checkpointer checkpointer() {
        return checkpointer;
    }

    /// {@return the trees of the latest published checkpoint, or `null`}
    TreeVersion tree() {
        return tree;
    }

    /// {@return what a read registered at `sequence` sees}
    ///
    /// The read must be registered before the call, so the tree it takes stays pinned.
    ReadPoint point(long sequence) {
        var version = tree;
        while (version != null && version.sequence > sequence) {
            version = version.older;
        }
        return new ReadPoint(Reads.boundOf(sequence), version, pages);
    }

    /// {@return what the writer sees at `bound`, over the latest trees}
    ReadPoint writerPoint(long bound) {
        return new ReadPoint(bound, tree, pages);
    }

    @Override
    public <K, V> Optional<V> get(Keyspace<K, V> keyspace, K key) {
        ensureOpen();
        var state = state(keyspace);
        var lease = readers.enter();
        try {
            return Reads.get(state, keyspace, key, point(lease.sequence()));
        } finally {
            readers.exit(lease);
        }
    }

    @Override
    public <K, V> List<Entry<K, V>> range(Keyspace<K, V> keyspace, KeyRange<K> range, int limit) {
        ensureOpen();
        var state = state(keyspace);
        var lease = readers.enter();
        try {
            return Reads.range(state, keyspace, range, limit, point(lease.sequence()));
        } finally {
            readers.exit(lease);
        }
    }

    @Override
    public <K, V> long forEach(Keyspace<K, V> keyspace, KeyRange<K> range, BiPredicate<? super K, ? super V> visitor) {
        ensureOpen();
        var state = state(keyspace);
        var lease = readers.enter();
        try {
            return Reads.forEach(state, keyspace, range, point(lease.sequence()), visitor);
        } finally {
            readers.exit(lease);
        }
    }

    @Override
    public <K, V> Optional<Entry<K, V>> first(Keyspace<K, V> keyspace, KeyRange<K> range) {
        ensureOpen();
        var state = state(keyspace);
        var lease = readers.enter();
        try {
            return Reads.first(state, keyspace, range, point(lease.sequence()));
        } finally {
            readers.exit(lease);
        }
    }

    @Override
    public <K, R> Optional<R> readEncoded(Keyspace<K, ?> keyspace, K key, Function<? super MemorySegment, ? extends R> reader) {
        ensureOpen();
        var state = state(keyspace);
        var lease = readers.enter();
        try {
            return Reads.readEncoded(state, keyspace, key, point(lease.sequence()), reader);
        } finally {
            readers.exit(lease);
        }
    }

    @Override
    public <K> long forEachEncoded(Keyspace<K, ?> keyspace, KeyRange<K> range,
                                   BiPredicate<? super MemorySegment, ? super MemorySegment> visitor) {
        ensureOpen();
        var state = state(keyspace);
        var lease = readers.enter();
        try {
            return Reads.forEachEncoded(state, keyspace, range, point(lease.sequence()), visitor);
        } finally {
            readers.exit(lease);
        }
    }

    @Override
    public long size(Keyspace<?, ?> keyspace) {
        ensureOpen();
        var state = state(keyspace);
        // Registered as a read: the publisher drops the counts below the oldest read, and the latest may move on
        var lease = readers.enter();
        try {
            return state.count(point(lease.sequence()));
        } finally {
            readers.exit(lease);
        }
    }

    @Override
    public WriteBatch newBatch() {
        ensureOpen();
        return new ArrayWriteBatch(batchScope);
    }

    /// {@return the least bytes of a byte array put to `keyspace` that a batch borrows rather than copies, or
    /// [Long#MAX_VALUE] if it copies every value}
    ///
    /// A value is borrowed only where it always goes to the file of large values, which [#writeUnits(ArrayWriteBatch)]
    /// seals it into before the commit is given a sequence, so the commit's frame records the unit alone: a paged key
    /// space of byte arrays, whose array is its own encoding, of a store with that file. The threshold of a key space
    /// is set before recovery and never changes.
    private long borrowFrom(Keyspace<?, ?> keyspace) {
        var state = states.get(keyspace.name());
        if (blobs == null || state == null || state.resident || keyspace.values() != BuiltinCodecs.BYTES_VALUE) {
            return Long.MAX_VALUE;
        }
        return state.largeValues;
    }

    @Override
    public Commit commit(WriteBatch batch) {
        Objects.requireNonNull(batch, "batch");
        if (!(batch instanceof ArrayWriteBatch writes) || writes.owner() != this) {
            throw new IllegalArgumentException("Another store created the batch");
        }
        ensureOpen();
        if (writes.size() > Reads.MAX_OPS) {
            throw new IllegalArgumentException("A batch holds at most " + Reads.MAX_OPS + " writes: " + writes.size());
        }
        if (writes.isEmpty()) {
            return ticket(latest());
        }
        checkNotInTransaction();
        if (checkpointer != null) {
            checkpointer.throttle();
        }
        writes.prepare(pages == null, valueSlab, states);
        var units = writeUnits(writes);
        // Needed only to release the units of large values no log frame names
        var outcome = units == null ? null : new Applier[1];
        Commit commit;
        try {
            if (unloaded.get() != 0) {
                awaitLoaded(writes);
            }
            var bulk = bulkPlan(writes);
            commit = writes.removesRanges() || bulk != null ? commitAlone(writes, units, outcome, bulk)
                    : commitPipelined(writes, units, outcome);
        } finally {
            if (outcome != null && (outcome[0] == null || !outcome[0].logged())) {
                // No log frame names them
                for (var unit : units) {
                    if (unit != null) {
                        blobs.release(unit);
                    }
                }
            }
        }
        afterCommit();
        return commit;
    }

    /// Commits `writes`, which holds a range removal, as an exclusive operation: the removal counts the keys it
    /// removes, which needs every commit before it applied and none after it started.
    ///
    /// In a store in a directory, a removal of a paged key space with a tree counts them after the commit instead,
    /// unless an earlier write of the batch wrote the key space ([PendingRanges]): the count reads the nodes of the tree
    /// on the paths to the range's bounds, which the page cache holds none of after an open, and would make the commit
    /// wait for those reads before its frame is queued. Each such count starts on a thread of its own once the commit
    /// is published, beside the log's force.
    ///
    /// A commit that keeps puts of new keys in runs runs alone too ([#bulkPlan(ArrayWriteBatch)]): holding both roles,
    /// every commit before it has published and none after it is given a sequence until it has, and no checkpoint
    /// publishes or prunes, so a key of such a key space with no chain and no entry in the run is one the trees the run
    /// is counted against may hold, or, with none, one the commit's own writes are the first of, which it counts as it
    /// applies them. A key space that no longer qualifies once the roles are held takes the commit's writes to chains.
    ///
    /// @param outcome receives the writes as applied, or `null`
    /// @param bulk the key spaces the batch may keep its puts of new keys of in runs, or `null`
    private Commit commitAlone(ArrayWriteBatch writes, PageRef[] units, Applier[] outcome, BulkPlan bulk) {
        var hints = prefetch(writes, bulk);
        var hook = planHookForTests;
        if (hook != null && bulk != null) {
            hook.run();
        }
        Applier applier = null;
        enterExclusive();
        try {
            ensureOpen();
            checkHealthy();
            applier = new Applier(sequenced.next, log == null ? null : FrameBody.forCommit(writes, units, pool), writes.size(),
                    pages != null && log != null, writes.sharesChunk(), spillRoom(writes));
            if (outcome != null) {
                outcome[0] = applier;
            }
            if (bulk != null) {
                applier.startRuns(bulk);
            }
            try {
                var size = writes.size();
                for (var i = 0; i < size; i++) {
                    applyAlone(writes, i, applier, hints, units);
                }
                applier.finishFrame();
            } catch (RuntimeException | Error throwable) {
                // A resident value whose decoder throws, or a tree that cannot be read, stops the batch
                applier.rollback();
                throw throwable;
            }
            // The versions reference the batch's array, if any does, which the batch then no longer writes
            writes.finish();
            var sequence = applier.publish();
            sequenced.next++;
            return ticket(sequence);
        } finally {
            exitExclusive();
            if (applier != null) {
                applier.countRangesLater();
            }
        }
    }

    /// Applies write `index` of `writes`, a batch that runs alone, holding both roles.
    ///
    /// @param hints what the lookups before the batch's turn found, or `null`
    /// @param units the unit of the file of large values of each put, or `null`
    private void applyAlone(ArrayWriteBatch writes, int index, Applier applier, Hints hints, PageRef[] units) {
        var state = states.get(writes.keyspace(index).name());
        switch (writes.kind(index)) {
            case ArrayWriteBatch.PUT -> {
                var key = writes.key(index);
                var value = writes.value(index);
                var unit = units == null ? null : units[index];
                var inTree = hints == null ? TreeSearch.UNKNOWN : hints.of(index, tree, runViews);
                var bulk = applier.bulkRun(state);
                if (bulk != null) {
                    // Hashed once for the chain index and the run's table
                    var hash = Segments.hash(key);
                    if (applier.putToRun(bulk, state, key, hash, value, writes, index, unit)) {
                        return;
                    }
                    // The run's entry, newer than the trees, is the key's state before this write: one of the commit,
                    // unpublished, or of a commit before it that the run's newest view holds
                    if (bulk.builder.find(key, hash) >= 0) {
                        inTree = TreeSearch.FOUND;
                    }
                }
                var decoded = state.resident ? residentValue(state, writes.decodedValue(index), value) : null;
                applier.put(state, applier.claim(state, key), key, value, writes.ownValue(index),
                        writes.borrowed(index), writes.home(index), writes.homeArray(index), writes.homeOffset(index), decoded,
                        inTree, unit);
            }
            case ArrayWriteBatch.DELETE -> {
                var key = writes.key(index);
                var inTree = hints == null ? TreeSearch.UNKNOWN : hints.of(index, tree, runViews);
                var bulk = applier.bulkRun(state);
                if (bulk != null && bulk.builder.find(key) >= 0) {
                    // Removed on a chain over the run's entry, which the run keeps
                    inTree = TreeSearch.FOUND;
                }
                applier.delete(state, key, inTree);
            }
            // The removal keeps its bounds until a checkpoint, and the batch's array may go back to the pool
            case ArrayWriteBatch.DELETE_RANGE -> applier.deleteRange(state, ownCopy(writes.key(index)), ownCopy(writes.value(index)));
            default -> throw new IllegalStateException("Unknown write kind " + writes.kind(index));
        }
    }

    /// {@return the paged key spaces `writes` may keep its puts of new keys of in runs ([PackedRun]), with the puts and
    /// the bytes of their keys of each, or `null` if there is none}
    ///
    /// A key space qualifies, in a store with a data file and a log, with no range removal of it in the batch, if
    /// [#bulkEligible(KeyspaceState, TreeVersion, int)] lets it, and with either:
    /// - at least [#BULK_RUN_WRITES] puts, over a key space whose latest tree holds none of its entries: a bulk commit,
    ///   which runs alone whatever else is under way;
    /// - at least [#RUN_APPEND_WRITES] puts, over a key space whose latest tree holds some of its entries, if the store
    ///   is idle: every commit given a sequence published and the requests lock free, so the commit takes the roles
    ///   without making a pipeline of writers wait for it, and the batch removes no range. Such a commit writes blind
    ///   ([BulkPlan#blind()]), as one of the pipeline does.
    ///
    /// The batch counts its puts in one pass, which only a batch of that many writes makes.
    private BulkPlan bulkPlan(ArrayWriteBatch writes) {
        var size = writes.size();
        if (pages == null || log == null || size < RUN_APPEND_WRITES) {
            return null;
        }
        // Read without the roles: a commit that arrives after it waits for this one, and one before it is published by
        // the commit as it takes the roles
        var idle = idleRuns && published.last == sequenced.last && !requests.isLocked() && !writes.removesRanges();
        if (!idle && size < BULK_RUN_WRITES) {
            return null;
        }
        var trees = tree;
        var any = false;
        for (var state : sweepOrder) {
            if (!state.resident && (trees != null && trees.root(state.id) != null ? idle : size >= BULK_RUN_WRITES)) {
                any = true;
                break;
            }
        }
        if (!any) {
            return null;
        }
        // The key spaces the batch writes, the puts to each, the bytes of their keys and whether one removes a range
        var keyspaces = new Keyspace<?, ?>[2];
        var puts = new int[2];
        var keyBytes = new long[2];
        var ranges = new boolean[2];
        var count = 0;
        var last = -1;
        for (var i = 0; i < size; i++) {
            var keyspace = writes.keyspace(i);
            if (last < 0 || keyspaces[last] != keyspace) {
                last = -1;
                for (var k = 0; k < count; k++) {
                    if (keyspaces[k] == keyspace) {
                        last = k;
                        break;
                    }
                }
                if (last < 0) {
                    if (count == keyspaces.length) {
                        keyspaces = Arrays.copyOf(keyspaces, 2 * count);
                        puts = Arrays.copyOf(puts, 2 * count);
                        keyBytes = Arrays.copyOf(keyBytes, 2 * count);
                        ranges = Arrays.copyOf(ranges, 2 * count);
                    }
                    keyspaces[count] = keyspace;
                    last = count++;
                }
            }
            var kind = writes.kind(i);
            if (kind == ArrayWriteBatch.PUT) {
                puts[last]++;
                keyBytes[last] += writes.keyLength(i);
            } else if (kind == ArrayWriteBatch.DELETE_RANGE) {
                ranges[last] = true;
            }
        }
        // By key space: two equal instances of one name are one key space
        var keyspaceStates = new KeyspaceState[count];
        for (var k = 0; k < count; k++) {
            var state = states.get(keyspaces[k].name());
            keyspaceStates[k] = state;
            for (var j = 0; j < k; j++) {
                if (keyspaceStates[j] == state) {
                    puts[j] += puts[k];
                    keyBytes[j] += keyBytes[k];
                    ranges[j] |= ranges[k];
                    keyspaceStates[k] = null;
                    break;
                }
            }
        }
        var planned = 0;
        var blind = false;
        var chosen = new KeyspaceState[count];
        var chosenPuts = new int[count];
        var chosenKeyBytes = new long[count];
        for (var k = 0; k < count; k++) {
            var state = keyspaceStates[k];
            if (state == null || ranges[k] || puts[k] < RUN_APPEND_WRITES || !bulkEligible(state, trees, puts[k])) {
                continue;
            }
            // A commit over a populated tree, the only one of fewer than BULK_RUN_WRITES puts bulkEligible lets
            var medium = trees != null && trees.root(state.id) != null;
            if (medium && !idle) {
                continue;
            }
            blind |= medium;
            chosen[planned] = state;
            chosenPuts[planned] = puts[k];
            chosenKeyBytes[planned++] = keyBytes[k];
        }
        return planned == 0 ? null : new BulkPlan(Arrays.copyOf(chosen, planned), Arrays.copyOf(chosenPuts, planned),
                Arrays.copyOf(chosenKeyBytes, planned), blind);
    }

    /// {@return whether a commit of `puts` puts to `state` may keep those of new keys in a run, `trees` being the latest
    /// trees}
    ///
    /// The key space is paged, no range removal is stamped after `trees` (a reader of a run applies the range removals
    /// since its tree to the run's entries, which only removals newer than the run may do), a commit of fewer than
    /// [#BULK_RUN_WRITES] puts finds entries of the key space in `trees` ([#RUN_APPEND_WRITES]), and either:
    /// - it has no run in memory: the commit makes one, counted if `trees` hold none of the key space's entries, or
    ///   uncounted, counted against the key space's tree in `trees`, if no checkpoint's cut waits for its trees to
    ///   publish, so that tree stays the latest until the next cut closes the run;
    /// - or its run is one commits made that no checkpoint's cut closed, which the commit appends to: a counted run
    ///   while `trees` still hold none of the key space's entries, as a run made while a cut waited is not closed by it
    ///   and its trees may hold some; an uncounted one while the key space's tree in `trees` is the one it is counted
    ///   against.
    ///
    /// A commit over a populated tree also needs the run to hold its puts within [#MEDIUM_RUN_ENTRIES] entries, and no
    /// reader to have ordered the run's keys ([PackedRun#ordered()]), as every view a scan reads after it would be
    /// ordered again.
    ///
    /// No chain of a key a counted run's trees lack is then dropped before a newer tree holds its key: a key of the key
    /// space with no chain and no entry in the run, once every commit before the commit has published, is one no tree
    /// and no commit holds. No chain of a key an uncounted run's tree lacks is dropped before a newer tree holds it, and
    /// none is newer: the key's state is the tree's, which the run's count looks up.
    private boolean bulkEligible(KeyspaceState state, TreeVersion trees, int puts) {
        if (state.resident) {
            return false;
        }
        var root = trees == null ? null : trees.root(state.id);
        if (root == null && puts < BULK_RUN_WRITES) {
            return false;
        }
        var run = state.run;
        var medium = root != null;
        if (run == null) {
            if (medium && (outstandingCut != null || puts > MEDIUM_RUN_ENTRIES)) {
                return false;
            }
        } else {
            if (!run.appended() || !run.appendable() || (run.counted() ? root != null : root != run.base())) {
                return false;
            }
            if (medium && (run.ordered() || (long) run.size() + puts > MEDIUM_RUN_ENTRIES)) {
                return false;
            }
        }
        var treeBound = trees == null ? -1 : Reads.boundOf(trees.sequence);
        for (var removal : state.removals) {
            if (removal.stamp() > treeBound) {
                return false;
            }
        }
        return true;
    }

    /// The paged key spaces a batch may keep its puts of new keys of in runs.
    ///
    /// @param states the key spaces
    /// @param puts the puts of the batch to each
    /// @param keyBytes the bytes of the keys of those puts
    /// @param blind whether the commit writes blind, as a commit of the pipeline does: its writes the runs do not take,
    ///              and those of puts whose plan no longer qualifies once it holds the roles, look up no key in the trees,
    ///              and the checkpoint that takes them settles what they do to the count ([BlindWrites])
    record BulkPlan(KeyspaceState[] states, int[] puts, long[] keyBytes, boolean blind) {
        /// {@return whether the batch may keep its puts of new keys of `state` in a run}
        boolean covers(KeyspaceState state) {
            for (var planned : states) {
                if (planned == state) {
                    return true;
                }
            }
            return false;
        }
    }

    /// The run a bulk commit builds of its puts of new keys of one key space, or appends them to.
    private static final class BulkRun {
        private final KeyspaceState state;
        private final PackedRun.Builder builder;
        // The puts of the batch to the key space, the most the commit adds to the run
        private final int planned;
        // The entries the commit's record of values that may leave the heap lists, made at the first, or null
        private SpillQueue.RunValues listed;

        /// Creates the run of the puts of new keys of `state`, appended to `after`, the key space's run, or a new run if
        /// `null`, counted against `base`, the key space's latest tree, or counted by the commits if `null`.
        private BulkRun(KeyspaceState state, int planned, long keyBytes, PackedRun after, TreeRoot base) {
            this.state = state;
            this.builder = after == null ? PackedRun.Builder.forCommit(planned, keyBytes, base, state.keptCorrection())
                    : PackedRun.Builder.appending(after, planned, keyBytes);
            this.planned = planned;
        }
    }

    /// Commits `writes` through the pipeline: prepared here, given a sequence in the order commits arrive, applied
    /// here once the commits before it that write the same keys have, and published in the order of the sequences.
    ///
    /// No lock is held at any point: commits on different keys apply at once, and a commit waits only for the
    /// commits before it on its own keys, then for its turn to become visible.
    ///
    /// @param outcome receives the writes as applied, or `null`
    private Commit commitPipelined(ArrayWriteBatch writes, PageRef[] units, Applier[] outcome) {
        var size = writes.size();
        var chains = new Chain[size];
        var keyspaceStates = new KeyspaceState[size];
        // Only a batch that puts to a resident key space has values to decode
        var decoded = writes.residentPuts() > 0 ? new Object[size] : null;
        // Before the trees and the lookups, so that a run's view published after them is never taken as seen
        var views = runViews;
        var trees = pages == null ? null : tree;
        var found = trees == null ? null : new byte[size];
        var keys = new MemorySegment[size];
        // A decoder that throws stops the batch before it has a sequence, with the chains of the writes before it open
        if (size < BLOCK_OPENS) {
            for (var i = 0; i < size; i++) {
                openWrite(writes, i, chains, keyspaceStates, keys, found, decoded);
            }
        } else {
            var lookups = new ChainIndex.Lookups(size <= TOUCHED_HEADS);
            var skipped = 0;
            var skipping = 1;
            for (var from = 0; from < size; from += ChainIndex.Lookups.BLOCK) {
                var to = Math.min(size, from + ChainIndex.Lookups.BLOCK);
                if (skipped > 0) {
                    skipped--;
                    openWrites(writes, from, to, chains, keyspaceStates, keys, found, decoded);
                } else if (openBlock(writes, from, to, lookups, chains, keyspaceStates, keys, found, decoded) == 0) {
                    skipped = skipping;
                    skipping = Math.min(skipping * 2, SKIPPED_BLOCKS);
                } else {
                    skipping = 1;
                }
            }
        }
        var hints = found == null ? null : new Hints(trees, views, found);
        var pending = new PendingCommit(writes, chains, keyspaceStates, keys, decoded, units, hints);
        if (arrivalTail.commit == arrivalCursor.commit && !sequencingWanted.held() && sequencing.tryAcquireBriefly()) {
            // No commit arrived before this one: it takes its sequence without the queue, and lets the role go with
            // a release store, looking for no arrival: one that finds the role held briefly sequences itself
            try {
                sequence(pending);
            } finally {
                sequencing.releaseLazily();
            }
        } else {
            arrive(pending);
        }
        awaitSequenced(pending);
        if (pending.failure != null) {
            throw rethrow(pending.failure);
        }
        var hook = sequencedHookForTests;
        if (hook != null) {
            hook.accept(pending.sequence);
        }
        apply(pending);
        awaitPublished(pending);
        // Forgotten here rather than by the publisher, whose cache would have to fetch each chain's line
        for (var chain : pending.chains) {
            if (chain != null) {
                chain.forget(pending);
            }
        }
        pending.predecessors = null;
        // Slices of the batch's array, which the finish gives back to the pool
        pending.keys = null;
        if (outcome != null) {
            outcome[0] = pending.applier;
        }
        if (pending.failure != null) {
            throw rethrow(pending.failure);
        }
        // The versions reference the batch's array, if any does, which the batch no longer writes once finished; a
        // commit that failed published none of them, so the finish is due only here, before anything after
        // publication can throw
        writes.finish();
        pruneWritten(pending.applier.touched);
        var commit = ticket(pending.sequence);
        if (size >= FORGET_AFTER_WRITES) {
            forgetPublished();
        }
        return commit;
    }

    /// Lets go of the last commit of the pipeline, on the thread of a large commit that published and pruned its chains,
    /// so that its batch, chains and writes as applied go with the next collection instead of the next commit or tick.
    ///
    /// The commit has published: a failure of a pass of the publisher this thread runs for later commits is theirs, and
    /// their threads, which the pass wakes, meet it; it never fails this commit.
    private void forgetPublished() {
        try {
            forgetLastCommits();
        } catch (RuntimeException _) {
            // The commits of the pass are woken, and their threads publish them or fail with it
        }
    }

    /// Prepares write `index` of a commit of the pipeline before the commit is given a sequence: opens the chain of
    /// its key, records its key space, and decodes the value it puts to a resident key space.
    ///
    /// The commit writes blind: a write of a paged key space whose key memory holds no version does not look the key
    /// up, and the checkpoint that takes it settles what it does to the count ([BlindWrites]). With a tree larger than
    /// the page cache the lookup would read the file, and every later commit on the key would wait for the read.
    ///
    /// Opening the chains here grows the ordered map of the key space, which a new key costs a walk down, outside the
    /// lock; commits that run at once insert their keys at once.
    ///
    /// @param chains receives the chain of the write's key
    /// @param keyspaceStates receives the key space of the write
    /// @param keys receives the key of the write, which the commit reads from then on
    /// @param found receives, for a write of a paged key space, that it is blind; `null` if the store has no trees
    /// @param decoded receives the decoded value of a put to a resident key space; `null` if the batch has none
    private void openWrite(ArrayWriteBatch writes, int index, Chain[] chains, KeyspaceState[] keyspaceStates,
                           MemorySegment[] keys, byte[] found, Object[] decoded) {
        var state = stateOf(writes, index, keyspaceStates);
        var key = writes.key(index);
        keyspaceStates[index] = state;
        keys[index] = key;
        chains[index] = state.open(key);
        prepareValue(writes, index, state, found, decoded);
    }

    /// Prepares writes `from` to `to`, excluded, of a commit of the pipeline one at a time, as [#openWrite] does.
    private void openWrites(ArrayWriteBatch writes, int from, int to, Chain[] chains, KeyspaceState[] keyspaceStates,
                            MemorySegment[] keys, byte[] found, Object[] decoded) {
        for (var i = from; i < to; i++) {
            openWrite(writes, i, chains, keyspaceStates, keys, found, decoded);
        }
    }

    /// Prepares writes `from` to `to`, excluded, of a commit of the pipeline, as [#openWrite] prepares each: looks up
    /// the chains of their keys together, in `lookups`, then opens them and decodes the values in the order of the
    /// writes, so a decoder that throws leaves open the chains of the writes before its own, and a key the block
    /// writes twice gets one chain.
    ///
    /// @return the writes whose key the lookups found a chain of
    private int openBlock(ArrayWriteBatch writes, int from, int to, ChainIndex.Lookups lookups, Chain[] chains,
                          KeyspaceState[] keyspaceStates, MemorySegment[] keys, byte[] found, Object[] decoded) {
        lookups.clear();
        for (var i = from; i < to; i++) {
            lookUpWrite(writes, i, lookups, keyspaceStates, keys);
        }
        lookups.run();
        var hits = 0;
        for (var i = from; i < to; i++) {
            var lookedUp = lookups.found(i - from);
            if (lookedUp != null) {
                hits++;
            }
            openLookedUp(writes, i, lookedUp, lookups.hash(i - from), chains, keyspaceStates, keys, found, decoded);
        }
        return hits;
    }

    /// Adds to `lookups` the lookup of the chain of the key of write `index`, recording its key space and its key.
    private void lookUpWrite(ArrayWriteBatch writes, int index, ChainIndex.Lookups lookups, KeyspaceState[] keyspaceStates,
                             MemorySegment[] keys) {
        var state = stateOf(writes, index, keyspaceStates);
        var key = writes.key(index);
        keyspaceStates[index] = state;
        keys[index] = key;
        state.lookUp(lookups, key, Segments.hash(key));
    }

    /// Opens the chain of the key of write `index` from what its lookup found, and decodes the value it puts to a
    /// resident key space.
    ///
    /// @param lookedUp the chain the lookup of the key found, or `null`
    /// @param hash the hash of the key
    private void openLookedUp(ArrayWriteBatch writes, int index, Chain lookedUp, int hash, Chain[] chains,
                              KeyspaceState[] keyspaceStates, MemorySegment[] keys, byte[] found, Object[] decoded) {
        var state = keyspaceStates[index];
        chains[index] = state.open(keys[index], hash, lookedUp);
        prepareValue(writes, index, state, found, decoded);
    }

    /// {@return the state of the key space of write `index`, that of the write before when both name the same
    /// instance, as the writes of a batch mostly do}
    private KeyspaceState stateOf(ArrayWriteBatch writes, int index, KeyspaceState[] keyspaceStates) {
        var keyspace = writes.keyspace(index);
        return index > 0 && writes.keyspace(index - 1) == keyspace ? keyspaceStates[index - 1] : states.get(keyspace.name());
    }

    /// Decodes the value write `index` puts to a resident key space, or records that a write of a paged one is blind.
    private void prepareValue(ArrayWriteBatch writes, int index, KeyspaceState state, byte[] found, Object[] decoded) {
        if (state.resident) {
            if (decoded != null && writes.kind(index) == ArrayWriteBatch.PUT) {
                decoded[index] = residentValue(state, writes, index);
            }
        } else if (found != null) {
            found[index] = TreeSearch.BLIND;
        }
    }

    /// Waits until `pending` has a sequence, giving the arrived commits their sequences whenever no other thread does.
    ///
    /// A thread lets a role go with a release store, which does not wait for the reads after it: it may miss a commit
    /// that arrived as it let go, whose own thread then takes the role here.
    private void awaitSequenced(PendingCommit pending) {
        // One try: a thread that holds the role, or leaves it with a volatile store, sees the commit after
        drainArrivals();
        // The wait gives up, so this thread helps, while the role is free or held by a commit sequencing itself; a
        // park that ends early (a spurious wake-up, or the guard's timeout) helps again too
        while (pending.state < PendingCommit.SEQUENCED
                && !pending.await(PendingCommit.SEQUENCED, sequencing, sequencingWanted)) {
            if (sequencing.heldBriefly()) {
                Thread.onSpinWait();
            }
            drainArrivals();
        }
    }

    /// Waits until `pending` is published, publishing the applied commits whenever no other thread does.
    private void awaitPublished(PendingCommit pending) {
        // One try, after the volatile store of APPLIED: a thread that holds the role, or leaves it with a volatile
        // store, sees the commit after
        publishApplied();
        // The wait helps every few spins while the role is free: a commit is then published by the first thread that
        // notices it applied, not by the next pass of a holder
        pending.awaitHelping(PendingCommit.DONE, publishing, publishingWanted, publishHelper);
    }

    /// Adds `pending` to the commits waiting for a sequence.
    ///
    /// Between the swap and the link, the sequencer cannot reach the commit, and stops before it; the commit's own
    /// thread then takes the role and sequences it, since it announces a park with a full fence and parks only while
    /// another thread holds the role, which re-reads the link after letting the role go.
    private void arrive(PendingCommit pending) {
        arrivalTail.getAndSet(pending).linkArrival(pending);
    }

    /// {@return whether a commit is linked after the last one the sequencer took off the arrival list}
    private boolean arrivalLinked() {
        return arrivalCursor.commit.arrival != null;
    }

    /// Gives a sequence to every arrived commit, in the order they arrived, unless another thread or an exclusive
    /// operation holds the role.
    private void drainArrivals() {
        while (arrivalLinked() && !sequencingWanted.held() && sequencing.tryAcquire()) {
            PendingCommit first = null;
            PendingCommit last = null;
            var cursor = arrivalCursor.commit;
            try {
                PendingCommit pending;
                while ((pending = cursor.arrival) != null) {
                    cursor.unlinkArrival();
                    cursor = pending;
                    if (sequence(pending)) {
                        // A list of this thread's own, which outlives the role
                        if (last == null) {
                            first = pending;
                        } else {
                            last.sequencedNext = pending;
                        }
                        last = pending;
                    }
                }
            } finally {
                arrivalCursor.setLazily(cursor);
                sequencing.releaseLazily();
                // One fence after every move of the pass and the release: each committing thread that parks is seen
                // parking, and the queue is read again after the role went
                VarHandle.fullFence();
                for (var commit = first; commit != null; ) {
                    var next = commit.sequencedNext;
                    commit.sequencedNext = null;
                    commit.wake();
                    commit = next;
                }
            }
        }
    }

    /// Gives `pending` the next sequence and, for each of its keys, the commit given a write of it just before.
    ///
    /// @return whether it did, with a release store the caller follows by a full fence and [PendingCommit#wake()];
    ///         `false` if the commit failed instead, which woke its thread
    private boolean sequence(PendingCommit pending) {
        if (closed) {
            pending.fail(new IllegalStateException("The store is closed"));
            return false;
        }
        var stopped = broken;
        if (stopped != null) {
            pending.fail(stopped);
            return false;
        }
        try {
            checkHealthy();
        } catch (RuntimeException failure) {
            pending.fail(failure);
            return false;
        }
        var sequence = sequenced.next;
        var predecessors = new PendingCommit[pending.chains.length];
        for (var i = 0; i < predecessors.length; i++) {
            predecessors[i] = claimWrite(pending, i, sequence);
        }
        pending.predecessors = predecessors;
        pending.sequence = sequence;
        sequenced.next = sequence + 1;
        sequenced.last.follow(pending);
        sequenced.last = pending;
        pending.advanceLazily(PendingCommit.SEQUENCED);
        return true;
    }

    /// Claims the chain of the key of write `index` of `pending` for its write at `sequence`, holding the sequencing
    /// role; a chain dropped since the commit opened it gives way to a new one, which the commit then writes.
    ///
    /// @return the commit of the pipeline given a write of the key before, which applies its write first, or `null`
    private static PendingCommit claimWrite(PendingCommit pending, int index, long sequence) {
        var chain = pending.chains[index];
        if (chain == null) {
            return null;
        }
        while (true) {
            var previous = chain.claim(pending, sequence);
            if (previous != Chain.DROPPED_WRITER) {
                return previous instanceof PendingCommit commit && commit != pending ? commit : null;
            }
            // Dropped since the commit opened it: the key gets a chain of its own
            chain = pending.states[index].open(pending.keys[index]);
            pending.chains[index] = chain;
        }
    }

    /// Applies the writes of `pending` to their chains, each once the commit before it on the same key has.
    ///
    /// A write whose tree cannot be read takes back the commit's writes: it publishes empty, so the commits after it
    /// go on, and its committing thread throws the failure.
    private void apply(PendingCommit pending) {
        var writes = pending.writes;
        var applier = new Applier(pending.sequence, log == null ? null : FrameBody.forCommit(writes, pending.units, pool), writes.size(), false,
                writes.sharesChunk(), spillRoom(writes));
        try {
            var size = writes.size();
            for (var i = 0; i < size; i++) {
                applyWrite(pending, applier, i);
            }
            applier.finishFrame();
        } catch (Throwable failure) {
            applier.rollback();
            pending.failure = failure;
        }
        pending.applier = applier;
        // Read by the publisher on the commit's own line, so it reads the applier only when there is work in it
        pending.light = pending.failure == null && applier.light();
        pending.advanceApplied();
    }

    /// Applies write `index` of `pending` to its chain once the commit before it on the same key has.
    private void applyWrite(PendingCommit pending, Applier applier, int index) {
        var predecessor = pending.predecessors[index];
        if (predecessor != null) {
            predecessor.awaitApplied();
        }
        var writes = pending.writes;
        var inTree = pending.hints == null ? TreeSearch.UNKNOWN : pending.hints.of(index, tree, runViews);
        var key = pending.keys[index];
        if (writes.kind(index) == ArrayWriteBatch.PUT) {
            applier.put(pending.states[index], pending.chains[index], key, writes.value(index), writes.ownValue(index),
                    writes.borrowed(index), writes.home(index), writes.homeArray(index), writes.homeOffset(index),
                    pending.decoded == null ? null : pending.decoded[index], inTree, pending.units == null ? null : pending.units[index]);
        } else {
            applier.delete(pending.states[index], pending.chains[index], key, inTree);
        }
    }

    /// Publishes the applied commits after the last published one, in order, unless another thread holds the role.
    private void publishApplied() {
        while (true) {
            var next = published.last.next;
            if (next == null || next.state != PendingCommit.APPLIED || publishingWanted.held() || !publishing.tryAcquire()) {
                return;
            }
            PendingCommit first = null;
            try {
                first = publishInOrder();
            } finally {
                publishing.releaseLazily();
                // One fence after every move of the pass and the release: each committing thread that parks is seen
                // parking, and the next commit is read again after the role went
                VarHandle.fullFence();
                wakePublished(first);
            }
        }
    }

    /// Wakes the committing threads parked for the commits of a pass of the publisher, after a full fence.
    private static void wakePublished(PendingCommit first) {
        for (var commit = first; commit != null; ) {
            var next = commit.publishedNext;
            commit.publishedNext = null;
            commit.wake();
            commit = next;
        }
    }

    /// Publishes, holding the publishing role, every applied commit after the last published one, up to the first
    /// that has not applied, then maintains the store for their writes when [#maintenanceDue()].
    ///
    /// Once the log fails, no commit publishes: each fails with the log's failure, its versions above the latest
    /// sequence, where no read sees them, and its frame's pooled chunks back in the pool. Each commit moves to
    /// [PendingCommit#DONE] right after the latest sequence covers it, with release stores; the caller wakes the parked
    /// ones after a full fence.
    ///
    /// @return the first of the commits it published, linked through [PendingCommit#publishedNext], or `null`
    private PendingCommit publishInOrder() {
        // The pass ends at the last applied commit found now: a commit that applies later waits for the next pass,
        // since its frame is not in this pass's batch
        PendingCommit end = null;
        var commit = published.last.next;
        while (commit != null && commit.state == PendingCommit.APPLIED) {
            end = commit;
            commit = commit.next;
        }
        if (end == null) {
            return null;
        }
        var wrote = false;
        PendingCommit first = null;
        PendingCommit last = null;
        // The frames of the pass go to the log in one batch, before the latest sequence covers any of its commits
        var logged = log != null && broken == null && queueFrames(end);
        PendingCommit next;
        do {
            next = published.last.next;
            if (broken == null) {
                if (next.failure != null) {
                    LATEST.setRelease(published, next.sequence);
                } else {
                    // A light commit is published from its own line: the applier is not read
                    if (next.light) {
                        LATEST.setRelease(published, next.sequence);
                    } else {
                        next.applier.publishQueued(logged);
                    }
                    wrote = true;
                }
            }
            if (broken != null && next.failure == null) {
                // Applied after the log stopped, or refused with this pass: the log never takes its frame
                if (!logged && !next.light) {
                    next.applier.discardFrame();
                }
                next.failure = broken;
            }
            var previous = published.last;
            LAST_PUBLISHED.setRelease(published, next);
            previous.unlink();
            next.advanceLazily(PendingCommit.DONE);
            if (last == null) {
                first = next;
            } else {
                last.publishedNext = next;
            }
            last = next;
        } while (next != end);
        if (wrote && maintenanceDue()) {
            // The committing threads prune the chains their commits wrote; maintain fences before it scans
            maintain(List.of());
        }
        return first;
    }

    /// Queues in the log, in one batch, the frames of the commits after the last published one, up to `end`, all
    /// applied: the commits [#publishInOrder()] then publishes.
    ///
    /// A commit whose writes were taken back gets an empty frame, which keeps the sequences of the log consecutive. If
    /// the log has stopped, no frame is queued, the commits with writes take them back, and the store stops
    /// publishing.
    ///
    /// @return whether the frames are queued
    private boolean queueFrames(PendingCommit end) {
        var batch = passFrames;
        var commit = published.last;
        do {
            commit = commit.next;
            if (commit.failure != null) {
                // Its thread throws the failure rather than waiting for the frame
                batch.add(FrameBody.COMMIT, commit.sequence, new FrameBody(), 0, 0, 0, false);
            } else {
                var frames = batch.size();
                commit.applier.queueFrame(batch);
                if (batch.size() > frames) {
                    batch.committedBy(commit.owner);
                }
            }
        } while (commit != end);
        try {
            log.appendAll(batch);
            return true;
        } catch (RuntimeException failure) {
            broken = failure;
            // Newest first, so each rollback finds its own versions at the head of their chains
            var applied = new ArrayList<PendingCommit>();
            commit = published.last;
            do {
                commit = commit.next;
                applied.add(commit);
            } while (commit != end);
            for (var i = applied.size() - 1; i >= 0; i--) {
                if (applied.get(i).failure == null) {
                    applied.get(i).applier.rollback();
                }
            }
            return false;
        }
    }

    /// {@return whether the publisher maintains the store after this pass}: every [#MAINTAIN_EVERY] passes, or at
    /// once while a range removal waits to be applied, the sweep has work, or older trees wait to be released.
    private boolean maintenanceDue() {
        // A checkpoint published since the last one leaves older trees, whose pages the next checkpoints reuse once
        // no reader needs them
        var trees = tree;
        var due = ++passesSinceMaintenance >= MAINTAIN_EVERY || sweepPending || sweepWanted.held()
                || (trees != null && trees.older != null);
        if (!due) {
            for (var i = 0; i < sweepOrder.size() && !due; i++) {
                due = sweepOrder.get(i).removals.length != 0;
            }
        }
        if (due) {
            passesSinceMaintenance = 0;
        }
        return due;
    }

    /// Starts an operation that runs alone: no commit is given a sequence until [#exitExclusive()], and every commit
    /// given one has published.
    private void enterExclusive() {
        lockRequests();
        sequencingWanted.raise();
        acquire(sequencing);
        publishingWanted.raise();
        acquire(publishing);
        // The commits leave the publishing role to this thread, which publishes them as they apply
        for (var spin = 0; published.last != sequenced.last; spin++) {
            var first = publishInOrder();
            VarHandle.fullFence();
            wakePublished(first);
            if (published.last != sequenced.last) {
                pause(spin);
            }
        }
        exclusiveOwner = Thread.currentThread();
    }

    /// Ends an operation [#enterExclusive()] started, and gives sequences to the commits that arrived meanwhile.
    private void exitExclusive() {
        exclusiveOwner = null;
        publishingWanted.release();
        publishing.release();
        sequencingWanted.release();
        sequencing.release();
        requests.unlock();
        // Volatile stores before: a commit that arrived and found the roles wanted relies on this thread to see it
        drainArrivals();
    }

    /// Takes the publishing role, for work on the published state that applies may run beside: the cut of a
    /// checkpoint, the publication of its trees and the pruning after it.
    private void enterPublishing() {
        // A checkpoint goes before the transactions that keep taking the lock one after another
        checkpointWaiting.raise();
        try {
            requests.lock();
        } finally {
            checkpointWaiting.release();
        }
        publishingWanted.raise();
        acquire(publishing);
    }

    /// Lets the publishing role go, and publishes what applied meanwhile.
    private void exitPublishing() {
        publishingWanted.release();
        publishing.release();
        requests.unlock();
        publishApplied();
    }

    private static void acquire(Padded.Role role) {
        for (var spin = 0; !role.tryAcquire(); spin++) {
            pause(spin);
        }
    }

    /// Takes the requests lock for an exclusive operation, spinning for it first: the operation before usually lets it
    /// go within microseconds, and a parked waiter would cost every release a wake-up.
    private void lockRequests() {
        var virtual = Thread.currentThread().isVirtual();
        var spins = virtual ? 32 : 1_024;
        var yields = spins + (virtual ? 8 : 1_024);
        for (var spin = 0; spin < yields; spin++) {
            if (!checkpointWaiting.held() && requests.tryLock()) {
                return;
            }
            if (spin < spins) {
                Thread.onSpinWait();
            } else {
                Thread.yield();
            }
        }
        requests.lock();
    }

    /// Waits a while for a role whose holder lets it go soon: the commits leave a wanted role to the waiting thread.
    ///
    /// A thread whose interrupt status is set yields instead of parking, as a park would return at once: a virtual
    /// thread spinning through its parks would keep its carrier from the commits it waits for.
    private static void pause(int spin) {
        if (spin < 256) {
            Thread.onSpinWait();
        } else if (spin < 1_024 || Thread.currentThread().isInterrupted()) {
            Thread.yield();
        } else {
            LockSupport.parkNanos(100_000);
        }
    }

    /// {@return `failure`, to throw, after throwing it if it is an error}
    private static RuntimeException rethrow(Throwable failure) {
        if (failure instanceof Error error) {
            throw error;
        }
        return (RuntimeException) failure;
    }

    /// Writes to the file of large values, before the commit is given a sequence, each value `writes` puts that is
    /// at least its key space's threshold.
    ///
    /// The commit's frame then records where each unit is instead of the value, which no checkpoint copies again: a
    /// large value reaches the device once, where the log and a checkpoint would write it twice.
    ///
    /// @return the unit of each write, `null` for one without; or `null` if no write has one
    private PageRef[] writeUnits(ArrayWriteBatch writes) {
        if (blobs == null || writes.largestValueBytes() < minLargeValues) {
            return null;
        }
        PageRef[] units = null;
        try {
            for (var i = 0; i < writes.size(); i++) {
                if (writes.kind(i) != ArrayWriteBatch.PUT) {
                    continue;
                }
                var length = writes.valueBytes(i);
                if (length < states.get(writes.keyspace(i).name()).largeValues) {
                    continue;
                }
                if (units == null) {
                    units = new PageRef[writes.size()];
                }
                // Straight from the caller's array for a value the batch borrowed, which nothing reads after the commit
                units[i] = blobs.write(writes.valueArray(i), writes.valueArrayOffset(i), (int) length);
            }
            return units;
        } catch (RuntimeException | Error throwable) {
            if (units != null) {
                for (var unit : units) {
                    if (unit != null) {
                        blobs.release(unit);
                    }
                }
            }
            throw throwable;
        }
    }

    /// {@return a read-only copy of `segment` on an array of its own, or `null` if it is `null`}
    private static MemorySegment ownCopy(MemorySegment segment) {
        return segment == null ? null : MemorySegment.ofArray(Segments.toBytes(segment)).asReadOnly();
    }

    /// {@return which values `writes` keeps may leave the heap for the log, as the room of the record that lists them:
    /// the batch's writes if those on arrays a commit allocates, not a slab's chunks, may, with a value long enough to
    /// make their move pay ([SpillQueue#PAYING_VALUE_MIN]) or the queue over its budget, besides those of paged key
    /// spaces on arrays of their own; `-1 - n` if only the `n` values of paged key spaces on arrays of their own may; 0
    /// for none}
    ///
    /// The room of a record of values on arrays of their own counts only those values, as no other write of the batch
    /// lists: a batch of thousands of writes on a slab's chunk beside one such value allocates a record of one slot,
    /// not of a slot per write.
    ///
    /// Only such a commit allocates a record of its values: for a value on an array of its own, at least half a
    /// chunk, whatever the key space's samples say, and for one on an array the commit allocates only in a key space
    /// whose samples let its values leave ([ValueSlab.Overwrites#spills()]). So a commit of small values allocates
    /// nothing while the queue is within its budget, nor does one of a key space that removes or replaces what it
    /// writes before a checkpoint, and the values of a batch on a slab's chunk stay there even beside one on an array
    /// of its own.
    private int spillRoom(ArrayWriteBatch writes) {
        var queue = spills;
        if (queue == null) {
            return 0;
        }
        if (writes.homesAllocated() && (writes.largestValueBytes() >= SpillQueue.PAYING_VALUE_MIN || queue.over())) {
            return Math.max(1, writes.size());
        }
        return writes.ownsPagedValues() ? -1 - writes.pagedOwns() : 0;
    }

    /// {@return the decoded value of a put of `value` to the resident key space `state`: `decoded` if the put has it or
    /// the key space is of byte arrays, whose versions the applier gives an array of the store's in place of any
    /// decoded value, and `value` decoded otherwise}
    private static Object residentValue(KeyspaceState state, Object decoded, MemorySegment value) {
        return decoded != null || state.keyspace.values() == BuiltinCodecs.BYTES_VALUE
                ? decoded
                : state.keyspace.values().decode(value);
    }

    /// {@return the decoded value of write `index` of `writes`, a put to the resident key space `state`, as
    /// [#residentValue(KeyspaceState, Object, MemorySegment)] gives it, reading the encoded value only to decode it}
    private static Object residentValue(KeyspaceState state, ArrayWriteBatch writes, int index) {
        var decoded = writes.decodedValue(index);
        return decoded != null || state.keyspace.values() == BuiltinCodecs.BYTES_VALUE
                ? decoded
                : state.keyspace.values().decode(writes.value(index));
    }

    @Override
    public Commit update(Consumer<Transaction> transaction) {
        Objects.requireNonNull(transaction, "transaction");
        ensureOpen();
        checkNotInTransaction();
        if (checkpointer != null) {
            checkpointer.throttle();
        }
        Commit commit;
        enterExclusive();
        try {
            ensureOpen();
            checkHealthy();
            var applier = new Applier(sequenced.next, log != null);
            var view = new LiveTransaction(this, applier);
            try {
                transaction.accept(view);
            } catch (RuntimeException | Error throwable) {
                applier.rollback();
                throw throwable;
            } finally {
                view.invalidate();
            }
            var sequence = applier.publish();
            sequenced.next++;
            commit = ticket(sequence);
        } finally {
            exitExclusive();
        }
        afterCommit();
        return commit;
    }

    /// Finishes a commit's maintenance after it published, and starts a checkpoint if one is due.
    ///
    /// A commit takes out of the ordered maps as many dropped chains as a commit drops, not those of a checkpoint,
    /// which the checkpoint takes out itself: a commit never pays for a whole checkpoint's.
    private void afterCommit() {
        for (var state : sweepOrder) {
            state.removeDropped(COMMIT_REMOVALS);
            state.unlinkDropped();
        }
        if (checkpointer != null) {
            checkpointer.maybeStart();
        }
    }

    private Commit ticket(long sequence) {
        return log == null ? new CompletedCommit(sequence) : new LogCommit(sequence, log);
    }

    private void checkHealthy() {
        if (log != null) {
            log.checkHealthy();
        }
    }

    private void checkNotInTransaction() {
        if (exclusiveOwner == Thread.currentThread()) {
            throw new IllegalStateException("A transaction cannot commit or start another transaction");
        }
    }

    @Override
    public void awaitDurable() throws InterruptedException {
        ensureOpen();
        if (log != null) {
            log.awaitDurable(latest());
        }
    }

    @Override
    public Snapshot snapshot() {
        ensureOpen();
        return new LiveSnapshot(this, readers.register());
    }

    @Override
    public void checkpoint() {
        ensureOpen();
        if (checkpointer != null) {
            // It forces the files on this thread: an interrupt would close their channels under the store's own threads
            var interrupted = Thread.interrupted();
            try {
                checkpointer.run(false);
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    @Override
    public void close() {
        close(true);
    }

    /// Closes the store as a process that stopped once its commits were durable would leave it: without a final
    /// checkpoint, so the next open replays the log. For tests of recovery.
    void closeWithoutCheckpoint() {
        close(false);
    }

    /// {@return the chunks the values of the fastest commits of a store with pages share}
    ValueSlab valueSlab() {
        return valueSlab;
    }

    /// {@return the log, or `null` for a store in memory; for tests}
    LogWriter logForTests() {
        return log;
    }

    /// {@return the file of large values, or `null` for a store in memory; for tests}
    BlobFile blobsForTests() {
        return blobs;
    }

    /// {@return the bytes the page cache holds, 0 for a store in memory; for tests of what it lets go of}
    long pageCacheBytesForTests() {
        return pages == null ? 0 : pages.cache().size();
    }

    /// Drops every unit the page cache holds, so the next reads go to the file. For tests of reads that miss it.
    void clearPageCacheForTests() {
        if (pages != null) {
            pages.cache().clearForTests();
        }
    }

    private void close(boolean checkpoint) {
        // Before the roles: a commit waiting for the creator of a chain to list it may hold the sequencing role
        for (var state : states.values()) {
            state.closing = true;
        }
        enterExclusive();
        try {
            if (closed) {
                return;
            }
            closed = true;
        } finally {
            exitExclusive();
        }
        // Before the files close: a loader reads them, and needs no role, so none waits for this thread
        for (var state : states.values()) {
            var loader = state.loading;
            if (loader != null) {
                loader.stop();
            }
        }
        // The final checkpoint forces the files on this thread: an interrupt would close their channels under it
        var interrupted = Thread.interrupted();
        try {
            if (checkpointer != null) {
                checkpointer.beginClose();
            }
            if (log != null) {
                log.close();
            }
            if (checkpoint && checkpointer != null) {
                checkpointer.run(true);
            }
        } finally {
            if (checkpointer != null) {
                checkpointer.close();
            }
            if (spills != null) {
                // No read follows: the channels of the segments values moved to close with the store
                spills.close();
            }
            // Waits for the counts of range removals running on their own threads, which read the files; one that
            // starts after finds the store closed. The final checkpoint counted those it needed itself
            var gate = rangeCountGate.writeLock();
            gate.lock();
            try {
                HeapPool.leave(this);
                for (var resource : resources) {
                    try {
                        resource.close();
                    } catch (Exception exception) {
                        // Everything is durable by now: a file, lock or pool that fails to close loses nothing
                    }
                }
            } finally {
                gate.unlock();
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /// Makes `executor` start the counts of range removals that run on threads of their own; for tests that hold them
    /// back, or run them at a chosen point.
    void rangeCountsForTests(Executor executor) {
        this.rangeCounts = executor;
    }

    /// Counts `removal` on a thread of its own; a count that does not start is left to the first count of its key
    /// space, or the next checkpoint, that needs it.
    private void startRangeCount(PendingRanges.Removal removal) {
        try {
            rangeCounts.execute(() -> countInBackground(removal));
        } catch (Throwable _) {
            // As under a limit of threads: the removal keeps its read, and the next count that needs it counts it
        }
    }

    /// Counts `removal`, then maintains the store, whose removal and older trees the count's read held back; nothing
    /// once the store is closing.
    ///
    /// A count that fails is left pending with its read, for the next count of the key space or the next checkpoint,
    /// which count it again on their own threads and report what fails.
    private void countInBackground(PendingRanges.Removal removal) {
        var gate = rangeCountGate.readLock();
        if (!gate.tryLock()) {
            return;
        }
        try {
            if (closed) {
                return;
            }
            removal.settle();
            maintainAfterCount();
        } catch (Throwable _) {
            // Reported by the count that tries again
        } finally {
            gate.unlock();
        }
    }

    /// Maintains the store once the count of a range removal is known, unless another thread holds or wants the
    /// publishing role: the read the count held kept the removal from applying, and older trees and their pages from
    /// leaving, which a store that commits nothing more kept until its next commit.
    private void maintainAfterCount() {
        if (closed || publishingWanted.held() || !publishing.tryAcquire()) {
            return;
        }
        try {
            maintain(List.of());
        } finally {
            publishing.release();
        }
        // What applied while this thread held the role, whose committing threads may have parked for it
        publishApplied();
        for (var state : sweepOrder) {
            state.removeDropped(COMMIT_REMOVALS);
            state.unlinkDropped();
        }
    }

    /// The writes a checkpoint takes: everything up to its sequence, cut from the store holding the publishing role.
    ///
    /// @param sequence the sequence of the last commit the checkpoint holds
    /// @param logStart the first log segment a later commit may be in
    /// @param logBytes the bytes the log had queued at the cut
    /// @param base the trees the checkpoint updates, or `null`
    /// @param maxId the highest key space id
    /// @param keyspaces what changed in each key space
    /// @param superseded the units of the file of large values whose versions commits at or below the cut replaced
    ///                   before any checkpoint took them: no tree points to them, and no recovery from this checkpoint
    ///                   on replays their commits
    record Cut(long sequence, long logStart, long logBytes, long logHeap, TreeVersion base, int maxId,
               List<KeyspaceCut> keyspaces, List<PageRef> superseded) {
    }

    /// What changed in one key space since the last checkpoint.
    ///
    /// @param state the key space
    /// @param dirty the keys written
    /// @param removals the range removals as of the cut
    /// @param count the entries as of the cut, leaving out the blind writes ([BlindWrites]) and the range removals
    ///              counted later ([PendingRanges])
    /// @param number the number of the cut in the key space, which [KeyspaceState#markDirty] gave the chains of `dirty`
    record KeyspaceCut(KeyspaceState state, List<Chain> dirty, RangeRemoval[] removals, long count, long number) {
    }

    /// Cuts the writes of a checkpoint and registers a read at its sequence, which keeps the versions it needs until
    /// [ReaderTable#unregister(long)].
    ///
    /// @param logStart the first log segment a commit after the cut may be in
    /// @return the cut, or `null` if no commit was made since the last checkpoint
    Cut cutCheckpoint(LongSupplier logStart) {
        enterPublishing();
        try {
            var base = tree;
            var sequence = latest();
            if (sequence == (base == null ? 0 : base.sequence)) {
                return null;
            }
            var registered = readers.register();
            if (registered != sequence) {
                throw new IllegalStateException("The latest sequence moved while the checkpoint held the publishing role");
            }
            var bound = Reads.boundOf(sequence);
            var cuts = new ArrayList<KeyspaceCut>(states.size());
            for (var state : states.values()) {
                var number = state.dirtyNumber();
                cuts.add(new KeyspaceCut(state, state.cutDirty(), state.removals, state.known(sequence), number));
                // Every view of a run is then at or below the cut, which the checkpoint takes whole: later commits keep
                // their writes on chains until it is released
                var run = state.run;
                if (run != null) {
                    run.closeToAppends();
                }
                if (state.overwrites != null) {
                    state.overwrites.cut(bound);
                }
            }
            var superseded = new ArrayList<PageRef>();
            for (var unit : inFlight) {
                if (unit.version().stamp <= bound && unit.version().replacedAt <= sequence) {
                    superseded.add(unit.version().unit);
                }
            }
            var cut = new Cut(sequence, logStart.getAsLong(), log.appendedBytes(), log.appendedHeap(), base, maxId, cuts, superseded);
            outstandingCut = cut;
            return cut;
        } finally {
            exitPublishing();
        }
    }

    /// Gives a checkpoint that failed its keys back, so the next one writes them.
    void restoreCut(Cut cut) {
        enterPublishing();
        try {
            if (outstandingCut == cut) {
                outstandingCut = null;
            }
            for (var keyspace : cut.keyspaces()) {
                for (var chain : keyspace.dirty()) {
                    keyspace.state().markDirty(chain);
                }
            }
        } finally {
            exitPublishing();
        }
    }

    /// {@return the key spaces as a checkpoint's catalog records them, with `roots` by id}
    List<Catalog.Entry> catalog(Cut cut, TreeRoot[] roots) {
        var entries = new ArrayList<Catalog.Entry>(cut.keyspaces().size());
        for (var keyspace : cut.keyspaces()) {
            var id = keyspace.state().id;
            entries.add(new Catalog.Entry(id, keyspace.state().keyspace.name(), id < roots.length ? roots[id] : null));
        }
        return entries;
    }

    /// Publishes the trees of a checkpoint made durable: later reads use them, and the units it freed wait for the
    /// reads of the trees before it.
    ///
    /// The units of the file of large values its trees took leave the units in flight; those the commits it holds
    /// replaced before a checkpoint took them, which a reader below the commit that replaced one may still open, and
    /// those its trees no longer point to wait for the reads that started before it.
    ///
    /// @param droppedRecords the delta records the trees before held and these do not, which leave the page cache with
    ///                       the units freed
    /// @param freedExternal the units of the file of large values the trees before pointed to and these do not
    /// @param adopted the units of the file of large values these trees took
    void publish(Cut cut, long number, TreeRoot[] roots, PageRef catalog, PageRef freeList, PageRef blobFreeList,
                 List<PageRef> freed, List<PageRef> droppedRecords, List<PageRef> freedExternal, Set<PageRef> adopted) {
        enterPublishing();
        try {
            tree = new TreeVersion(number, cut.sequence(), latest(), roots, catalog, freeList, blobFreeList, tree);
            if (outstandingCut == cut) {
                outstandingCut = null;
            }
            if (spills != null) {
                spills.published(cut.sequence(), cut.logStart(), latest());
            }
            space.pend(latest(), freed, droppedRecords);
            if (blobs != null) {
                blobs.pend(latest(), freedExternal);
                blobs.pendSuperseded(latest(), cut.superseded());
                for (var unit : adopted) {
                    blobs.adopt(unit);
                }
                var bound = Reads.boundOf(cut.sequence());
                inFlight.removeIf(unit -> unit.version().stamp <= bound
                        && (adopted.contains(unit.version().unit) || unit.version().replacedAt <= cut.sequence()));
            }
        } finally {
            exitPublishing();
        }
    }

    /// Drops from memory the versions of the keys a published checkpoint wrote that every reader's tree holds, a few
    /// keys per hold of the publishing role.
    ///
    /// A resident key keeps its newest version, but loses those its writes kept for the checkpoint, which read as of
    /// its cut: left to the sweep, which visits a few chains a commit, a resident key written in a burst kept one older
    /// version until enough commits came after.
    ///
    /// It also folds the blind writes of each key space whose effect is known, as the checkpoint made every write up
    /// to its cut, and that every reader sees, so a store that commits nothing more after the checkpoint lets go of
    /// their chains, which the prune dropped from the index but the list of blind writes still held, key included.
    void pruneCut(Cut cut) {
        for (var keyspace : cut.keyspaces()) {
            var state = keyspace.state();
            var chains = keyspace.dirty().iterator();
            while (chains.hasNext()) {
                enterPublishing();
                try {
                    var scan = readers.scan();
                    var bounds = bounds(scan.active());
                    var floor = floor(scan.oldest());
                    for (var i = 0; i < PRUNE_CHUNK && chains.hasNext(); i++) {
                        var chain = chains.next();
                        // A chain dropped since the cut may have been followed by another for the same key
                        var current = chain.dropped() ? state.chain(chain.key()) : chain;
                        if (current != null) {
                            if (prune(state, current, current.head, bounds, Reads.boundOf(floor))) {
                                requestSweep();
                            }
                        }
                    }
                } finally {
                    exitPublishing();
                }
            }
            state.removeDropped();
            state.pruneListed(keyspace.number());
            // Read without the role: every blind write the cut settled was listed before the cut, holding the role,
            // so the read misses none of them; one listed since, which a count may have settled, is folded by the
            // maintenance of its own commit or a later one, so missing it here only defers its fold
            if (state.run != null || state.blind.listed() > 0) {
                enterPublishing();
                try {
                    // The latest sequence was stored with a release store: the scan must not miss a read that saw the
                    // one before
                    VarHandle.fullFence();
                    var scan = readers.scan();
                    var active = scan.active();
                    state.blind.fold(active[active.length - 1]);
                    if (state.run != null) {
                        state.dropRunViews(Reads.boundOf(active[active.length - 1]));
                        state.releaseRun(Reads.boundOf(floor(scan.oldest())));
                    }
                } finally {
                    exitPublishing();
                }
            }
        }
    }

    /// Prepares the writes of `writes`, a batch that runs alone, before its turn: opens the chain of every key the
    /// batch puts, and says how each write learns whether its key existed.
    ///
    /// An operation that runs alone counts exactly as it applies, so here its lookups run before its turn, those that
    /// reach the file on up to [#PREFETCH_THREADS] threads at once, the commit's own and virtual threads that take the
    /// lookups it has not ([ClaimedIndexes]), and what they found serves the writes as long as the trees are still the
    /// ones they read. The lookups do not register as a read: a lease per commit would hold
    /// versions back and change the readers the sweep waits for at every commit. Without one, a checkpoint may reuse a
    /// page of the trees they read once newer trees replace them; the page then fails authentication, since its nonce
    /// is not the one its parent records, and the lookup leaves its write to the writer. A lookup that succeeds read
    /// the trees as they were, and its answer is used only while they are still the latest.
    ///
    /// Opening the chains here grows the ordered map of the key space, which a new key costs a walk down, before the
    /// turn.
    ///
    /// The puts of the key spaces of `bulk` open no chain, as the commit keeps those of new keys in a run, and look
    /// nothing up while the latest tree holds none of the key space's entries. A commit whose plan writes blind
    /// ([BulkPlan#blind()]) looks no write of a paged key space up in the trees: memory, or the run, tells of a key it
    /// holds, and every other write is blind, as in the pipeline, so the commit reads no page holding the roles.
    ///
    /// @param bulk the key spaces the batch may keep its puts of new keys of in runs, or `null`
    /// @return how each write learns whether its key existed, or `null` if the store has no trees
    private Hints prefetch(ArrayWriteBatch writes, BulkPlan bulk) {
        // Before the trees and the lookups, so that a run's view published after them is never taken as seen
        var views = runViews;
        var trees = pages == null ? null : tree;
        var point = trees == null ? null : new ReadPoint(Reads.boundOf(latest()), trees, pages);
        var size = writes.size();
        var found = trees == null ? null : new byte[size];
        int[] missing = null;
        var misses = 0;
        for (var i = 0; i < size; i++) {
            if (!prefetchWrite(writes, i, point, found, bulk)) {
                continue;
            }
            if (missing == null) {
                missing = new int[16];
            } else if (misses == missing.length) {
                missing = Arrays.copyOf(missing, misses * 2);
            }
            missing[misses++] = i;
        }
        if (misses > 0) {
            var indexes = missing;
            try {
                ClaimedIndexes.run("ledger-lookup", misses, Math.min(PREFETCH_THREADS, misses) - 1,
                        index -> lookUp(writes, point, found, indexes[index]));
            } catch (RuntimeException | OutOfMemoryError _) {
                // A helper that would not start: the lookups left unknown read the trees as the writes apply
            }
        }
        return found == null ? null : new Hints(trees, views, found);
    }

    /// Opens the chain of the key of write `index` if it puts, and looks the key up in the pages of the trees of
    /// `point` the cache holds, unless its chain holds a version, recording in `found` what the lookup found.
    ///
    /// @param point the latest trees, or `null` if the store has none
    /// @param found receives what the lookup found, or `null` if the store has no trees
    /// @param bulk the key spaces whose puts open no chain, or `null`
    /// @return whether the lookup has to read the file
    private boolean prefetchWrite(ArrayWriteBatch writes, int index, ReadPoint point, byte[] found, BulkPlan bulk) {
        var kind = writes.kind(index);
        if (kind != ArrayWriteBatch.PUT && kind != ArrayWriteBatch.DELETE) {
            return false;
        }
        var state = states.get(writes.keyspace(index).name());
        var covered = kind == ArrayWriteBatch.PUT && bulk != null && bulk.covers(state);
        var blind = bulk != null && bulk.blind() && !state.resident;
        if (covered && (point == null || point.root(state) == null)) {
            // The key space of a run the commit keeps, whose latest tree holds no entry to look up: the write finds its
            // chain, or the run's entry, as it applies; blind, should the trees change before then
            if (blind && found != null) {
                found[index] = TreeSearch.BLIND;
            }
            return false;
        }
        var key = writes.key(index);
        var chain = kind == ArrayWriteBatch.PUT && !covered ? state.open(key) : state.chain(key);
        if (found == null || chain != null && chain.head != null) {
            return false;
        }
        // The run the open replayed, or bulk commits made, is part of the tree of `point` for its readers; the key's
        // chain, of a put after a bulk commit or a replay, holds its hash already. The answer serves the write as it
        // applies, after every view published since `point`, so the lookup reads the newest view; the answer is not
        // used once a newer tree holds the run or a commit published another view of it (Hints)
        var run = state.run;
        if (run != null && run.maxStamp() <= point.treeBound()) {
            run = null;
        }
        var entry = run == null ? -1 : run.find(key, chain != null ? chain.hash : Segments.hash(key));
        if (entry >= 0) {
            found[index] = run.removes(entry) ? TreeSearch.ABSENT : TreeSearch.FOUND;
            return false;
        }
        if (blind) {
            // Settled by the checkpoint that takes it, or by a count; the put an uncounted run takes needs no answer
            found[index] = TreeSearch.BLIND;
            return false;
        }
        var root = point.root(state);
        if (root == null) {
            return false;
        }
        found[index] = TreeSearch.lookupCached(pages, root, key);
        return found[index] == TreeSearch.UNKNOWN;
    }

    /// Waits until memory holds the entry of every key `writes` writes in a resident key space, and every entry of a
    /// resident key space it removes a range of, before any chain of them is opened.
    ///
    /// It waits once per key space, for the highest key the batch writes in it, as the loader goes in key order: a
    /// commit that loads on its own thread, the loader's not having started, loads what the whole batch needs at once.
    private void awaitLoaded(ArrayWriteBatch writes) {
        var size = writes.size();
        var loading = new ArrayList<KeyspaceState>(2);
        // The highest key each key space of loading needs, or null for every entry
        var highest = new ArrayList<MemorySegment>(2);
        for (var i = 0; i < size; i++) {
            var state = states.get(writes.keyspace(i).name());
            if (state.loading == null) {
                continue;
            }
            var key = writes.kind(i) == ArrayWriteBatch.DELETE_RANGE ? null : writes.key(i);
            var at = loading.indexOf(state);
            if (at < 0) {
                loading.add(state);
                highest.add(key);
            } else {
                var known = highest.get(at);
                if (known != null && (key == null || Segments.compare(key, known) > 0)) {
                    highest.set(at, key);
                }
            }
        }
        for (var i = 0; i < loading.size(); i++) {
            loading.get(i).awaitLoaded(highest.get(i));
        }
    }

    /// Looks up the key of write `write` in the trees of `point`, reading the file, and records in `found` what the
    /// lookup found.
    private void lookUp(ArrayWriteBatch writes, ReadPoint point, byte[] found, int write) {
        try {
            var root = point.root(states.get(writes.keyspace(write).name()));
            found[write] = TreeSearch.contains(pages, root, writes.key(write)) ? TreeSearch.FOUND : TreeSearch.ABSENT;
        } catch (RuntimeException _) {
            // Left unknown: the lookup as the write applies reads the page again and reports the failure
        }
    }

    /// Whether the trees, with the runs read over them, held the keys of a batch's writes, as a commit found before it
    /// was given a sequence.
    ///
    /// An answer holds only while the trees and the runs are those the lookups read. Runs only gain entries until a
    /// newer tree holds them, but a commit that runs alone may keep a put of a key in a run between the lookup and the
    /// write: with the key absent from the trees and its removal opening no chain before its turn, the removal would
    /// take the key for absent and leave the put visible.
    ///
    /// @param tree the trees the lookups read
    /// @param runViews the views of runs the store's commits had published before the lookups read the runs
    /// @param found per write, [TreeSearch#FOUND], [TreeSearch#ABSENT], or [TreeSearch#UNKNOWN] for one not looked up
    record Hints(TreeVersion tree, long runViews, byte[] found) {
        /// {@return what the lookups found for write `write`, or [TreeSearch#UNKNOWN] if the writer reads trees
        /// other than theirs, or runs that gained a view since}
        ///
        /// @param current the trees the writer reads
        /// @param views the views of runs the store's commits have published when the writer reads
        byte of(int write, TreeVersion current, long views) {
            var hint = found[write];
            return hint == TreeSearch.BLIND || tree == current && runViews == views ? hint : TreeSearch.UNKNOWN;
        }
    }

    private static long[] bounds(long[] active) {
        var bounds = new long[active.length];
        for (var i = 0; i < active.length; i++) {
            bounds[i] = Reads.boundOf(active[i]);
        }
        return bounds;
    }

    /// {@return the sequence of the checkpoint every reader's tree holds, present and future: the trees in memory
    /// above it hold nothing older, or 0 if some reader may read no tree}
    ///
    /// A read at `s` uses at least the newest tree published before `s`; reads that start later use the latest tree.
    private long floor(long oldestReader) {
        return floor(tree, oldestReader);
    }

    /// {@return the sequence of the checkpoint every reader's tree holds, relative to `current`, the latest tree read
    /// before scanning the reader table}
    private static long floor(TreeVersion current, long oldestReader) {
        if (current == null) {
            return 0;
        }
        if (oldestReader == Long.MAX_VALUE) {
            return current.sequence;
        }
        for (var version = current; version != null; version = version.older) {
            if (version.published < oldestReader) {
                return version.sequence;
            }
        }
        return 0;
    }

    /// Lets go of the trees, and the pages, no reader can use any more.
    private void releaseTrees(long oldestReader) {
        if (space == null) {
            return;
        }
        space.releasePassed(oldestReader);
        if (blobs != null) {
            blobs.releasePassed(oldestReader);
        }
        for (var version = tree; version != null; version = version.older) {
            if (version.published < oldestReader) {
                version.older = null;
                break;
            }
        }
    }

    /// Prunes `chain` from `head`, its newest version or one a later version of the same commit replaced, holding the
    /// publishing role, as [#prune(KeyspaceState, Chain, Version, long\[\], long, long, boolean, Runnable)] does with
    /// every link allowed.
    ///
    /// @return whether the chain keeps versions a later prune may drop
    private boolean prune(KeyspaceState state, Chain chain, Version head, long[] bounds, long cutBound) {
        return prune(state, chain, head, bounds, 0, cutBound, true, null);
    }

    /// Unlinks the versions of `chain` below `head`, its newest version or one a later version of the same commit
    /// replaced, that no reader can see: it keeps, for each bound of `bounds`, the newest version at or below it, and
    /// drops the chain once all it keeps is a removal. In a paged key space with a tree, it also cuts the versions at
    /// or below `cutBound`, which every reader's tree holds.
    ///
    /// A reader walking the chain while it changes is not disturbed: an unlinked version keeps its own link to the
    /// versions after it, and no reader needs the versions that leaves out.
    ///
    /// A prune that links a version it keeps past the versions below it, to the next one it keeps, links to what its
    /// walk read: if the publisher cut the chain below a version meanwhile, as it does when it applies a range removal
    /// every reader has passed, the link would put back versions the removal hid, which no record of the removal hides
    /// once the publisher drops it. So a prune that runs beside the publisher, on a committing thread, links past
    /// versions only while the key space holds no range removal, as read after its commit was published: a removal
    /// that is still a record keeps it from linking, and one already applied cut the chain before the walk. Its cuts
    /// only leave versions out, which no removal ever needs back.
    ///
    /// @param bounds the bounds of every active reader, highest first; the first covers the newest version. Or `null`
    ///               for the one bound `bound`, which a prune of a store no reader reads at an older sequence than
    ///               the latest takes without an array, as one the compiler no longer removes once this is not inlined
    /// @param bound the one bound if `bounds` is `null`; ignored otherwise
    /// @param link whether it may link a version it keeps past the versions below it
    /// @param hook what it runs once it found a version to keep below another, before it links the two, or `null`;
    ///             for tests
    /// @return whether the chain keeps versions a later prune may drop, once the readers that need them are gone, or
    ///         that a prune allowed to link would leave out
    private boolean prune(KeyspaceState state, Chain chain, Version head, long[] bounds, long bound, long cutBound,
                          boolean link, Runnable hook) {
        if (head == null) {
            // Left empty, by a commit that rolled back, that removed a key it did not find, or that opened it and has
            // not applied it yet, which keeps it
            state.drop(chain, null, latestSequence);
            return false;
        }
        Version kept = null;
        var version = head;
        var unlinked = false;
        var count = bounds == null ? 1 : bounds.length;
        for (var i = 0; i < count; i++) {
            var at = bounds == null ? bound : bounds[i];
            while (version != null && version.stamp > at) {
                version = version.older;
            }
            if (version == null) {
                break;
            }
            if (version != kept) {
                if (kept != null) {
                    if (hook != null) {
                        hook.run();
                    }
                    if (link) {
                        kept.link(version);
                    } else {
                        unlinked |= kept.older != version;
                    }
                }
                kept = version;
            }
        }
        if (kept == null) {
            return false;
        }
        kept.link(null);
        if (pages == null || state.resident) {
            // Memory holds every entry: a key whose only version is a removal has none
            if (kept == head && head.removes()) {
                state.drop(chain, head, latestSequence);
                return false;
            }
            return head.older != null || unlinked;
        }
        // A removal stays until the trees hold it, since it hides what they hold; then, like any version, it leaves
        Version previous = null;
        for (var cut = head; cut != null; cut = cut.older) {
            if (cut.stamp <= cutBound) {
                if (previous == null) {
                    state.drop(chain, head, latestSequence);
                    return false;
                }
                previous.link(null);
                break;
            }
            previous = cut;
        }
        // A version the latest tree holds leaves once no reader reads an older tree
        var current = tree;
        return head.older != null || unlinked || (current != null && head.stamp <= Reads.boundOf(current.sequence));
    }

    /// Applies to the entries in memory the range removals every reader has passed, and drops the records of those
    /// no reader's tree, nor the next checkpoint, needs.
    ///
    /// @param dropBound the stamps at or below which a record goes
    private static void applyRemovals(KeyspaceState state, long bound, long dropBound, LongSupplier latest) {
        var removals = state.removals;
        if (removals.length == 0) {
            return;
        }
        var kept = new ArrayList<RangeRemoval>(removals.length);
        for (var removal : removals) {
            if (removal.stamp() > bound) {
                kept.add(removal);
                continue;
            }
            if (!removal.applied) {
                var complete = true;
                for (var chain : state.slice(removal.from(), removal.to()).values()) {
                    var head = chain.head;
                    Version newest = null;
                    var version = head;
                    while (version != null && version.stamp > removal.stamp()) {
                        newest = version;
                        version = version.older;
                    }
                    if (newest == null) {
                        // A chain a commit has a write of, not published yet, stays: the record must hide its
                        // versions until a later pass drops them
                        if (!state.drop(chain, head, latest) && head != null) {
                            complete = false;
                        }
                    } else {
                        newest.link(null);
                    }
                }
                if (!complete) {
                    kept.add(removal);
                    continue;
                }
                removal.applied = true;
            }
            if (removal.stamp() > dropBound) {
                kept.add(removal);
            }
        }
        // Published after the entries changed, so a reader without the removal sees its effect instead
        if (kept.size() != removals.length) {
            state.removals = kept.toArray(RangeRemoval.NONE);
        }
    }

/// Prunes the chains `touched` wrote, applies the range removals every reader has passed, drops and folds the counts no
/// reader needs and sweeps a few chains; holding the publishing role.
    private void maintain(List<Touched> touched) {
        // The latest sequence was stored with a release store: the scan must not miss a read that saw the one before
        VarHandle.fullFence();
        var scan = readers.scan();
        var active = scan.active();
        var bounds = bounds(active);
        var oldestReader = scan.oldest();
        var floor = floor(oldestReader);
        releaseTrees(oldestReader);
        var cutBound = Reads.boundOf(floor);
        // Without a data file a record goes once applied; with one, once every reader's tree holds it
        var dropBound = pages == null ? Long.MAX_VALUE : cutBound;
        var oldest = active[active.length - 1];
        for (var write : touched) {
            if (prune(write.state(), write.chain(), write.version(), bounds, cutBound)) {
                requestSweep();
            }
        }
        var order = sweepOrder;
        for (var i = 0; i < order.size(); i++) {
            var state = order.get(i);
            applyRemovals(state, bounds[bounds.length - 1], dropBound, latestSequence);
            state.counts.dropBelow(oldest);
            state.blind.fold(oldest);
            state.ranges.fold(oldest);
            state.dropRunViews(Reads.boundOf(oldest));
            state.releaseRun(cutBound);
        }
        sweep(bounds, cutBound, SWEEP_BUDGET);
    }

    /// Asks the sweep for a pass over the store, for a chain a prune left that a later one may shorten.
    private void requestSweep() {
        // Read first: written only when it changes, so commits that keep finding such chains share its line
        if (!sweepWanted.held()) {
            sweepWanted.raise();
        }
    }

    /// {@return whether the sweep has chains to visit}
    ///
    /// A read without the publishing role: one that misses a chain just left is made again by the next tick.
    boolean sweepWaiting() {
        return sweepPending || sweepWanted.held();
    }

    /// Lets go of the last commit the arrival list and the sequence hold on to, putting an empty one of the same
    /// sequence in its place, unless a thread holds or wants a role or a commit is under way; at a tick of the
    /// [IdleTicker], and on the committing thread of a commit of [#FORGET_AFTER_WRITES] writes or more once it published
    /// and pruned its chains, which may let go of a later commit instead. It never waits for a role: one that is held or
    /// wanted leaves the commit for the next call.
    ///
    /// The next commit given a sequence takes the last one's place, and the next one that arrives while another
    /// sequences takes the arrival list's: until then, in a store gone quiet or one whose commits stopped meeting,
    /// the last one kept its writes as applied, and with them the chunk of the [ValueSlab] its value is on, after a
    /// checkpoint dropped every chain of it. The commit is not changed, so its committing thread may still be pruning
    /// its chains.
    void forgetLastCommits() {
        if (closed || sequencingWanted.held() || !sequencing.tryAcquire()) {
            return;
        }
        try {
            if (!publishingWanted.held() && publishing.tryAcquire()) {
                try {
                    var last = sequenced.last;
                    // Every commit given a sequence is published, and the last is not an empty one already
                    if (last == published.last && last.writes != null) {
                        var start = new PendingCommit(last.sequence);
                        sequenced.last = start;
                        LAST_PUBLISHED.setRelease(published, start);
                    }
                } finally {
                    publishing.release();
                }
            }
            // No commit swapped itself in after the last one the sequencer took: one that swaps itself in after the
            // compare-and-set links itself to the new start, which the cursor moves to before the role goes
            var tail = arrivalTail.commit;
            if (tail.writes != null && arrivalCursor.commit == tail && tail.arrival == null) {
                var start = new PendingCommit(0);
                if (arrivalTail.compareAndSet(tail, start)) {
                    arrivalCursor.setLazily(start);
                }
            }
        } finally {
            sequencing.release();
        }
        // As after an exclusive operation: the commits that arrived or applied while this thread held a role may have
        // parked for it
        drainArrivals();
        publishApplied();
    }

    /// Runs the sweep through a whole pass over the store, or until it has nothing left to do, on the caller's thread.
    ///
    /// A commit sweeps a few chains, so what a snapshot kept through a checkpoint stayed in memory long after it closed:
    /// for hours on a store of a commit a second, for good on one with none, and every chain's value holds a whole chunk
    /// of the [ValueSlab] for as long as one value on it is left. The role is taken only when no thread holds or wants it,
    /// a few chains at a time, and while commits publish this thread sleeps between chunks, so they pay at most a small
    /// share of its time; at most [#SWEEP_PASSES] pass ends a call, so a store whose readers change at every commit
    /// never has it walk its chains all the time.
    ///
    /// @throws InterruptedException if the thread is interrupted while it sleeps
    void finishSweep() throws InterruptedException {
        var endsBefore = -1L;
        var seen = latest();
        while (!closed) {
            if (publishingWanted.held() || !publishing.tryAcquire()) {
                Thread.sleep(1);
                continue;
            }
            boolean more;
            try {
                // After the role, which a close of the store holds as it marks it closed
                if (closed) {
                    return;
                }
                endsBefore = endsBefore < 0 ? sweepEnds : endsBefore;
                // As in a maintenance: the scan must not miss a read that saw the latest sequence before
                VarHandle.fullFence();
                var scan = readers.scan();
                var active = scan.active();
                var bounds = bounds(active);
                var cutBound = Reads.boundOf(floor(scan.oldest()));
                sweep(bounds, cutBound, SWEEP_CHUNK);
                foldBlindWrites(active[active.length - 1]);
                more = sweepEnds - endsBefore < SWEEP_PASSES && (sweepPending
                        ? sweptBounds == null || !sameReaders(bounds, cutBound, sweptBounds, sweptCutBound)
                        : sweepWanted.held());
            } finally {
                publishing.release();
            }
            // What applied while this thread held the role, whose committing threads may have parked for it
            publishApplied();
            for (var state : sweepOrder) {
                state.removeDropped(COMMIT_REMOVALS);
                state.unlinkDropped();
            }
            if (!more) {
                break;
            }
            var current = latest();
            if (current != seen) {
                seen = current;
                Thread.sleep(1);
            }
        }
        for (var state : sweepOrder) {
            state.removeDropped();
        }
    }

    /// Folds the blind writes every reader sees whose effect is known, unless another thread holds or wants the
    /// publishing role or no key space has one listed; at a tick of the [IdleTicker].
    ///
    /// The maintenance of a commit and the prune after a checkpoint fold them otherwise, so the writes a reader older
    /// than them kept listed through the prune, a snapshot opened before a burst, kept their chains and keys once it
    /// closed until the next commit, which a store that commits nothing more never makes.
    void foldIdleBlindWrites() {
        if (closed || !blindWritesListed() || publishingWanted.held() || !publishing.tryAcquire()) {
            return;
        }
        try {
            // After the role, which a close of the store holds as it marks it closed
            if (closed) {
                return;
            }
            // As in a maintenance: the scan must not miss a read that saw the latest sequence before
            VarHandle.fullFence();
            var active = readers.scan().active();
            foldBlindWrites(active[active.length - 1]);
        } finally {
            publishing.release();
        }
        // What applied while this thread held the role, whose committing threads may have parked for it
        publishApplied();
    }

    /// {@return whether some key space lists blind writes}
    ///
    /// A read without the publishing role: one that misses a write just listed leaves it to the maintenance of its
    /// commit.
    private boolean blindWritesListed() {
        for (var state : sweepOrder) {
            if (state.blind.listed() > 0) {
                return true;
            }
        }
        return false;
    }

    /// Folds the blind writes of every key space at or below `oldest` whose effect is known; holding the publishing
    /// role.
    ///
    /// @param oldest the sequence of the oldest read, or the latest sequence if none runs
    private void foldBlindWrites(long oldest) {
        for (var state : sweepOrder) {
            state.blind.fold(oldest);
        }
    }

    /// Prunes the chains a published commit wrote, on its committing thread, beside the other commits and the
    /// publisher.
    ///
    /// Prunes of one chain may run at once: each keeps, below the newest version it finds at or below the latest
    /// sequence it scanned, every version a reader of its scan or a later one needs, and only bypasses or cuts the
    /// versions below; a chain is dropped only through [KeyspaceState#drop], whose claim check orders it after the
    /// commits given its writes.
    private void pruneWritten(List<Touched> touched) {
        if (touched.isEmpty()) {
            return;
        }
        long[] bounds;
        var bound = 0L;
        long oldest;
        // Read before the reader table: any reader not seen by the scan started after both, so it sees at least
        // `current` and at least `trees`
        var trees = tree;
        var current = latest();
        if (readers.idle()) {
            // The usual case, without the scan's arrays nor one of its own: every read is at the latest sequence or later
            bounds = null;
            bound = Reads.boundOf(current);
            oldest = Long.MAX_VALUE;
        } else {
            var scan = readers.scanConcurrently();
            bounds = bounds(scan.active());
            oldest = scan.oldest();
        }
        if (pruneFloorHookForTests != null) {
            pruneFloorHookForTests.run();
        }
        var cutBound = Reads.boundOf(floor(trees, oldest));
        var size = touched.size();
        for (var i = 0; i < size; i++) {
            pruneTouched(touched, i, bounds, bound, cutBound);
        }
    }

    /// Prunes the chain of write `index` of `touched`, the writes of a published commit, and asks for a sweep if the
    /// prune leaves a chain a later one may shorten.
    ///
    /// It links past versions only while the key space holds no range removal, read after the latest sequence, which
    /// covers the commit: the publisher may apply one meanwhile, and cut the chain below a version the prune is about
    /// to link.
    ///
    /// @param bounds the bounds of every active reader, highest first, or `null` for the one bound `bound`
    private void pruneTouched(List<Touched> touched, int index, long[] bounds, long bound, long cutBound) {
        var write = touched.get(index);
        var state = write.state();
        if (prune(state, write.chain(), write.version(), bounds, bound, cutBound, state.removals.length == 0,
                pruneHookForTests)) {
            requestSweep();
        }
    }

    /// Prunes up to `budget` keys, resuming where the last sweep stopped, while some prune left a chain a later one may
    /// shorten; a whole pass over the store that finds none ends the sweeping.
    private void sweep(long[] bounds, long cutBound, int budget) {
        if (sweepOrder.isEmpty()) {
            return;
        }
        if (!sweepPending) {
            if (!sweepWanted.held()) {
                return;
            }
            // Lowered before the pass: a prune that raises it after has its chain visited by this pass or the next
            sweepWanted.release();
            sweepPending = true;
            sweptBounds = null;
        }
        // A chain a pass left is left again under the same readers and floor, such as while a checkpoint's own read
        // holds the floor back
        if (sweptBounds != null && sameReaders(bounds, cutBound, sweptBounds, sweptCutBound)) {
            return;
        }
        var visitedKeyspaces = 0;
        while (budget > 0 && visitedKeyspaces <= sweepOrder.size()) {
            if (sweepIndex == 0 && sweepAfter == null && sweepCursor == null) {
                sweepFound = false;
                passBounds = bounds;
                passCutBound = cutBound;
            }
            var state = sweepOrder.get(sweepIndex % sweepOrder.size());
            boolean finished;
            if (state.sweepsIndex()) {
                if (sweepCursor == null) {
                    sweepCursor = new ChainIndex.Cursor();
                }
                finished = false;
                while (budget > 0) {
                    var chain = state.next(sweepCursor);
                    if (chain == null) {
                        finished = true;
                        break;
                    }
                    sweepFound |= prune(state, chain, chain.head, bounds, cutBound);
                    budget--;
                }
            } else {
                // An apply may have put a newer version above the entry's value: the prune leaves it, and drops nothing
                var entries = (sweepAfter == null ? state.entries : state.entries.tailMap(sweepAfter, false)).entrySet().iterator();
                while (budget > 0 && entries.hasNext()) {
                    var entry = entries.next();
                    var chain = entry.getValue();
                    sweepFound |= prune(state, chain, chain.head, bounds, cutBound);
                    sweepAfter = entry.getKey();
                    budget--;
                }
                finished = !entries.hasNext();
            }
            if (finished) {
                sweepIndex = (sweepIndex + 1) % sweepOrder.size();
                sweepAfter = null;
                sweepCursor = null;
                visitedKeyspaces++;
                if (sweepIndex == 0) {
                    sweepEnds++;
                    if (!sweepFound) {
                        sweepPending = false;
                        sweptBounds = null;
                        return;
                    }
                    sweptBounds = passBounds;
                    sweptCutBound = passCutBound;
                    if (sameReaders(bounds, cutBound, sweptBounds, sweptCutBound)) {
                        return;
                    }
                }
            }
        }
    }

    /// {@return whether a prune under `bounds` and `cutBound` keeps what one under `otherBounds` and `otherCutBound`
    /// keeps, for a chain no commit has touched since}
    ///
    /// The first bound is the latest commit's: a commit prunes the keys it writes, so it changes nothing for the
    /// others.
    private static boolean sameReaders(long[] bounds, long cutBound, long[] otherBounds, long otherCutBound) {
        return cutBound == otherCutBound && Arrays.equals(bounds, 1, bounds.length, otherBounds, 1, otherBounds.length);
    }

    /// The writes of one commit or transaction, applied as they come and published together.
    ///
    /// Each write adds a version of its own, linked to the head it replaces, and nothing drops one before the commit
    /// publishes. A transaction's scan relies on it: it reads at the bound of its call ([#scanBound()]) while its
    /// visitor writes the keys ahead of it, so it needs the versions under those writes. Writes of one key within a
    /// transaction may share a version only while none of its scans runs.
    final class Applier {
        private final long sequence;
        private int op;
        // The key spaces whose counts the commit changes, and by how much, in the first deltaCount slots
        private KeyspaceState[] deltaStates;
        private long[] deltas;
        private int deltaCount;
        private final List<Touched> touched;
        // The removals of each key space before this commit's first range removal there, or null before any
        private IdentityHashMap<KeyspaceState, RangeRemoval[]> removalsBefore;
        // The writes as the log records them, or null when nothing is journaled
        private final FrameBody frame;
        // The bytes of the units of the file of large values this commit's values are in, and of those of resident key
        // spaces, whose versions keep their values on the heap too
        private long unitBytes;
        private long unitHeap;
        // Whether the commit's frame is queued in the log, which then names its units
        private boolean logged;
        // The versions this commit added whose value a unit of the file of large values holds
        private int externals;
        // The versions in flight this commit replaced, which a rollback marks current again, or null before any
        private List<Version.External> replaced;
        // Whether a range removal of a paged key space with a tree may count after the commit ([PendingRanges])
        private final boolean deferredRanges;
        // Whether the commit's values are on one chunk of the slab, as the log's estimate of its heap takes it
        private final boolean sharesChunk;
        // The range removals this commit counts after it is published, or null before any
        private ArrayList<PendingRanges.Removal> deferred;
        // The runs of a bulk commit's puts of new keys, one per key space, or null for a commit that keeps none; the
        // counts of the runs are read from them, so a commit of chains alone pays one field for them
        private BulkRun[] bulkRuns;
        // Whether the publication of the commit listed them with their key spaces
        private boolean deferredListed;
        // The room for values of the record of the values the commit's puts keep on their batch's arrays, which may
        // leave the heap for the log: positive if those on the arrays the commit allocates may, besides those on arrays
        // of their own, -1 - room if only those on arrays of their own may, room being their count, 0 if none may; or REPLAYED for a commit
        // recovery replays, which lists none and whose puts the key spaces' samples of overwrites leave out. From
        // ValueSlab.Overwrites.BULK_WRITES of positive room, the commit samples every put to a key space not yet judged,
        // so a store of few large commits lists values from its first. The record, made at the first such value, is the
        // frame's and queued once the commit is published. One int, which with the flags above fills the applier's last
        // eight bytes, where a flag of its own for a replayed commit, or for the arrays the commit allocates, took eight
        // more
        private final int spillRoom;

        /// Creates the applier of a transaction, journaled in a frame if `journaled`.
        Applier(long sequence, boolean journaled) {
            this(sequence, journaled ? FrameBody.forTransaction(pool) : null, 4, false, false, 0);
        }

        /// Creates the applier of a commit of about `writes` writes.
        ///
        /// @param frame the empty body of the commit's frame, or `null` when nothing is journaled
        /// @param deferredRanges whether its range removals of paged key spaces with a tree may count after the
        ///                       commit: only for a batch that runs alone in a store in a directory
        /// @param sharesChunk whether the batch put the values the store keeps on one chunk of the [ValueSlab], as the
        ///                    log's estimate of the commit's heap takes it
        /// @param spillRoom which values its puts keep on their batch's arrays may leave the heap for the log, as
        ///                  [#spillRoom(ArrayWriteBatch)] gives them
        Applier(long sequence, FrameBody frame, int writes, boolean deferredRanges, boolean sharesChunk, int spillRoom) {
            this(sequence, frame, writes, deferredRanges, sharesChunk, spillRoom, false);
        }

        /// Creates the applier of a commit of about `writes` writes, which recovery replays if `replaying`.
        ///
        /// A replayed commit is not [sampled][ValueSlab.Overwrites#sampled(long)]: its overwrites are of versions an
        /// earlier process wrote, which say nothing of the slab's chunks in this one.
        Applier(long sequence, FrameBody frame, int writes, boolean deferredRanges, boolean sharesChunk, int spillRoom,
                boolean replaying) {
            this.sequence = sequence;
            // Most commits write one or two key spaces
            this.deltaStates = new KeyspaceState[2];
            this.deltas = new long[2];
            this.touched = new ArrayList<>(writes);
            this.frame = frame;
            this.deferredRanges = deferredRanges;
            this.sharesChunk = sharesChunk;
            this.spillRoom = replaying ? REPLAYED : frame == null ? 0 : spillRoom;
        }

        /// {@return the array of `head`, the version a put of a value of `length` bytes this replayed commit applies
        /// to a resident key space of byte arrays replaces, if the put may overwrite it in place: the commit is one of
        /// the open's replay, `head` keeps the value on an array of its own of that length, which is the value it
        /// decodes to, and no unit of the file of large values holds it; or `null`}
        ///
        /// Such an array is one the open made: the resident loader's, for a version of the trees the store opened from,
        /// or the replay's, for a put it replayed before. Either keeps it only on that version, so a key overwritten with
        /// values of one length takes one array for the whole open rather than one per put, and the trees' array is
        /// written rather than dropped. The new version and the one it replaces then share the array, which holds the
        /// new value, until a prune drops the older: an exception to [Version#ownArray()]'s rule that a version's array
        /// is never written, which holds only because nothing reads the older one's value meanwhile. When `head` is a
        /// version the replay made, which links to no older one, the put makes no version: `head` takes the value and
        /// the put's stamp ([Version#restampReplayed(long)]), and stays listed for the next checkpoint by the commit
        /// that made it, as no checkpoint cuts while the open replays. In either case:
        /// - the loader of a resident key space installs all of it before the key space's first replayed write, on the
        ///   opening thread ([ResidentLoader#loadNow()], from the replay's first pass over each commit), and no loader
        ///   thread starts before the open returns, so no loader is running while the replay writes;
        /// - the loader gives each version of a key space of byte arrays an array of its own, a copy decoded from the
        ///   page, which only that version holds;
        /// - no reader, snapshot, checkpoint or ticker exists until the open returns, every checkpoint after it cuts at
        ///   or after the last replayed commit, so it writes the newest version of the key, and a version the loader
        ///   made is in the trees already, so no checkpoint writes it again;
        /// - every write after the replay applies with no such overwrite, and a commit replayed into an open store makes
        ///   none;
        /// - the spill queue lists only versions of paged key spaces, and what the replay itself reads of a replaced
        ///   version (its existence for the counts, its stamp for the prunes, range removals and sweeps, its unit for
        ///   the file of large values) is never its value's bytes.
        ///
        /// Nothing pools or deduplicates versions' arrays by identity. A key space with a codec of its own decodes to
        /// an object other than the array, so its arrays are never written.
        private byte[] replayedArray(Version head, int length) {
            if (head == null || !replayingOpen || head.external() != null) {
                return null;
            }
            var own = head.ownArray();
            if (own == null || own.length != length || head.decoded != own) {
                return null;
            }
            return own;
        }

        /// {@return the version the last write of the commit added}
        Version lastVersion() {
            return touched.getLast().version();
        }

        /// {@return whether the commit's frame is queued in the log}
        boolean logged() {
            return logged;
        }

        /// {@return the change this commit makes to the count of `state`}
        private long delta(KeyspaceState state) {
            for (var i = 0; i < deltaCount; i++) {
                if (deltaStates[i] == state) {
                    return deltas[i];
                }
            }
            return 0;
        }

        /// Adds `delta` to the change this commit makes to the count of `state`.
        private void addDelta(KeyspaceState state, long delta) {
            for (var i = 0; i < deltaCount; i++) {
                if (deltaStates[i] == state) {
                    deltas[i] += delta;
                    return;
                }
            }
            if (deltaCount == deltaStates.length) {
                deltaStates = Arrays.copyOf(deltaStates, deltaCount * 2);
                deltas = Arrays.copyOf(deltas, deltaCount * 2);
            }
            deltaStates[deltaCount] = state;
            deltas[deltaCount++] = delta;
        }

        /// Records on `chain` that this commit writes its key blind: the tree settles what the write does to the count.
        private void markBlind(Chain chain) {
            chain.markBlind();
        }

        /// Records that this commit replaces `version`, if a unit no checkpoint has taken holds its value.
        private void replace(Version version) {
            if (version instanceof Version.External external && external.replacedAt == Long.MAX_VALUE) {
                external.replacedAt = sequence;
                if (replaced == null) {
                    replaced = new ArrayList<>(2);
                }
                replaced.add(external);
            }
        }

        /// {@return the bound of reads that see the latest commit and this one's writes so far}
        long bound() {
            return Reads.boundOf(sequence);
        }

        /// {@return the bound of a read that sees the latest commit and this one's writes so far, and none it makes
        /// after: the bound of a scan that starts now}
        ///
        /// After the last write a commit can hold, the next stamp would carry into the next sequence, so the bound is
        /// then that of the whole sequence.
        long scanBound() {
            return op > Reads.MAX_OPS ? Reads.boundOf(sequence) : Reads.stamp(sequence, op) - 1;
        }

        /// {@return the number of entries of `state` once this commit applies}
        ///
        /// It looks up the keys of the blind writes whose effect is not known yet, in the latest trees: the commits
        /// before this one have published, as this one runs alone. It counts the range removals of those commits whose
        /// count is not known yet, in the trees their reads keep.
        long count(KeyspaceState state) {
            var point = writerPoint(scanBound());
            var blind = state.blind.correction(sequence - 1, key -> Reads.inTreeOnly(state, key, point));
            return state.counts.last() + state.runCorrection(Long.MAX_VALUE) + blind + state.ranges.correction(sequence - 1)
                    + delta(state);
        }

        private long nextStamp() {
            if (op > Reads.MAX_OPS) {
                throw new IllegalStateException("A commit holds at most " + Reads.MAX_OPS + " writes");
            }
            return Reads.stamp(sequence, op++);
        }

        void put(KeyspaceState state, MemorySegment key, MemorySegment value, Object decoded) {
            put(state, key, value, decoded, TreeSearch.UNKNOWN, null);
        }

        /// Applies a put of `key`.
        ///
        /// @param inTree whether the latest tree holds `key`, as [Hints] give it, or [TreeSearch#UNKNOWN]
        /// @param external the unit of the file of large values that holds `value` too, or `null`
        void put(KeyspaceState state, MemorySegment key, MemorySegment value, Object decoded, byte inTree, PageRef external) {
            // Usually opened already by the commit's prefetch
            put(state, claim(state, key), key, value, null, false, null, null, 0, decoded, inTree, external);
        }

        /// Applies a replayed put of `key` to `state`, a paged key space, whose value of `length` bytes only the unit
        /// `external` of the file of large values holds: the version keeps no copy of it ([Version#ofUnit]).
        void putUnit(KeyspaceState state, MemorySegment key, int length, byte inTree, PageRef external) {
            put(state, claim(state, key), key, null, length, null, null, null, 0, null, inTree, external);
        }

        /// Applies a put of `key` whose value is a read-only view of the whole of `array`, which no one writes from now
        /// on and the store's pool never hands out: the version keeps it as its own, with no copy, and the commit's
        /// frame may refer to it.
        ///
        /// @param decoded the decoded value of a put to a resident key space; ignored for one of byte arrays, whose
        ///                reads return `array`
        void put(KeyspaceState state, MemorySegment key, MemorySegment value, byte[] array, Object decoded) {
            put(state, claim(state, key), key, value, array, false, null, array, 0, decoded, TreeSearch.UNKNOWN, null);
        }

        /// Checks that the commit's frame, if it has one, has room for a write of `payload` bytes of keys and values,
        /// before the write changes anything.
        ///
        /// @throws IllegalArgumentException if it has not
        void checkFrame(long payload) {
            if (frame != null) {
                frame.checkRoom(payload);
            }
        }

        /// {@return the chain of `key`, claimed for a write of an operation that runs alone}
        ///
        /// The claim keeps a prune that runs beside it, of a commit published before, from dropping the chain.
        Chain claim(KeyspaceState state, MemorySegment key) {
            return claim(state, key, Segments.hash(key));
        }

        /// {@return the chain of `key`, whose hash is `hash` ([Segments#hash(MemorySegment)]), claimed as
        /// [#claim(KeyspaceState, MemorySegment)] claims it}
        Chain claim(KeyspaceState state, MemorySegment key, int hash) {
            while (true) {
                var chain = state.open(key, hash);
                if (chain.claimAlone(sequence)) {
                    return chain;
                }
            }
        }

        /// Applies a replayed put to `state`, a resident key space of byte arrays, of the value that is the `length`
        /// bytes at `valueAt` of `body`, under the key that is the `keyLength` bytes at `keyAt`, whose hash is `hash`
        /// ([Segments#hash(byte\[\], int, int)]), with no slice of either, when the version memory holds of the key
        /// alone says whether the key existed: the key space has no range removal, and its chain is reachable, has a
        /// version older than the put and takes the claim. It then applies the put as
        /// [#put(KeyspaceState, MemorySegment, MemorySegment, Object)] would, the value on an array of its own or, in
        /// the open's replay, in the array of the version it replaces ([#replayedArray(Version, int)]).
        ///
        /// In the open's replay, a put over a version an earlier replayed commit made, which links to no older version,
        /// makes no version, adds no key the commit touched and replaces nothing: the version takes the value in its
        /// array and the put's stamp ([Version#restampReplayed(long)]). Such a version is no removal, so the key
        /// existed; its chain is listed for the next checkpoint since the commit that made the version, and no
        /// checkpoint cuts until the open returns; no reader exists that could need its earlier value or stamp; and the
        /// key space has no range removal the restamp could move the version past. A version the resident loader made
        /// is never restamped, as its chain is not listed: its stamp is the checkpoint's, below every replayed one.
        ///
        /// @return whether it applied the put; if not, nothing changed, and the caller applies it with slices
        boolean putReplayedBytes(KeyspaceState state, byte[] body, int keyAt, int keyLength, int hash, int valueAt,
                                 int length) {
            // Every case that falls back is decided before the put takes a stamp
            if (state.removals.length != 0 || op > Reads.MAX_OPS) {
                return false;
            }
            var chain = state.chain(body, keyAt, keyLength, hash);
            if (chain == null) {
                return false;
            }
            var head = chain.head;
            // A head older than the put is the version a reader at the put's bound resolves to, with no range removal
            if (head == null || head.stamp >= Reads.stamp(sequence, op) || !chain.reachable()
                    || !chain.claimAlone(sequence)) {
                return false;
            }
            var stamp = nextStamp();
            var existed = head.removes() ? TreeSearch.ABSENT : TreeSearch.FOUND;
            var copy = replayedArray(head, length);
            if (copy != null && head.stamp >= replayFloor && head.older == null) {
                assert replayingOpen && stamp > head.stamp && !head.removes() && head.external() == null
                        && state.removals.length == 0 : "a replayed put restamps a version it may not";
                System.arraycopy(body, valueAt, copy, 0, length);
                head.restampReplayed(stamp);
                restamped++;
                return true;
            }
            if (copy != null) {
                System.arraycopy(body, valueAt, copy, 0, length);
                replayedInPlace++;
            } else {
                copy = Arrays.copyOfRange(body, valueAt, valueAt + length);
            }
            var version = Version.ofOwn(stamp, copy, copy, head, null);
            chain.attach(version);
            touched.add(new Touched(state, chain, version, false));
            replace(head);
            if (existed == TreeSearch.ABSENT) {
                addDelta(state, 1);
            }
            return true;
        }

        /// Applies a put of `key`, whose chain is `chain`, in the order and without the race the caller ensures.
        ///
        /// The commit's frame refers to the value rather than copying it, if it is long enough, wherever the value lies
        /// on an array no one writes and the store's pool never hands out: `own`, `array`, or the copy the version
        /// keeps.
        ///
        /// @param own the array that holds `value` alone, which no one writes and the version keeps in its place unless
        ///            `borrowed`; or `null`
        /// @param borrowed whether `own` is the caller's array, which its batch borrowed until the commit ends and the
        ///                 caller may write after it: only a put of a paged key space with a unit of the file of large
        ///                 values has one, whose frame records the unit and whose version names the unit alone
        ///                 ([Version#ofUnit]), so nothing that outlives the commit refers to the array
        /// @param source the read-only segment `value` is part of, which the version keeps in its place, or `null` for a
        ///               value of its own
        /// @param array the array `value` lies on, at `offset`, which no one writes from now on and the store's pool never
        ///              hands out, or `null` if `value` may lie on other memory: the array behind `source`, or the whole
        ///              value when `source` is `null`
        /// @param offset where `value` starts in `source`, and in `array`
        void put(KeyspaceState state, Chain chain, MemorySegment key, MemorySegment value, byte[] own, boolean borrowed,
                 MemorySegment source, byte[] array, int offset, Object decoded, byte inTree, PageRef external) {
            if (borrowed && (external == null || state.resident || source != null || array != null)) {
                // A batch borrows only what goes to the file of large values of a paged key space: anything else would
                // keep the caller's array in a version, or in the frame the log seals after the commit returns
                throw new IllegalStateException("A value the batch borrowed has no unit of the file of large values");
            }
            // A borrowed array never reaches the version, which names the unit alone
            put(state, chain, key, value, Math.toIntExact(value.byteSize()), borrowed ? null : own, source, array, offset,
                    decoded, inTree, external);
        }

        /// Applies a put of `key` as [#put(KeyspaceState, Chain, MemorySegment, MemorySegment, byte\[\], boolean,
        /// MemorySegment, byte\[\], int, Object, byte, PageRef)] does, given the value's `length`, for a value the
        /// caller's batch did not borrow.
        ///
        /// A put of a paged key space with a unit keeps no copy of the value: the version names the unit alone
        /// ([Version#ofUnit]), as the checkpoint takes the unit without reading it and a read opens it. `value` may
        /// then be `null`, as for a replayed put whose unit recovery only authenticated.
        private void put(KeyspaceState state, Chain chain, MemorySegment key, MemorySegment value, int length,
                         byte[] own, MemorySegment source, byte[] array, int offset, Object decoded,
                         byte inTree, PageRef external) {
            var stamp = nextStamp();
            var head = chain.head;
            var existed = Reads.knownExistence(state, head, key, chain.hash, stamp - 1, tree, inTree);
            if (existed == Reads.NEEDS_POINT) {
                existed = Reads.existence(state, head, key, chain.hash, writerPoint(stamp - 1), inTree);
            }
            if (source != null && spillRoom != REPLAYED && !state.resident && (ValueSlab.Overwrites.sampled(stamp)
                    || spillRoom >= ValueSlab.Overwrites.BULK_WRITES && !state.overwrites.judged())) {
                // A key the commit finds absent, which a range removal since may hide from the run, replaces nothing
                state.overwrites.sample(existed == TreeSearch.ABSENT ? ValueSlab.Overwrites.NOTHING
                        : state.replacedStamp(head, key, chain.hash), length);
            }
            Version version;
            var bytes = state.resident && state.keyspace.values() == BuiltinCodecs.BYTES_VALUE;
            // The array the frame may refer to for the value, and where the value starts in it
            var kept = array;
            var keptAt = offset;
            if (external != null && !state.resident) {
                version = Version.ofUnit(stamp, blobs, length, head, external);
            } else if (own != null) {
                version = Version.ofOwn(stamp, own, bytes ? own : decoded, head, external);
                kept = own;
                keptAt = 0;
            } else if (bytes) {
                // A byte array is its own encoding: one copy of the store's serves the reads, which return the instance
                // the store holds, and the checkpoints, where the caller's array and a copy of it served them apart
                var copy = spillRoom == REPLAYED && external == null ? replayedArray(head, length) : null;
                if (copy != null) {
                    MemorySegment.copy(value, ValueLayout.JAVA_BYTE, 0, copy, 0, length);
                    replayedInPlace++;
                } else {
                    copy = Segments.toBytes(value);
                }
                version = Version.ofOwn(stamp, copy, copy, head, external);
                kept = copy;
                keptAt = 0;
            } else if (state.resident && (source == null || source.byteSize() > 2L * length + RESIDENT_SLACK)) {
                // A resident version lives as long as its key does: on a value of its own, not on the array of the
                // batch or the log frame it came in, which a session written beside ten messages held 12 times over
                var copy = Segments.toBytes(value);
                version = Version.ofOwn(stamp, copy, decoded, head, external);
                kept = copy;
                keptAt = 0;
            } else if (source == null && pages == null) {
                // A store in memory keeps a version until a write replaces it, so on an array of its own: on a batch's,
                // a value that outlived the writes beside it kept them all, three times the bytes of each key
                version = Version.ofOwn(stamp, Segments.toBytes(value), decoded, head, external);
            } else if (source == null) {
                version = Version.of(stamp, value, 0, length, decoded, head, external);
            } else {
                version = Version.of(stamp, source, offset, length, decoded, head, external);
            }
            var blind = existed == TreeSearch.UNKNOWN;
            if (blind) {
                markBlind(chain);
            }
            chain.attach(version);
            if (external != null) {
                externals++;
            }
            touched.add(new Touched(state, chain, version, blind));
            replace(head);
            if (existed == TreeSearch.ABSENT) {
                addDelta(state, 1);
            }
            if (frame != null) {
                var sectioned = false;
                if (external != null) {
                    frame.putExternal(state.id, key, length, external);
                    unitBytes += length;
                    if (state.resident) {
                        unitHeap += length;
                    }
                } else if (kept != null && !state.resident && frame.split()) {
                    // Left on the array the version keeps, which no one writes or pools: a value frame refers to it
                    frame.putSection(state.id, key, kept, keptAt, length);
                    sectioned = true;
                } else if (kept != null && length >= frame.referable()) {
                    frame.put(state.id, key, kept, keptAt, length);
                } else {
                    frame.put(state.id, key, value);
                }
                // A value on an array of its own lists without the key space's samples, which spare a batch's shared
                // array kept alive for a value replaced before it moves: that array lives as long as its version anyway
                if (spillRoom != 0 && spillRoom != REPLAYED && external == null && !state.resident && (own != null
                        ? length >= SpillQueue.LOG_VALUE_MIN
                        : spillRoom > 0 && source != null && state.overwrites.spills())) {
                    listSpill(version, length, sectioned);
                }
            }
        }

        /// Lists `version`, whose value of `length` bytes the last put of the commit's frame holds, among the values
        /// that may leave the heap for the log.
        ///
        /// @param sectioned whether the put left the value to the section of a split frame, whose value frames hold it
        private void listSpill(Version version, int length, boolean sectioned) {
            spillRecord().add(version, valueOffset(length, sectioned), length);
        }

        /// {@return where the value of `length` bytes the last put of the commit's frame holds starts, as a
        /// [SpillQueue.Record] lists it: in the frame's body, or `-1` minus where it starts in the section of a split
        /// frame if `sectioned`}
        private int valueOffset(int length, boolean sectioned) {
            // A put ends with its value, whether the frame copies it or refers to it, or ends the section so far
            return sectioned ? frame.sectionOffset(length) : frame.valueOffset(length);
        }

        /// Ends the commit's frame once its last write is in, if it is split ([FrameBody#finishSplit()]); not for a
        /// commit taken back.
        void finishFrame() {
            if (frame == null || !frame.split()) {
                return;
            }
            frame.finishSplit();
            var record = frame.spill();
            if (record != null) {
                // The bytes of the section each value frame holds, from where
                var starts = new int[frame.valueFrames()];
                var lengths = new int[starts.length];
                var start = 0;
                for (var valueFrame = 0; valueFrame < starts.length; valueFrame++) {
                    starts[valueFrame] = start;
                    lengths[valueFrame] = frame.valueFrameBytes(valueFrame);
                    start += lengths[valueFrame];
                }
                record.valueFrames(starts, lengths);
            }
        }

        /// {@return the record of the values of the commit that may leave the heap for the log, made at the first}
        private SpillQueue.Record spillRecord() {
            var record = frame.spill();
            if (record == null) {
                // The puts the runs take list apart, in the runs' entries
                record = spills.record(sequence, spillRoom > 0 ? Math.max(1, spillRoom - bulkPuts()) : -1 - spillRoom);
                frame.spill(record);
            }
            return record;
        }

        /// Starts a run of the puts of new keys of each key space of `plan` that still qualifies
        /// ([#bulkEligible(KeyspaceState, TreeVersion, int)]), now that the commit holds both roles: a new run, or an
        /// append to the key space's run.
        void startRuns(BulkPlan plan) {
            var trees = tree;
            var started = 0;
            var runs = new BulkRun[plan.states().length];
            for (var i = 0; i < runs.length; i++) {
                var state = plan.states()[i];
                if (bulkEligible(state, trees, plan.puts()[i])) {
                    runs[started++] = new BulkRun(state, plan.puts()[i], plan.keyBytes()[i], state.run,
                            trees == null ? null : trees.root(state.id));
                }
            }
            bulkRuns = started == 0 ? null : Arrays.copyOf(runs, started);
        }

        /// {@return the puts the commit's runs may take in all, which its record of values lists apart from its
        /// versions}
        private int bulkPuts() {
            var runs = bulkRuns;
            var puts = 0;
            if (runs != null) {
                for (var run : runs) {
                    puts += run.planned;
                }
            }
            return puts;
        }

        /// {@return the puts the commit's runs took, those of the commits it appends to left out, which the log's
        /// estimate of the commit's heap counts as writes; 0 once the commit published them}
        private int runWrites() {
            var runs = bulkRuns;
            var writes = 0;
            if (runs != null) {
                for (var run : runs) {
                    writes += run.builder.size();
                }
            }
            return writes;
        }

        /// {@return the run this commit keeps its puts of new keys of `state` in, or `null`}
        BulkRun bulkRun(KeyspaceState state) {
            var runs = bulkRuns;
            if (runs == null) {
                return null;
            }
            for (var run : runs) {
                if (run.state == state) {
                    return run;
                }
            }
            return null;
        }

        /// Applies the put of write `index` of `writes`, of `key` and `value`, to the run `bulk`, if memory holds no chain
        /// of the key nor the run an entry of it, of this commit or of one it appends to, and the value lies on a home of
        /// the batch the run can name.
        ///
        /// The commit runs alone, so a key memory holds no chain of is one no commit before wrote, of which the trees the
        /// run is counted against are the state: in a counted run one no tree holds, so the put adds an entry, which it
        /// counts; in an uncounted one the run's count tells what it adds ([PackedRun#correction()]). The frame records
        /// the put as any other, and the commit's record of values that may leave the heap lists its value as it would
        /// a version's.
        ///
        /// @param hash the hash of `key`, as [Segments#hash(MemorySegment)] gives it
        /// @param unit the unit of the file of large values of the put, or `null`
        /// @return whether the run took the put; if not, the caller applies it to the key's chain
        boolean putToRun(BulkRun bulk, KeyspaceState state, MemorySegment key, int hash, MemorySegment value,
                         ArrayWriteBatch writes, int index, PageRef unit) {
            if (unit != null || writes.ownValue(index) != null || writes.borrowed(index)) {
                return false;
            }
            var length = Math.toIntExact(value.byteSize());
            var home = writes.home(index);
            if (home == null && length > 0) {
                return false;
            }
            var offset = writes.homeOffset(index);
            var builder = bulk.builder;
            if (builder.size() >= bulk.planned || !builder.fits(key, home, offset, length)) {
                return false;
            }
            var chain = state.chain(key, hash);
            if (chain != null && !chain.released() || builder.find(key, hash) >= 0) {
                return false;
            }
            var stamp = nextStamp();
            var entry = builder.putHome(key, hash, stamp, home, offset, length);
            if (home != null && spillRoom != REPLAYED && (ValueSlab.Overwrites.sampled(stamp)
                    || spillRoom >= ValueSlab.Overwrites.BULK_WRITES && !state.overwrites.judged())) {
                // No value in memory is replaced, as for a blind put of the pipeline whose key has no version: the run
                // holds no entry of the key, and the tree's value is not in memory
                state.overwrites.sample(ValueSlab.Overwrites.NOTHING, length);
            }
            if (builder.counted()) {
                addDelta(state, 1);
            }
            if (frame != null) {
                var kept = writes.homeArray(index);
                var sectioned = false;
                if (kept != null && frame.split()) {
                    // Left on the home the run keeps, which no one writes or pools: a value frame refers to it
                    frame.putSection(state.id, key, kept, offset, length);
                    builder.placeInSection(offset, length, -1 - frame.sectionOffset(length));
                    sectioned = true;
                } else if (kept != null && length >= frame.referable()) {
                    frame.put(state.id, key, kept, offset, length);
                } else {
                    frame.put(state.id, key, value);
                }
                if (spillRoom > 0 && home != null && state.overwrites.spills()) {
                    if (bulk.listed == null) {
                        bulk.listed = new SpillQueue.RunValues(bulk.planned);
                    }
                    spillRecord().addRun(bulk.listed, entry, (int) (stamp & Reads.MAX_OPS), valueOffset(length, sectioned),
                            length);
                }
            }
            return true;
        }

        /// Builds the runs of the commit's puts of new keys, or the new views of the runs it appended to, and makes each
        /// part of its key space, before the commit's sequence is visible: a reader below it does not read the run, or
        /// reads the view before ([Reads#runOf(KeyspaceState, ReadPoint)]). A commit that added nothing to a run leaves
        /// it as it was.
        private void publishRuns() {
            var runs = bulkRuns;
            if (runs == null) {
                return;
            }
            bulkRuns = null;
            for (var bulk : runs) {
                if (bulk.builder.isEmpty()) {
                    // Takes back the chunk of keys an append made for its keys
                    bulk.builder.rollback();
                    continue;
                }
                var run = bulk.builder.buildCommitted(pages);
                if (bulk.listed != null) {
                    bulk.listed.run(run);
                }
                bulk.state.publishBulkRun(run);
                runViews++;
            }
        }

        void delete(KeyspaceState state, MemorySegment key) {
            delete(state, key, TreeSearch.UNKNOWN);
        }

        /// Applies a removal of `key`.
        ///
        /// @param inTree whether the latest tree holds `key`, as [Hints] give it, [TreeSearch#UNKNOWN], or
        ///               [TreeSearch#BLIND] for a removal that looks nothing up, as one of the pipeline does
        void delete(KeyspaceState state, MemorySegment key, byte inTree) {
            var chain = state.chain(key);
            if (chain == null || !chain.ordered()) {
                var head = chain == null ? null : chain.head;
                if (inTree != TreeSearch.BLIND && !Reads.exists(state, head, key, writerPoint(scanBound()), inTree)) {
                    nextStamp();
                    return;
                }
                chain = state.open(key);
            }
            if (!chain.claimAlone(sequence)) {
                chain = claim(state, key);
            }
            delete(state, chain, key, inTree);
        }

        /// Applies a removal of `key`, whose chain is `chain`, in the order and without the race the caller ensures.
        void delete(KeyspaceState state, Chain chain, MemorySegment key, byte inTree) {
            var stamp = nextStamp();
            var head = chain.head;
            var existed = Reads.knownExistence(state, head, key, chain.hash, stamp - 1, tree, inTree);
            if (existed == Reads.NEEDS_POINT) {
                existed = Reads.existence(state, head, key, chain.hash, writerPoint(stamp - 1), inTree);
            }
            if (existed == TreeSearch.ABSENT) {
                if (head == null) {
                    // Opened for this removal: the prune after the commit publishes drops it, if it stays empty
                    touched.add(new Touched(state, chain, null, false));
                }
                return;
            }
            // A recovery's removals count for nothing: the puts of its commits are not sampled either
            if (frame != null && !state.resident && ValueSlab.Overwrites.sampled(stamp)) {
                state.overwrites.sampleRemoval(state.replacedStamp(head, key, chain.hash));
            }
            var version = new Version(stamp, (MemorySegment) null, null, head);
            var blind = existed == TreeSearch.UNKNOWN;
            if (blind) {
                markBlind(chain);
            }
            chain.attach(version);
            touched.add(new Touched(state, chain, version, blind));
            replace(head);
            if (!blind) {
                addDelta(state, -1);
            }
            if (frame != null) {
                frame.delete(state.id, key);
            }
        }

        void deleteRange(KeyspaceState state, MemorySegment from, MemorySegment to) {
            var stamp = nextStamp();
            var removed = 0L;
            if (countsLater(state)) {
                deferCount(state, from, to, stamp);
            } else {
                removed = Reads.count(state, from, to, writerPoint(stamp - 1));
            }
            var removals = state.removals;
            if (removalsBefore == null) {
                removalsBefore = new IdentityHashMap<>(2);
            }
            removalsBefore.putIfAbsent(state, removals);
            var grown = Arrays.copyOf(removals, removals.length + 1);
            var removal = new RangeRemoval(from, to, stamp);
            grown[removals.length] = removal;
            state.removals = grown;
            for (var unit : inFlight) {
                if (unit.state() == state && removal.covers(unit.chain().key())) {
                    replace(unit.version());
                }
            }
            for (var write : touched) {
                if (write.state() == state && removal.covers(write.chain().key())) {
                    replace(write.version());
                }
            }
            if (removed != 0) {
                addDelta(state, -removed);
            }
            if (frame != null) {
                frame.deleteRange(state.id, from, to);
            }
        }

        /// {@return whether the range removal of `state` this commit applies next counts its entries after the commit}
        ///
        /// Only one of a paged key space with a tree does, as only its count reads pages. Nor does one of a key space an
        /// earlier write of the commit wrote: the read it registers is at the commit before, so its count would miss
        /// that write's version, which the commit's own count takes in.
        private boolean countsLater(KeyspaceState state) {
            if (!deferredRanges || state.resident) {
                return false;
            }
            var trees = tree;
            if (trees == null || trees.root(state.id) == null) {
                return false;
            }
            for (var write : touched) {
                if (write.state() == state) {
                    return false;
                }
            }
            return true;
        }

        /// Registers a read at the sequence before this commit's, and keeps the removal of `from` to `to` in `state`,
        /// stamped `stamp`, to count against it once the commit is published.
        ///
        /// The commit runs alone, so the read is at the latest sequence: it keeps the trees the commit reads, the
        /// versions in memory at or below their bound, none of `state` being above it, and the range removals of the
        /// commit stamped before `stamp`, which it counts against as the commit would have.
        private void deferCount(KeyspaceState state, MemorySegment from, MemorySegment to, long stamp) {
            var registered = readers.register();
            if (registered != sequence - 1) {
                readers.unregister(registered);
                throw new IllegalStateException("The latest sequence moved while a range removal ran alone");
            }
            if (deferred == null) {
                deferred = new ArrayList<>(2);
            }
            deferred.add(new PendingRanges.Removal(sequence, state, from, to, writerPoint(stamp - 1), readers, registered));
        }

        /// Starts the counts of the range removals the published commit counts later, each on a thread of its own.
        void countRangesLater() {
            if (deferred == null || !deferredListed) {
                return;
            }
            for (var removal : deferred) {
                startRangeCount(removal);
            }
            deferred = null;
        }

        /// Makes the commit visible to every read that starts afterward, then maintains the store.
        ///
        /// @return the sequence of the commit
        long publish() {
            publishWrites();
            maintain(touched);
            return sequence;
        }

        /// Makes the commit visible to every read that starts afterward: queues its frame, then publishes its writes,
        /// its counts and its sequence; the caller maintains the store.
        ///
        /// Called in the order of the sequences, holding the publishing role.
        ///
        /// @throws com.github.auties00.ledger.LedgerIoException if the log has stopped; the writes are taken back
        void publishWrites() {
            publishOrdered();
            // A release store; the thread then fences before it reads the reader table, or wakes a commit
            LATEST.setRelease(published, sequence);
        }

        /// {@return whether publishing the commit is only moving the latest sequence: nothing to log, to count, to
        /// list for a checkpoint or as a unit in flight}
        boolean light() {
            return frame == null && externals == 0 && deltaCount == 0 && pages == null;
        }

        /// Does what [#publishWrites()] does but move the latest sequence, which the caller moves, after, for a whole
        /// pass of commits.
        void publishOrdered() {
            // Queued before it is visible, so the log holds every commit a reader can see, in order
            if (frame != null) {
                try {
                    log.append(frame.commitType(), sequence, frame, unitBytes, unitHeap, touched.size() + runWrites(),
                            sharesChunk);
                    logged = true;
                } catch (RuntimeException | Error throwable) {
                    // A run the commit appended to must not keep its entries, or no later commit could append
                    rollback();
                    throw throwable;
                }
            }
            publishRuns();
            publishCounted();
        }

        /// Adds the commit's frame, if it is journaled, to `batch`.
        void queueFrame(LogWriter.Batch batch) {
            if (frame != null) {
                batch.add(frame.commitType(), sequence, frame, unitBytes, unitHeap, touched.size() + runWrites(),
                        sharesChunk);
            }
        }

        /// Publishes the commit as [#publishWrites()] does, once [#queueFrame(LogWriter.Batch)] queued its frame in a
        /// batch.
        ///
        /// @param queued whether the batch is queued; `false` for a store with no log
        void publishQueued(boolean queued) {
            logged = queued && frame != null;
            publishRuns();
            publishCounted();
            LATEST.setRelease(published, sequence);
        }

        /// Publishes what the commit adds to the units in flight, the keys the next checkpoint writes, the counts and the
        /// range removals it counts later.
        private void publishCounted() {
            if (externals != 0 || pages != null) {
                var size = touched.size();
                for (var i = 0; i < size; i++) {
                    publishTouched(i);
                }
            }
            for (var i = 0; i < deltaCount; i++) {
                var state = deltaStates[i];
                state.counts.append(sequence, state.counts.last() + deltas[i]);
            }
            if (deferred != null) {
                for (var removal : deferred) {
                    removal.state.ranges.add(removal);
                }
                deferredListed = true;
            }
            if (spillRoom != 0 && spillRoom != REPLAYED) {
                var record = frame.spill();
                if (record != null) {
                    spills.add(record);
                }
            }
        }

        /// Publishes what the commit's write `index` adds to the units in flight, the keys the next checkpoint writes
        /// and the blind writes.
        private void publishTouched(int index) {
            var write = touched.get(index);
            var version = write.version();
            if (version == null) {
                return;
            }
            if (version instanceof Version.External external) {
                inFlight.add(new InFlight(write.state(), write.chain(), external));
            }
            if (pages != null) {
                write.state().markDirty(write.chain());
            }
            if (write.blind()) {
                write.state().blind.add(write.chain(), sequence, version.removes());
            }
        }

        /// Gives the frame's pooled chunks back to the pool, unless the log took the frame, which then gives them back
        /// once it sealed it: for a commit taken back, or one that fails with its writes in place as the log stopped.
        void discardFrame() {
            if (frame != null && !logged) {
                frame.discard();
            }
        }

        /// Takes back every write this commit applied; no reader saw them, since the commit was never published.
        ///
        /// The keys it wrote stay marked for the next checkpoint, which writes their unchanged state. The frame's pooled
        /// chunks go back to the pool unless the log took the frame, which then gives them back once it sealed it.
        void rollback() {
            assert !logged : "a commit whose frame the log queued is taken back";
            discardFrame();
            // Never published: no reader saw the runs' entries, and the deltas that counted their puts go with the
            // commit; a run the commit appended to is left as its newest view holds it
            var runs = bulkRuns;
            if (runs != null) {
                for (var bulk : runs) {
                    bulk.builder.rollback();
                }
            }
            bulkRuns = null;
            for (var write : touched) {
                var chain = write.chain();
                var head = chain.head;
                var version = head;
                while (version != null && version.stamp >>> Reads.OP_BITS == sequence) {
                    version = version.older;
                }
                if (version == null) {
                    // Emptied whether or not it can be dropped: once the commit publishes empty, its sequence is
                    // visible, and so would be a version left at the head
                    if (head != null) {
                        chain.attach(null);
                    }
                    write.state().dropRolledBack(chain, sequence);
                } else if (version != head) {
                    chain.head = version;
                }
            }
            if (removalsBefore != null) {
                for (var restored : removalsBefore.entrySet()) {
                    restored.getKey().removals = restored.getValue();
                }
            }
            for (var version : replaced == null ? List.<Version.External>of() : replaced) {
                version.replacedAt = Long.MAX_VALUE;
            }
            if (deferred != null && !deferredListed) {
                for (var removal : deferred) {
                    removal.abandon();
                }
                deferred = null;
            }
        }

    }

    /// A version whose value a unit of the file of large values holds, which no published checkpoint has taken.
    ///
    /// @param chain the chain of its key
    private record InFlight(KeyspaceState state, Chain chain, Version.External version) {
    }

    /// A key a commit wrote.
    ///
    /// @param chain the key's chain
    /// @param version the version the write added
    /// @param blind whether the write is blind: the tree settles what it does to the count ([BlindWrites])
    private record Touched(KeyspaceState state, Chain chain, Version version, boolean blind) {
    }
}
