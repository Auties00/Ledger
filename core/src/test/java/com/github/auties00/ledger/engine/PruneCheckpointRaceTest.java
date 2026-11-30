package com.github.auties00.ledger.engine;

import com.github.auties00.ledger.Encryption;
import com.github.auties00.ledger.Entry;
import com.github.auties00.ledger.KeyCodec;
import com.github.auties00.ledger.KeyRange;
import com.github.auties00.ledger.Keyspace;
import com.github.auties00.ledger.Ledger;
import com.github.auties00.ledger.Snapshot;
import com.github.auties00.ledger.ValueCodec;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/// A prune on a committing thread beside a snapshot and a checkpoint published between the prune's check of the reader
/// table and its read of the tree floor: if the prune reads `tree` after checking the reader table, it sees the new
/// tree and drops chains that the snapshot—which pinned the older tree—still depends on.
class PruneCheckpointRaceTest {
    private static final Keyspace<String, String> PAGED = Keyspace.paged("paged", KeyCodec.utf8(), ValueCodec.utf8());

    private static LiveLedger open(Path directory) {
        return (LiveLedger) Ledger.builder()
                .directory(directory)
                .encryption(Encryption.none())
                .keyspace(PAGED)
                .build();
    }

    @Test
    @DisplayName("a prune on a committing thread never drops an inserted key from a snapshot that pinned no tree yet")
    void insertSurvivesCheckpointPublishedDuringPrune(@TempDir Path directory) {
        try (var ledger = open(directory)) {
            var forced = new AtomicBoolean();
            var snapshotRef = new AtomicReference<Snapshot>();
            ledger.hookPruneFloorForTests(() -> {
                if (!forced.compareAndSet(false, true)) {
                    return;
                }
                var snapshot = ledger.snapshot();
                snapshotRef.set(snapshot);
                assertEquals(Optional.of("v1"), snapshot.get(PAGED, "k"));
                ledger.checkpoint();
            });

            ledger.commit(ledger.newBatch().put(PAGED, "k", "v1"));
            ledger.hookPruneFloorForTests(null);

            assertTrue(forced.get(), "the prune reached the floor calculation");
            try (var snapshot = snapshotRef.get()) {
                assertEquals(Optional.of("v1"), snapshot.get(PAGED, "k"),
                        "snapshot lost a committed insert after concurrent checkpoint");
                assertEquals(List.of(new Entry<>("k", "v1")), snapshot.range(PAGED, KeyRange.all(), 10));
            }
        }
    }

    @Test
    @DisplayName("a prune on a committing thread never reverts an overwritten key in a snapshot that pinned the prior tree")
    void overwriteSurvivesCheckpointPublishedDuringPrune(@TempDir Path directory) {
        try (var ledger = open(directory)) {
            ledger.commit(ledger.newBatch().put(PAGED, "k", "old"));
            ledger.checkpoint();

            var forced = new AtomicBoolean();
            var snapshotRef = new AtomicReference<Snapshot>();
            ledger.hookPruneFloorForTests(() -> {
                if (!forced.compareAndSet(false, true)) {
                    return;
                }
                var snapshot = ledger.snapshot();
                snapshotRef.set(snapshot);
                assertEquals(Optional.of("new"), snapshot.get(PAGED, "k"));
                ledger.checkpoint();
            });

            ledger.commit(ledger.newBatch().put(PAGED, "k", "new"));
            ledger.hookPruneFloorForTests(null);

            assertTrue(forced.get(), "the prune reached the floor calculation");
            try (var snapshot = snapshotRef.get()) {
                assertEquals(Optional.of("new"), snapshot.get(PAGED, "k"),
                        "snapshot reverted to stale value from prior checkpoint tree");
                assertEquals(List.of(new Entry<>("k", "new")), snapshot.range(PAGED, KeyRange.all(), 10));
            }
        }
    }

    @Test
    @DisplayName("a prune on a committing thread never resurrects a deleted key in a snapshot that pinned the prior tree")
    void deleteSurvivesCheckpointPublishedDuringPrune(@TempDir Path directory) {
        try (var ledger = open(directory)) {
            ledger.commit(ledger.newBatch().put(PAGED, "k", "old"));
            ledger.checkpoint();

            var forced = new AtomicBoolean();
            var snapshotRef = new AtomicReference<Snapshot>();
            ledger.hookPruneFloorForTests(() -> {
                if (!forced.compareAndSet(false, true)) {
                    return;
                }
                var snapshot = ledger.snapshot();
                snapshotRef.set(snapshot);
                assertEquals(Optional.empty(), snapshot.get(PAGED, "k"));
                ledger.checkpoint();
            });

            ledger.commit(ledger.newBatch().delete(PAGED, "k"));
            ledger.hookPruneFloorForTests(null);

            assertTrue(forced.get(), "the prune reached the floor calculation");
            try (var snapshot = snapshotRef.get()) {
                assertEquals(Optional.empty(), snapshot.get(PAGED, "k"),
                        "snapshot resurrected a deleted key from prior checkpoint tree");
                assertEquals(List.of(), snapshot.range(PAGED, KeyRange.all(), 10));
            }
        }
    }
}
