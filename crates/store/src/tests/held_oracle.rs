//! Independent model-based verification of Store held-block reads across fork
//! trees, finality advances, drains, pins, displaced branches, child tries,
//! prefix removals, bounded ranges, and reopen.

mod comparison;
mod coverage;
mod generator;
mod model;

use crate::tests::held_oracle::comparison::assert_history_matches;
use crate::tests::held_oracle::generator::{Shape, Step, generate, minimize};

/// Fixed seeds for randomized fork-tree histories (both small and large file widths).
const RANDOM_TREE_SEEDS: [(u64, u32, usize); 6] = [
    (0x5EED_0001_u64, 32, 48),
    (0x5EED_0002_u64, 32, 48),
    (0x5EED_0003_u64, 4096, 56),
    (0x5EED_0004_u64, 4096, 56),
    (0x5EED_0005_u64, 32, 60),
    (0x5EED_0006_u64, 4096, 60),
];

#[test]
fn seeded_fork_trees_match_model_and_sdk_across_finality_drains_pins_and_reopen() {
    for (seed, blocks_per_file, steps) in RANDOM_TREE_SEEDS {
        let history = generate(seed, Shape::RandomTree { blocks_per_file, steps });
        assert_history_matches(&history, true);
    }
}

#[test]
fn deep_held_chain_up_to_512_blocks_matches_model_and_sdk() {
    let history = generate(0x512B_10C0_u64, Shape::DeepHeld);
    assert_history_matches(&history, true);
}

#[test]
fn pinned_displaced_forks_and_held_states_match_model_and_sdk_across_drains_and_unpins() {
    for seed in [0xD15A_0001_u64, 0xD15A_0002_u64] {
        let history = generate(seed, Shape::PinnedDisplacement);
        assert_history_matches(&history, true);
    }
}

#[test]
fn child_tries_and_prefix_removals_match_model_and_sdk_across_held_layers() {
    let history = generate(0xC41D_0001_u64, Shape::ChildAndPrefix);
    assert_history_matches(&history, true);
}

#[test]
fn zero_row_one_row_and_upper_bounded_ranges_match_model_and_sdk_across_held_layers() {
    let history = generate(0xB00D_0001_u64, Shape::BoundaryRanges);
    assert_history_matches(&history, true);
}

#[test]
fn history_minimizer_shrinks_a_synthetic_failure_to_a_small_reproducer() {
    let history = generate(0x5EED_0001_u64, Shape::RandomTree { blocks_per_file: 32, steps: 40 });
    let (minimal, reason) = minimize(&history, |candidate| {
        let has_reopen = candidate.steps.iter().any(|step| matches!(step, Step::Reopen));
        let import_count =
            candidate.steps.iter().filter(|step| matches!(step, Step::Import { .. })).count();
        if has_reopen && import_count >= 2 {
            Err(String::from("synthetic reopen-after-two-imports failure"))
        } else {
            Ok(())
        }
    });
    assert_eq!(reason, "synthetic reopen-after-two-imports failure");
    assert!(
        minimal.steps.len() <= 4,
        "expected minimized history of at most 4 steps, got {}",
        minimal.steps.len()
    );
}

#[test]
fn deep_btree_levels_and_subtree_sweeps_match_model() {
    coverage::deep_btree_levels_and_subtree_sweeps_match_model();
}

#[test]
fn closed_files_storage_changes_and_transition_keys_match_model() {
    coverage::closed_files_storage_changes_and_transition_keys_match_model();
}

#[test]
fn paused_iterators_and_row_sources_survive_finality_drain_close_and_unpin() {
    coverage::paused_iterators_and_row_sources_survive_finality_drain_close_and_unpin();
}

#[test]
fn cursor_reads_merkle_roots_and_concurrent_readers_match_model_and_sdk() {
    coverage::cursor_reads_merkle_roots_and_concurrent_readers_match_model_and_sdk();
}
