#!/usr/bin/env bash
# task-j05 step 7: the guard-removal negative controls.
#
# Each control is a `coord-storage` feature that removes one guard of the
# journal-first boundary (see the feature list in
# crates/coord-storage/Cargo.toml). For each, every test named below must
# fail when built with that feature, and pass without it (the ordinary
# Test step runs them that way). A control that any named test survives
# is a guard the suite no longer watches, and this script fails.
#
# Usage: scripts/ci/negative_controls.sh [control ...]
#   With no argument every control runs. A control's name is its feature
#   without the `negative-control-` prefix.
set -euo pipefail

cd "$(dirname "$0")/../.."

# control | package | test target | test that must fail
CASES=(
  # The projection commit before the journal sync: a crash between the two
  # leaves a projection past the journal, which recovery refuses.
  "commit-before-journal-sync|coord-storage|composed_crash|a_crash_of_journal_and_projection_together_recovers_every_acknowledged_step"
  "commit-before-journal-sync|coord-storage|composed_crash|a_crash_of_journal_and_projection_together_under_replay_recovers_every_acknowledged_step"
  "commit-before-journal-sync|coord-checkpoint|publication_crash|a_crash_at_every_step_of_a_publication_under_replay_leaves_a_baseline_that_loads"
  # A late completion accepted at reconcile in place of the journal's
  # recovered head: an append that never happened is reported durable.
  "late-completion|coord-storage|journaled|an_ambiguous_append_is_reconciled_from_the_actual_durable_head_and_never_blind_retried"
  "late-completion|coord-storage|journaled|an_uncertain_entry_of_several_records_reconciles_all_or_none"
  "late-completion|coord-storage|appender|an_indeterminate_append_that_did_not_happen_is_reconciled_as_absent"
  # The pointer published before the projection's durable stamp reaches
  # what it represents (replay profile): a crash after it rolls the
  # projection back below a retired prefix.
  "pointer-before-durable-stamp|coord-storage|journaled_real|a_crash_anywhere_around_a_publication_under_the_replay_profile_continues_the_journal"
  "pointer-before-durable-stamp|coord-storage|replay_profile|a_checkpoint_publication_makes_the_projection_durable_before_the_prefix_is_retired"
  "pointer-before-durable-stamp|coord-checkpoint|pointer_job|under_the_replay_profile_the_pointer_waits_for_the_next_durable_projection_commit"
  # The replay validation skipped: a projection that is not this journal's
  # is replayed onto instead of refused.
  "skip-replay-validation|coord-storage|journaled_real|a_projection_of_another_history_is_refused_over_the_real_journal"
  "skip-replay-validation|coord-storage|replay_profile|a_projection_whose_stamp_is_not_the_journals_record_is_refused_as_invalid"
  "skip-replay-validation|coord-storage|replay_profile|a_projection_behind_the_published_baseline_is_refused_as_invalid"
)

wanted=("$@")
selected() {
  [ ${#wanted[@]} -eq 0 ] && return 0
  local c
  for c in "${wanted[@]}"; do [ "$c" = "$1" ] && return 0; done
  return 1
}

missed=0
caught=0
for case in "${CASES[@]}"; do
  IFS='|' read -r control package target test <<<"$case"
  selected "$control" || continue
  feature="coord-storage/negative-control-$control"
  log=$(mktemp)
  if cargo test --locked -q -p "$package" --features "$feature" --test "$target" \
      -- --exact "$test" >"$log" 2>&1; then
    if grep -q "1 passed" "$log"; then
      echo "MISSED  $control: $package/$target::$test passed with the guard removed"
    else
      echo "ERROR   $control: $package/$target::$test is not a test"
    fi
    missed=$((missed + 1))
  elif grep -q "^test $test \.\.\. FAILED\|^    $test\$" "$log"; then
    echo "caught  $control: $package/$target::$test"
    caught=$((caught + 1))
  else
    # It failed, but not as that test: a build error or a missing test is
    # not a catch.
    echo "ERROR   $control: $package/$target::$test did not run"
    tail -n 40 "$log"
    missed=$((missed + 1))
  fi
  rm -f "$log"
done

echo "negative controls: $caught caught, $missed missed or not run"
[ "$missed" -eq 0 ] && [ "$caught" -gt 0 ]
