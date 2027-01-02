#!/usr/bin/env bash
# task-j05 step 7: the guard-removal negative controls.
#
# Each control is a feature that removes one guard of the journal-first
# boundary (crates/coord-storage/Cargo.toml lists them; the stream head's
# is coord-journal-api's, which coord-storage forwards). For each, every
# test named below must fail when built with that control, and fail with
# the diagnostic named beside it: a test that fails some other way (its
# fixture, a build error) is an error, not a catch. Each named test passes
# in the ordinary Test step. Then a release build of each control must be
# refused.
#
# Usage: scripts/ci/negative_controls.sh [control ...]
#   With no argument every control runs. A control's name is its feature
#   without the `negative-control-` prefix.
set -euo pipefail

cd "$(dirname "$0")/../.."

# control | package | test target (`lib` for unit tests) | test that must
# fail | text its failure must print (several, separated by `&&`, must
# all be printed by the one run; each one missing is its own error)
CASES=(
  # The projection commit before the journal sync: a crash between the two
  # leaves a projection past the journal, which recovery refuses.
  "commit-before-journal-sync|coord-storage|composed_crash|a_crash_of_journal_and_projection_together_recovers_every_acknowledged_step|projection is materialized past the journal's durable head"
  "commit-before-journal-sync|coord-storage|composed_crash|a_crash_of_journal_and_projection_together_under_replay_recovers_every_acknowledged_step|projection is materialized past the journal's durable head"
  "commit-before-journal-sync|coord-checkpoint|publication_crash|a_crash_at_every_step_of_a_publication_under_replay_leaves_a_baseline_that_loads|projection is materialized past the journal's durable head"
  # A completion that arrives after `reconcile` settled its batch is
  # accepted by the stream head.
  "late-completion-after-reconcile|coord-journal-api|lib|head::tests::a_completion_after_reconcile_settled_its_batch_is_refused|a late completion after reconcile is refused"
  # `reconcile` takes the uncertain batch's own last sequence in place of
  # the head the journal recovered: an append that never happened is
  # reported durable.
  "reconcile-from-completion|coord-storage|journaled|an_ambiguous_append_is_reconciled_from_the_actual_durable_head_and_never_blind_retried|an append that did not happen fails its barrier"
  "reconcile-from-completion|coord-storage|journaled|an_uncertain_entry_of_several_records_reconciles_all_or_none|durable facts for an entry that applied = false"
  "reconcile-from-completion|coord-storage|appender|an_indeterminate_append_that_did_not_happen_is_reconciled_as_absent|an append that did not happen fails every barrier it held"
  # The pointer published before the projection's durable stamp reaches
  # what it represents (replay profile): a crash after it rolls the
  # projection back below a retired prefix.
  "pointer-before-durable-stamp|coord-storage|journaled_real|a_crash_anywhere_around_a_publication_under_the_replay_profile_continues_the_journal|the projection is behind the published baseline"
  "pointer-before-durable-stamp|coord-storage|replay_profile|a_checkpoint_publication_makes_the_projection_durable_before_the_prefix_is_retired|world.projection_durable() >= pointer.represented"
  "pointer-before-durable-stamp|coord-checkpoint|pointer_job|under_the_replay_profile_the_pointer_waits_for_the_next_durable_projection_commit|a pointer past the projection's durable stamp is not ready for a group"
  # The replay validation skipped: a projection that is not this journal's
  # is accepted, and replayed onto, instead of refused.
  "skip-replay-validation|coord-storage|journaled_real|a_projection_of_another_history_is_refused_by_validation_over_the_real_journal|validation refuses another history's projection"
  "skip-replay-validation|coord-storage|journaled_real|a_projection_of_another_history_is_refused_at_attach_over_the_real_journal|attach replays nothing onto another history's projection"
  "skip-replay-validation|coord-storage|replay_profile|a_projection_whose_stamp_is_not_the_journals_record_is_refused_as_invalid|next.validate_projection(A, &engine, LocalJournalSeq::ZERO)"
  "skip-replay-validation|coord-storage|replay_profile|a_projection_behind_the_published_baseline_is_refused_as_invalid|next.validate_projection(A, &empty, pointer.represented)"
  # Composed with the publication matrix (task-j05 step 3's open cases),
  # which names the first mishandled crash of each kind of loss, in one
  # run: a projection lost at a crash is no longer reinstalled, and the
  # attach refuses it behind the baseline where replay owes a reinstall;
  # and a projection of another history, which replay owes a refusal, is
  # served.
  "skip-replay-validation|coord-checkpoint|publication_crash|a_crash_at_every_step_of_a_publication_under_replay_leaves_a_baseline_that_loads|the projection lost (Empty): owed Reinstall, refused: the attach: the pointer was refused: the projection does not continue the journal: the projection is behind the published baseline&&the projection lost (Foreign): owed Refuse(\"replay does not reinstall over a record the journal lacks\"), served"
  # The published image does not hold the segments of executed history it
  # names (task-d117, step 4): one written again is removed under it, and
  # a crash before the next image has nothing to boot from.
  "forget-an-images-segments|coord-checkpoint|history_segments|a_segment_written_again_stays_until_no_image_names_it|the image still names the first one"
  # Compaction does not wait for the facts past the published image (TIP-0003,
  # phase F7), or waits only until an image has them and not until a start
  # would read that image: a version that one of them replaced is gone.
  "compact-past-facts|coord-storage|facts|a_start_works_out_what_a_voter_had|a version that it replaced is not there"
  "release-facts-at-the-image|coord-storage|facts|compaction_waits_for_the_pointer_and_not_for_the_image|a crash now starts from the image before, and needs every version"
  # The rows worked out from a record of facts are not compared with those
  # that the voter wrote.
  "take-unchecked-rows|coord-storage|facts|a_start_stops_at_facts_that_do_not_make_the_rows_written|a bit of the checksum: the start takes a record that it can't read"
  # A running voter takes facts that do not give a command's rows back.
  "journal-unchecked-facts|coord-storage|facts|a_voter_ends_facts_that_do_not_give_the_rows_back|the check finds the version without an event row"
  # A command is taken from its place in the log without comparing its id.
  "take-a-command-by-its-place|coord-storage|facts|a_command_that_another_ballot_put_at_a_place_is_the_one_read|the start reads the command that was decided"
)

wanted=("$@")
# Every name asked for must be a control, compared whole: a typo, a
# former name or two names in one argument would otherwise be skipped,
# and the run pass on the rest.
known=()
for case in "${CASES[@]}"; do
  name=${case%%|*}
  [[ " ${known[*]} " == *" $name "* ]] || known+=("$name")
done
is_control() {
  local c
  for c in "${known[@]}"; do [ "$c" = "$1" ] && return 0; done
  return 1
}
unknown=0
for name in "${wanted[@]}"; do
  if ! is_control "$name"; then
    echo "ERROR   '$name' is not a control; the controls are: ${known[*]}"
    unknown=$((unknown + 1))
  fi
done
[ "$unknown" -eq 0 ] || exit 1

selected() {
  [ ${#wanted[@]} -eq 0 ] && return 0
  local c
  for c in "${wanted[@]}"; do [ "$c" = "$1" ] && return 0; done
  return 1
}

# The feature that turns `control` on when testing `package`.
feature_of() {
  local control=$1 package=$2
  if [ "$package" = coord-journal-api ]; then
    echo "negative-control-$control"
  else
    echo "coord-storage/negative-control-$control"
  fi
}

missed=0
caught=0
controls=()
for case in "${CASES[@]}"; do
  IFS='|' read -r control package target test diagnostic <<<"$case"
  selected "$control" || continue
  [[ " ${controls[*]} " == *" $control "* ]] || controls+=("$control")
  feature=$(feature_of "$control" "$package")
  if [ "$target" = lib ]; then which=(--lib); else which=(--test "$target"); fi
  log=$(mktemp)
  if cargo test --locked -q -p "$package" --features "$feature" "${which[@]}" \
      -- --exact "$test" >"$log" 2>&1; then
    if grep -q "1 passed" "$log"; then
      echo "MISSED  $control: $package/$target::$test passed with the guard removed"
    else
      echo "ERROR   $control: $package/$target::$test is not a test"
    fi
    missed=$((missed + 1))
  else
    diagnostics=()
    rest=$diagnostic
    while [[ $rest == *"&&"* ]]; do
      diagnostics+=("${rest%%&&*}")
      rest=${rest#*&&}
    done
    diagnostics+=("$rest")
    absent=()
    if grep -qxF -- "    $test" "$log"; then
      for d in "${diagnostics[@]}"; do
        grep -qF -- "$d" "$log" || absent+=("$d")
      done
    else
      absent=("${diagnostics[@]}")
    fi
    if [ ${#absent[@]} -eq 0 ]; then
      echo "caught  $control: $package/$target::$test"
      caught=$((caught + 1))
    else
      # It failed, but not as that test with each diagnostic: a build
      # error, a missing test or a fixture's failure is not a catch.
      for d in "${absent[@]}"; do
        echo "ERROR   $control: $package/$target::$test did not fail with: $d"
      done
      tail -n 40 "$log"
      missed=$((missed + 1))
    fi
  fi
  rm -f "$log"
done

# A release build refuses each control.
refused=0
for control in "${controls[@]}"; do
  for package in coord-storage coord-journal-api; do
    [ "$package" = coord-journal-api ] && [ "$control" != late-completion-after-reconcile ] && continue
    log=$(mktemp)
    if cargo check --locked -q --release -p "$package" \
        --features "negative-control-$control" >"$log" 2>&1; then
      echo "MISSED  $control: a release build of $package accepts it"
      missed=$((missed + 1))
    elif grep -qF "a release build refuses them" "$log"; then
      echo "refused $control: release build of $package"
      refused=$((refused + 1))
    else
      echo "ERROR   $control: a release build of $package failed some other way"
      tail -n 40 "$log"
      missed=$((missed + 1))
    fi
    rm -f "$log"
  done
done

echo "negative controls: $caught caught, $refused refused in release, $missed missed or not run"
[ "$missed" -eq 0 ] && [ "$caught" -gt 0 ]
