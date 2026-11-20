//! Commit-conflict arbitration (spec §4.1): a pure state machine. All
//! decisions derive from (local epoch, pinned applied id, candidate) —
//! crash-safe by construction, since the state lives in SQLite rows.
//! Comparison is 32-byte unsigned lexicographic; `min(message_id)` wins.

/// One candidate commit for arbitration. `message_id` is the outer
/// MessageEnvelope id (32B); `base_epoch` is the epoch the commit applies to
/// (the envelope convention from 4.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitCandidate {
    pub message_id: [u8; 32],
    pub base_epoch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// base_epoch == local: optimistic immediate apply (spec §4.1 R5).
    Apply,
    /// base_epoch > local: park in mls_pending_commits.
    Buffer,
    /// base_epoch + 1 == local and candidate id < applied id: transactional
    /// rollback to the pre-image and re-apply (spec §2.5).
    RollbackAndApply,
    /// Loser (id > applied), duplicate (id == applied), expired
    /// (gap >= 2), or unpinned local state: deterministic drop.
    Ignore,
}

pub fn decide(
    local_epoch: u64,
    applied_commit_id: Option<[u8; 32]>,
    candidate: CommitCandidate,
) -> Verdict {
    if candidate.base_epoch > local_epoch {
        return Verdict::Buffer;
    }
    match local_epoch - candidate.base_epoch {
        0 => Verdict::Apply,
        1 => match applied_commit_id {
            // No pin: a rollback needs a comparison point; without one the
            // only deterministic choice is keep-local.
            None => Verdict::Ignore,
            Some(applied) => match candidate.message_id.cmp(&applied) {
                std::cmp::Ordering::Less => Verdict::RollbackAndApply,
                _ => Verdict::Ignore,
            },
        },
        // Older than one generation: pre-image pruned, no rollback point.
        _ => Verdict::Ignore,
    }
}

/// Smallest message_id (32B unsigned lexicographic) among candidates —
/// the unconditional convergence winner (spec §4.1). `None` on empty input.
pub fn pick_winner(candidates: &[CommitCandidate]) -> Option<CommitCandidate> {
    candidates.iter().copied().min_by_key(|c| c.message_id)
}

#[cfg(all(test, feature = "mls"))]
mod tests {
    use super::*;

    const ID_A: [u8; 32] = [0xA0; 32]; // smaller
    const ID_B: [u8; 32] = [0xB0; 32]; // larger

    fn cand(id: [u8; 32], base: u64) -> CommitCandidate {
        CommitCandidate { message_id: id, base_epoch: base }
    }

    #[test]
    fn truth_table_covers_every_gap_and_pin_state() {
        // gap 0: optimistic apply regardless of pin.
        assert_eq!(decide(5, Some(ID_B), cand(ID_A, 5)), Verdict::Apply);
        assert_eq!(decide(5, None, cand(ID_A, 5)), Verdict::Apply);
        // gap >0 future: buffer.
        assert_eq!(decide(5, Some(ID_B), cand(ID_A, 7)), Verdict::Buffer);
        // gap 1 with pin: id order decides.
        assert_eq!(decide(6, Some(ID_B), cand(ID_A, 5)), Verdict::RollbackAndApply);
        assert_eq!(decide(6, Some(ID_A), cand(ID_B, 5)), Verdict::Ignore);
        // gap 1, duplicate id: already applied — ignore.
        assert_eq!(decide(6, Some(ID_A), cand(ID_A, 5)), Verdict::Ignore);
        // gap 1 WITHOUT pin: cannot arbitrate — keep local, never roll back.
        assert_eq!(decide(6, None, cand(ID_A, 5)), Verdict::Ignore);
        // gap >= 2: expired even with the globally smallest id.
        assert_eq!(decide(7, Some(ID_B), cand(ID_A, 4)), Verdict::Ignore);
        assert_eq!(decide(8, Some(ID_B), cand(ID_A, 5)), Verdict::Ignore);
    }

    #[test]
    fn pick_winner_takes_lexicographic_min_and_rejects_empty() {
        assert_eq!(pick_winner(&[]), None);
        assert_eq!(pick_winner(&[cand(ID_B, 5), cand(ID_A, 5)]), Some(cand(ID_A, 5)));
        let big = [0xFFu8; 32];
        assert_eq!(pick_winner(&[cand(big, 3), cand(ID_B, 3)]), Some(cand(ID_B, 3)));
    }
}
