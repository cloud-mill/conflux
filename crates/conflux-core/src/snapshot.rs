//! Reading a snapshot in pages.
//!
//! A workspace can be far larger than one response ought to be, so a
//! snapshot is fetched a page at a time ([`SnapshotPage`] says how the
//! pages fit together and why the result is sound). [`SnapshotWalk`] is
//! that procedure as a small state machine with no IO in it: it says which
//! request comes next, and is told what came back. Whoever drives it makes
//! the requests and decides where the records go, which is how one
//! procedure serves both a transport that gathers the pages in memory and
//! an engine that hands each page to its store as it arrives.
//!
//! ```
//! use conflux_core::snapshot::{SnapshotStep, SnapshotWalk, Taken};
//! use conflux_core::types::{PullRequest, Record};
//! use conflux_core::{Transport, TransportError};
//!
//! /// Every record of the workspace, with the cursor to pull on from.
//! /// `None` if the workspace was replaced while it was being read.
//! async fn read(
//!     transport: &impl Transport,
//!     mut keep: impl FnMut(Vec<Record>),
//! ) -> Result<Option<u64>, TransportError> {
//!     let first = transport.snapshot_page(0).await?;
//!     let mut walk = SnapshotWalk::new(&first);
//!     keep(first.records);
//!     while let Some(step) = walk.next_step() {
//!         let (taken, records) = match step {
//!             SnapshotStep::Page { after } => {
//!                 let page = transport.snapshot_page(after).await?;
//!                 (walk.page(&page)?, page.records)
//!             }
//!             SnapshotStep::Changes { since } => {
//!                 let request = PullRequest { since, limit: 500 };
//!                 let changes = transport.pull(request).await?;
//!                 (walk.changes(&changes), changes.changes)
//!             }
//!         };
//!         match taken {
//!             // In the order they arrive: a later version of a record
//!             // replaces an earlier one, and a deleted one removes it.
//!             Taken::Keep => keep(records),
//!             Taken::StartOver => return Ok(None),
//!         }
//!     }
//!     Ok(Some(walk.cursor()))
//! }
//! ```

use crate::transport::TransportError;
use crate::types::{PullResponse, SnapshotPage};

/// Pages of changes read after a snapshot's own pages, to bring it up to
/// the present. Enough to reach the end of the feed unless the workspace
/// is written faster than it can be read. Stopping short is safe: nothing
/// held is older than the cursor reached, and pulling carries on from it.
const CATCH_UP_PAGES: usize = 64;

/// The request a [`SnapshotWalk`] wants made next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotStep {
    /// The snapshot page after this position
    /// ([`Transport::snapshot_page`](crate::Transport::snapshot_page)).
    Page {
        /// The `next` of the page before.
        after: u64,
    },
    /// The changes since this cursor
    /// ([`Transport::pull`](crate::Transport::pull)), with whatever limit
    /// the caller likes.
    Changes {
        /// Where the snapshot stands so far.
        since: u64,
    },
}

/// What to do with the records of an answer just given to a
/// [`SnapshotWalk`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Taken {
    /// They belong to the snapshot. Apply them in the order they came: a
    /// later version of a record replaces an earlier one, and a deleted
    /// record removes it.
    Keep,
    /// The workspace was replaced (restored) while it was being read.
    /// Everything read so far is worthless: discard it and begin again
    /// with a new first page and a new walk.
    StartOver,
}

/// The procedure for reading a snapshot in pages, one request at a time.
/// See the [module docs](self) for how to drive it.
#[derive(Clone, Debug)]
pub struct SnapshotWalk {
    generation: u64,
    /// Where the workspace stood before the server read any record.
    base: u64,
    /// Where the snapshot stands: the base, then wherever catching up got.
    cursor: u64,
    next: Option<SnapshotStep>,
    catch_up_left: usize,
}

impl SnapshotWalk {
    /// Begin with the first page (the one after position 0). Its records
    /// are the caller's to keep; the walk only reads its bookkeeping.
    ///
    /// A first page that says there is no more is the whole workspace, and
    /// the walk is over before it starts: [`next_step`](Self::next_step)
    /// is `None`. That is also how the answer of a server older than
    /// paging reads.
    pub fn new(first: &SnapshotPage) -> Self {
        let mut walk = Self {
            generation: first.generation,
            base: first.cursor,
            cursor: first.cursor,
            next: None,
            catch_up_left: CATCH_UP_PAGES,
        };
        if first.has_more {
            walk.next = Some(walk.after_page(first));
        }
        walk
    }

    /// The request to make next, or `None` when the snapshot is complete.
    pub fn next_step(&self) -> Option<SnapshotStep> {
        self.next
    }

    /// The generation the snapshot belongs to.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// The cursor to resume pulling from. Meaningful once
    /// [`next_step`](Self::next_step) is `None`.
    pub fn cursor(&self) -> u64 {
        self.cursor
    }

    /// Take in the answer to a [`SnapshotStep::Page`].
    ///
    /// # Errors
    ///
    /// [`TransportError::Protocol`] if the page claims there is more and
    /// leads nowhere new, which would never end.
    pub fn page(&mut self, page: &SnapshotPage) -> Result<Taken, TransportError> {
        let after = match self.next {
            Some(SnapshotStep::Page { after }) => after,
            _ => 0,
        };
        if page.generation != self.generation {
            self.next = None;
            return Ok(Taken::StartOver);
        }
        if page.has_more && page.next <= after {
            return Err(TransportError::Protocol(format!(
                "the snapshot page after {after} leads to {}",
                page.next
            )));
        }
        self.next = Some(self.after_page(page));
        Ok(Taken::Keep)
    }

    /// Take in the answer to a [`SnapshotStep::Changes`].
    pub fn changes(&mut self, changes: &PullResponse) -> Taken {
        if changes.generation != self.generation {
            self.next = None;
            return Taken::StartOver;
        }
        let advanced = changes.cursor > self.cursor;
        self.cursor = self.cursor.max(changes.cursor);
        self.catch_up_left = self.catch_up_left.saturating_sub(1);
        self.next = (changes.has_more && advanced && self.catch_up_left > 0)
            .then_some(SnapshotStep::Changes { since: self.cursor });
        Taken::Keep
    }

    /// The pages are read up to where the workspace stood at the start.
    /// What was written later comes with the changes since.
    fn after_page(&self, page: &SnapshotPage) -> SnapshotStep {
        if page.has_more && page.next < self.base {
            SnapshotStep::Page { after: page.next }
        } else {
            SnapshotStep::Changes { since: self.base }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn page(generation: u64, cursor: u64, more: Option<u64>) -> SnapshotPage {
        SnapshotPage {
            generation,
            cursor,
            records: Vec::new(),
            has_more: more.is_some(),
            next: more.unwrap_or(cursor),
        }
    }

    fn changes(generation: u64, cursor: u64, has_more: bool) -> PullResponse {
        PullResponse {
            generation,
            changes: Vec::new(),
            cursor,
            has_more,
        }
    }

    #[test]
    fn a_first_page_that_is_the_whole_workspace_needs_nothing_more() {
        let walk = SnapshotWalk::new(&page(3, 40, None));
        assert_eq!(walk.next_step(), None);
        assert_eq!((walk.generation(), walk.cursor()), (3, 40));
    }

    #[test]
    fn pages_are_read_up_to_the_base_and_then_the_changes_since_it() {
        // The workspace stood at 6 when the first page was read.
        let mut walk = SnapshotWalk::new(&page(3, 6, Some(3)));
        assert_eq!(walk.next_step(), Some(SnapshotStep::Page { after: 3 }));
        // This page reaches the base. The feed has moved on (it says there
        // is more), and that is for the changes to bring.
        assert_eq!(walk.page(&page(3, 9, Some(6))).unwrap(), Taken::Keep);
        assert_eq!(walk.next_step(), Some(SnapshotStep::Changes { since: 6 }));
        assert_eq!(walk.changes(&changes(3, 9, true)), Taken::Keep);
        assert_eq!(walk.next_step(), Some(SnapshotStep::Changes { since: 9 }));
        assert_eq!(walk.changes(&changes(3, 11, false)), Taken::Keep);
        assert_eq!(walk.next_step(), None);
        assert_eq!(walk.cursor(), 11);
    }

    #[test]
    fn pages_that_run_out_before_the_base_still_end_with_the_changes() {
        // Records were deleted meanwhile: the feed ends short of where the
        // workspace stood, and the deletions are in the changes since.
        let mut walk = SnapshotWalk::new(&page(1, 100, Some(40)));
        assert_eq!(walk.page(&page(1, 120, None)).unwrap(), Taken::Keep);
        assert_eq!(walk.next_step(), Some(SnapshotStep::Changes { since: 100 }));
    }

    #[test]
    fn another_generation_on_the_way_means_starting_over() {
        let mut walk = SnapshotWalk::new(&page(3, 50, Some(10)));
        assert_eq!(walk.page(&page(4, 3, None)).unwrap(), Taken::StartOver);
        assert_eq!(walk.next_step(), None);

        let mut walk = SnapshotWalk::new(&page(3, 2, Some(2)));
        assert_eq!(walk.next_step(), Some(SnapshotStep::Changes { since: 2 }));
        assert_eq!(walk.changes(&changes(4, 1, false)), Taken::StartOver);
        assert_eq!(walk.next_step(), None);
    }

    #[test]
    fn a_page_that_leads_nowhere_is_a_protocol_error() {
        let mut walk = SnapshotWalk::new(&page(3, 100, Some(5)));
        let stuck = walk.page(&page(3, 100, Some(5))).unwrap_err();
        assert!(matches!(stuck, TransportError::Protocol(_)), "{stuck:?}");
        // A last page may stand still: there is nothing after it.
        let mut walk = SnapshotWalk::new(&page(3, 100, Some(5)));
        let mut last = page(3, 100, None);
        last.next = 5;
        assert_eq!(walk.page(&last).unwrap(), Taken::Keep);
    }

    #[test]
    fn catching_up_stops_when_the_feed_stands_still_or_never_ends() {
        // A feed that claims more without moving on.
        let mut walk = SnapshotWalk::new(&page(1, 10, Some(10)));
        assert_eq!(walk.changes(&changes(1, 10, true)), Taken::Keep);
        assert_eq!(walk.next_step(), None);
        assert_eq!(walk.cursor(), 10);

        // A workspace written faster than it is read: the walk gives up
        // catching up, at a cursor that is still sound to pull from.
        let mut walk = SnapshotWalk::new(&page(1, 10, Some(10)));
        let mut cursor = 10;
        let mut reads = 0;
        while let Some(SnapshotStep::Changes { since }) = walk.next_step() {
            assert_eq!(since, cursor);
            cursor += 5;
            reads += 1;
            walk.changes(&changes(1, cursor, true));
        }
        assert_eq!(reads, CATCH_UP_PAGES);
        assert_eq!(walk.cursor(), cursor);
    }
}
