//! Bounded public listing pages, not Store scan positions.
//!
//! The Agent Server retains the real cursor. The Client learns only whether
//! another page is available. A listing is not a snapshot across pages.
use super::{Invalid, VERSION};
use crate::{
    SessionId,
    json::strict,
    store::discovery::{Item, Scope},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Position {
    listing_id: Uuid,
    page: u32,
}

impl Position {
    fn next(self) -> Result<Self, Invalid> {
        Ok(Self {
            page: self.page.checked_add(1).ok_or(Invalid)?,
            ..self
        })
    }
}

#[derive(Serialize, Deserialize)]
struct Listed {
    saved_discovery: u16,
    position: Position,
    items: Vec<Item>,
    unverified_scope: bool,
    more: bool,
}

/// Server side of a single page. Scope and limit stay fixed for the listing.
/// Independently pin the authorized connection, Store binding and lifetime.
pub struct Scan {
    position: Position,
    scope: Scope,
    limit: u32,
    after: Option<SessionId>,
}

impl Scan {
    /// Start at the beginning. Never accept a Store position from a Client.
    pub fn new(scope: Scope, limit: u32) -> Result<Self, Invalid> {
        if !scope.valid(limit) {
            return Err(Invalid);
        }
        Ok(Self {
            position: Position {
                listing_id: Uuid::new_v4(),
                page: 0,
            },
            scope,
            limit,
            after: None,
        })
    }

    /// Exact scope, exclusive Store cursor and candidate limit for the host.
    /// The cursor may identify a nonmatch. Never log or forward it.
    pub fn query(&self) -> (&Scope, Option<SessionId>, u32) {
        (&self.scope, self.after, self.limit)
    }

    /// Project one successful Store page and retain any private continuation.
    /// On Store failure discard this scan, never substitute an empty page.
    pub fn finish(
        self,
        items: Vec<Item>,
        unverified_scope: bool,
        next_after: Option<SessionId>,
    ) -> Result<(Value, Option<Continuation>), Invalid> {
        if !self
            .scope
            .page(self.after, self.limit, &items, unverified_scope, next_after)
        {
            return Err(Invalid);
        }
        let result = serde_json::to_value(Listed {
            saved_discovery: VERSION,
            position: self.position,
            items,
            unverified_scope,
            more: next_after.is_some(),
        })
        .map_err(|_| Invalid)?;
        let retained = if next_after.is_some() {
            Some(Continuation(Scan {
                position: self.position.next()?,
                after: next_after,
                ..self
            }))
        } else {
            None
        };
        Ok((result, retained))
    }
}

/// Single-use server continuation. Never serialize this state.
pub struct Continuation(Scan);

impl Continuation {
    /// After checking authorization and expiry, require the exact next request.
    pub fn resume(self, params: Value) -> Result<Scan, Invalid> {
        if params != serde_json::to_value(self.0.position).map_err(|_| Invalid)? {
            return Err(Invalid);
        }
        Ok(self.0)
    }
}

/// One checked observation. Only absence of a continuation means the end.
pub struct Page {
    /// Verified matches, or item-local problems in all-accessible scope only.
    pub items: Vec<Item>,
    /// At least one candidate could not be matched safely on this page.
    pub unverified_scope: bool,
    /// Continue on the original connection, even if there were no matches.
    pub next: Option<Pages>,
}

/// Client-side validation state. Not a Store position or authorization.
pub struct Pages {
    position: Position,
    scope: Scope,
    limit: u32,
    lower: u128,
}

impl Pages {
    /// Check page zero against the requested scope and candidate limit.
    pub fn start(scope: Scope, limit: u32, result: Value) -> Result<Page, Invalid> {
        let page: Listed = strict(result).ok_or(Invalid)?;
        let position = page.position;
        if !scope.valid(limit) || position.listing_id.is_nil() || position.page != 0 {
            return Err(Invalid);
        }
        Self {
            position,
            scope,
            limit,
            lower: 0,
        }
        .accept(page)
    }

    /// Exact parameters for the next `saved.discovery.next` request.
    pub fn request(&self) -> Value {
        serde_json::json!(self.position)
    }

    /// Validate the next page before exposing any of its items.
    pub fn push(self, result: Value) -> Result<Page, Invalid> {
        self.accept(strict(result).ok_or(Invalid)?)
    }

    fn accept(self, page: Listed) -> Result<Page, Invalid> {
        let Listed {
            saved_discovery,
            position,
            items,
            unverified_scope,
            more,
        } = page;
        if saved_discovery != VERSION
            || position != self.position
            || (more && items.is_empty() && matches!(self.scope, Scope::All))
        {
            return Err(Invalid);
        }
        let last = self
            .scope
            .rows(self.lower, self.limit, &items, unverified_scope)
            .ok_or(Invalid)?;
        // Even a filtered nonfinal page examined at least one candidate.
        // A gap consumes a distinct ID, possibly before the last visible row.
        let examined = (items.len() + usize::from(unverified_scope)).max(usize::from(more));
        let lower = last.max(self.lower.checked_add(examined as u128).ok_or(Invalid)?);
        let next = if more {
            if lower == u128::MAX {
                return Err(Invalid);
            }
            Some(Self {
                position: position.next()?,
                lower,
                ..self
            })
        } else {
            None
        };
        Ok(Page {
            items,
            unverified_scope,
            next,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_numbers_never_wrap() -> Result<(), Invalid> {
        let position = Position {
            listing_id: Uuid::new_v4(),
            page: u32::MAX - 1,
        };
        let last = position.next()?;
        assert_eq!(last.page, u32::MAX);
        assert!(last.next().is_err());
        Ok(())
    }
}
