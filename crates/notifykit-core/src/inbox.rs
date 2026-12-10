use std::sync::Arc;

use notifykit_types::{Cursor, NotificationEvent};

/// One page of a user's inbox, newest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboxQuery {
    /// Only notifications older than this cursor (for "load more").
    pub before: Option<Cursor>,
    pub limit: usize,
    pub unread_only: bool,
}

impl Default for InboxQuery {
    fn default() -> Self {
        Self {
            before: None,
            limit: 20,
            unread_only: false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct InboxItem {
    pub event: Arc<NotificationEvent>,
    pub read: bool,
}
