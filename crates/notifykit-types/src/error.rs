/// A notification or identity failed validation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ValidationError {
    #[error("{field} is required")]
    Missing { field: &'static str },

    #[error("{field} must be between 1 and {max} characters")]
    Length { field: &'static str, max: usize },

    #[error("{field} contains invalid character {ch:?}")]
    InvalidChar { field: &'static str, ch: char },

    #[error("target.ids must contain between 1 and {max} user ids")]
    TargetSize { max: usize },

    #[error("payload is not serializable to JSON: {0}")]
    Payload(String),

    #[error("{field}: {reason}")]
    Channel { field: &'static str, reason: String },

    /// External delivery is retried until it succeeds, so it needs the
    /// notification stored.
    #[error("channels need delivery_mode \"durable\"")]
    ChannelsNeedDurable,
}
