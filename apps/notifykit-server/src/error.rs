//! [`RunError`]: why [`run`](crate::run) stopped.

use std::{error::Error, fmt};

use notifykit::BoxError;

/// Why [`run`](crate::run) stopped: a bad argument or configuration, a
/// backend or listener that could not start, a failed `check-push`.
///
/// Its `Debug` form is its message followed by its causes, on one line, so
/// a `main` returning it prints a readable error rather than a struct or a
/// quoted string. `{:#?}` shows the structure.
pub struct RunError(BoxError);

impl From<BoxError> for RunError {
    fn from(err: BoxError) -> Self {
        Self(err)
    }
}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl fmt::Debug for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            return f.debug_tuple("RunError").field(&self.0).finish();
        }
        let mut text = self.0.to_string();
        let mut source = self.0.source();
        while let Some(cause) = source {
            let cause_text = cause.to_string();
            // Many errors already put their cause in their own message.
            if !text.contains(&cause_text) {
                text.push_str(": ");
                text.push_str(&cause_text);
            }
            source = cause.source();
        }
        f.write_str(&text)
    }
}

impl Error for RunError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.0.source()
    }
}

#[cfg(test)]
mod tests {
    use figment::{Figment, providers::Serialized};

    use super::*;
    use crate::Config;

    /// A message, and the error it was caused by.
    #[derive(Debug)]
    struct Caused(&'static str, std::io::Error);

    impl fmt::Display for Caused {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.0)
        }
    }

    impl Error for Caused {
        fn source(&self) -> Option<&(dyn Error + 'static)> {
            Some(&self.1)
        }
    }

    fn debug(err: impl Into<BoxError>) -> String {
        format!("{:?}", RunError::from(err.into()))
    }

    #[test]
    fn a_message_prints_as_written() {
        let usage = "unexpected argument \"--bogus\"\n\nUsage: notifykit-server";
        assert_eq!(debug(usage), usage);
    }

    #[test]
    fn causes_follow_the_message_once() {
        let refused = || std::io::Error::other("connection refused");
        assert_eq!(
            debug(Caused("could not connect", refused())),
            "could not connect: connection refused"
        );
        assert_eq!(
            debug(Caused("could not connect: connection refused", refused())),
            "could not connect: connection refused"
        );
    }

    #[test]
    fn a_bad_setting_names_the_key_not_the_struct() {
        let err = Figment::from(Serialized::defaults(Config::default()))
            .merge(Serialized::default("listen", "notanaddr"))
            .extract::<Config>()
            .map_err(Box::new)
            .expect_err("an invalid listen address is rejected");
        let text = debug(err);
        assert!(text.contains("invalid socket address syntax"), "{text}");
        assert!(text.contains("listen"), "{text}");
        assert!(!text.contains("Tag("), "{text}");
    }

    #[test]
    fn alternate_debug_shows_the_structure() {
        assert!(format!("{:#?}", RunError::from(BoxError::from("boom"))).starts_with("RunError("));
    }

    #[test]
    fn run_can_be_spawned() {
        fn is_send<T: Send + 'static>(_: &T) {}
        is_send(&crate::run(crate::Backends::builtin()));
    }
}
