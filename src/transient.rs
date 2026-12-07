//! Which database errors are worth retrying.

/// Whether a database error may succeed if tried again: a lost or refused connection, too few
/// resources, an operator shutdown, a serialisation failure, a deadlock, a lock timeout or a
/// statement timeout.
/// Anything else (a constraint, a type, a syntax error) will fail the same way again.
pub fn is_transient(e: &tokio_postgres::Error) -> bool {
    match e.code() {
        Some(code) => {
            let s = code.code();
            s.starts_with("08")
                || s.starts_with("53")
                || s.starts_with("57P")
                || matches!(s, "40001" | "40002" | "40003" | "40P01" | "55P03" | "57014")
        }
        None => {
            e.is_closed() || std::error::Error::source(e).is_some_and(|s| s.is::<std::io::Error>())
        }
    }
}
