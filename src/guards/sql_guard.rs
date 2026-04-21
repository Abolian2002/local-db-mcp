use regex::Regex;

use crate::error::AppError;

pub fn ensure_read_only(query: &str) -> Result<(), AppError> {
    let normalized = normalize(query);

    if normalized.is_empty() {
        return Err(AppError::QueryRejected("query is empty".into()));
    }

    if normalized.contains(';') {
        return Err(AppError::QueryRejected(
            "multiple statements are not allowed".into(),
        ));
    }

    if !starts_with_allowed_keyword(&normalized) {
        return Err(AppError::QueryRejected(
            "only SELECT, WITH, EXPLAIN, and SHOW are allowed".into(),
        ));
    }

    let forbidden = Regex::new(
        r"(?i)\b(insert|update|delete|drop|alter|truncate|create|grant|revoke|replace|merge|call|copy|do)\b",
    )
    .expect("valid regex");

    if forbidden.is_match(&normalized) {
        return Err(AppError::QueryRejected(
            "query contains non-read-only SQL".into(),
        ));
    }

    Ok(())
}

fn normalize(query: &str) -> String {
    query
        .lines()
        .map(|line| line.split("--").next().unwrap_or_default())
        .collect::<Vec<_>>()
        .join(" ")
        .trim()
        .to_string()
}

fn starts_with_allowed_keyword(normalized: &str) -> bool {
    let upper = normalized.trim_start().to_ascii_uppercase();
    upper.starts_with("SELECT ")
        || upper.starts_with("WITH ")
        || upper.starts_with("EXPLAIN ")
        || upper == "EXPLAIN"
        || upper.starts_with("SHOW ")
        || upper == "SHOW"
}
