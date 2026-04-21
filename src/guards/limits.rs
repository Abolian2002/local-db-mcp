use crate::error::AppError;

pub fn effective_limit(
    requested: Option<usize>,
    default_limit: usize,
    max_limit: usize,
) -> Result<usize, AppError> {
    let value = requested.unwrap_or(default_limit);
    if value == 0 {
        return Err(AppError::invalid_request("limit must be greater than 0"));
    }
    Ok(value.min(max_limit))
}
