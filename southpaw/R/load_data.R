#' Load 101-Year Boxing Computer-Vision Bout Summary Table
#'
#' @param years Optional integer vector of years to filter.
#' @param divisions Optional character vector of weight divisions to filter.
#' @param wiki_only Logical; if TRUE keep Wikipedia championship-verified core bouts only.
#' @param data_dir Optional local directory containing `cv_bouts.parquet`.
#' @return A tibble of bout-level biomechanical metrics.
#' @export
load_cv_bouts <- function(years = NULL, divisions = NULL, wiki_only = FALSE, data_dir = NULL) {
  df <- .read_southpaw_parquet("cv_bouts.parquet", data_dir = data_dir)
  if (!is.null(years) && "year" %in% names(df)) {
    df <- dplyr::filter(df, .data$year %in% years)
  }
  if (!is.null(divisions) && "division" %in% names(df)) {
    df <- dplyr::filter(df, tolower(.data$division) %in% tolower(divisions))
  }
  if (isTRUE(wiki_only) && "is_wiki_verified" %in% names(df)) {
    df <- dplyr::filter(df, as.logical(.data$is_wiki_verified))
  }
  df
}

#' Load Round-Level (3-Minute) Boxing Computer-Vision Segments
#'
#' @param bout_ids Optional character vector of `bout_id` values to filter.
#' @param data_dir Optional local directory containing `cv_segments.parquet`.
#' @return A tibble of segment-level biomechanical metrics.
#' @export
load_cv_segments <- function(bout_ids = NULL, data_dir = NULL) {
  df <- .read_southpaw_parquet("cv_segments.parquet", data_dir = data_dir)
  if (!is.null(bout_ids) && "bout_id" %in% names(df)) {
    df <- dplyr::filter(df, .data$bout_id %in% bout_ids)
  }
  df
}

#' Aggregate Career Computer-Vision Biomechanical Fingerprints by Fighter
#'
#' @param bouts Data frame returned by [load_cv_bouts()].
#' @param min_bouts Minimum number of filmed bouts required to include a fighter.
#' @return A tibble with career averages of footwork, guard height, lean, clinch, and separation.
#' @export
load_fighter_cv_profiles <- function(bouts = NULL, min_bouts = 5L) {
  if (is.null(bouts)) bouts <- load_cv_bouts()
  side_a <- dplyr::transmute(
    bouts,
    fighter = as.character(.data$fighter_a),
    year = .data$year,
    footwork = .data$both_footwork_index,
    hands_down = .data$both_hands_down_pct,
    lean_deg = .data$both_mean_lean_deg,
    sep_torso = .data$mean_sep_torso,
    clinch_pct = .data$a_clinch_pct
  )
  side_b <- dplyr::transmute(
    bouts,
    fighter = as.character(.data$fighter_b),
    year = .data$year,
    footwork = .data$both_footwork_index,
    hands_down = .data$both_hands_down_pct,
    lean_deg = .data$both_mean_lean_deg,
    sep_torso = .data$mean_sep_torso,
    clinch_pct = .data$a_clinch_pct
  )
  long <- dplyr::bind_rows(side_a, side_b)
  long <- dplyr::filter(long, !is.na(.data$fighter), nzchar(trimws(.data$fighter)))
  long |>
    dplyr::group_by(.data$fighter) |>
    dplyr::summarise(
      n_bouts = dplyr::n(),
      first_year = min(.data$year, na.rm = TRUE),
      last_year = max(.data$year, na.rm = TRUE),
      mean_footwork = mean(.data$footwork, na.rm = TRUE),
      mean_hands_down_pct = mean(.data$hands_down, na.rm = TRUE),
      mean_lean_deg = mean(.data$lean_deg, na.rm = TRUE),
      mean_sep_torso = mean(.data$sep_torso, na.rm = TRUE),
      mean_clinch_pct = mean(.data$clinch_pct, na.rm = TRUE),
      .groups = "drop"
    ) |>
    dplyr::filter(.data$n_bouts >= min_bouts) |>
    dplyr::arrange(dplyr::desc(.data$n_bouts), .data$fighter)
}
