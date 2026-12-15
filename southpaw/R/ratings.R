#' Sequential Boxing Elo Rating System with KO/TKO Margin Multiplier
#'
#' Computes chronological fighter Elo ratings from a bout ledger with columns
#' `fighter_a`, `fighter_b`, `result_a` (1 = A win, 0.5 = draw, 0 = B win),
#' and optional `is_ko` (logical finish bonus).
#'
#' @param bouts Data frame ordered chronologically.
#' @param k Base K-factor (default 32).
#' @param ko_mult Multiplier applied to K on KO/TKO stoppages (default 1.25).
#' @param init_elo Starting rating for debut fighters (default 1500).
#' @return A tibble of final fighter ratings sorted descending.
#' @export
calculate_boxing_elo <- function(bouts, k = 32, ko_mult = 1.25, init_elo = 1500) {
  req <- c("fighter_a", "fighter_b", "result_a")
  missing_cols <- setdiff(req, names(bouts))
  if (length(missing_cols) > 0) {
    cli::cli_abort("Missing required columns: {.val {missing_cols}}")
  }
  ratings <- new.env(hash = TRUE, parent = emptyenv())
  counts <- new.env(hash = TRUE, parent = emptyenv())
  has_ko <- "is_ko" %in% names(bouts)

  get_r <- function(f) if (exists(f, envir = ratings, inherits = FALSE)) get(f, envir = ratings, inherits = FALSE) else init_elo
  inc_n <- function(f) {
    cur <- if (exists(f, envir = counts, inherits = FALSE)) get(f, envir = counts, inherits = FALSE) else 0L
    assign(f, cur + 1L, envir = counts)
  }

  for (i in seq_len(nrow(bouts))) {
    fa <- as.character(bouts$fighter_a[[i]])
    fb <- as.character(bouts$fighter_b[[i]])
    sa <- as.numeric(bouts$result_a[[i]])
    ra <- get_r(fa)
    rb <- get_r(fb)
    ea <- 1 / (1 + 10^((rb - ra) / 400))
    ko_flag <- has_ko && isTRUE(as.logical(bouts$is_ko[[i]])) && sa != 0.5
    k_eff <- if (ko_flag) k * ko_mult else k
    assign(fa, ra + k_eff * (sa - ea), envir = ratings)
    assign(fb, rb + k_eff * ((1 - sa) - (1 - ea)), envir = ratings)
    inc_n(fa)
    inc_n(fb)
  }

  fighters <- ls(ratings)
  tibble::tibble(
    fighter = fighters,
    elo = vapply(fighters, function(f) get(f, envir = ratings, inherits = FALSE), numeric(1)),
    bouts = vapply(fighters, function(f) get(f, envir = counts, inherits = FALSE), integer(1))
  ) |>
    dplyr::arrange(dplyr::desc(.data$elo))
}
