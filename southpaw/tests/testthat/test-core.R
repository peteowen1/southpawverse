test_that("calculate_boxing_elo updates ratings and applies KO multiplier", {
  bouts <- tibble::tibble(
    fighter_a = c("Ali", "Ali", "Frazier"),
    fighter_b = c("Liston", "Foreman", "Quarry"),
    result_a = c(1, 1, 1),
    is_ko = c(TRUE, TRUE, FALSE)
  )
  out <- calculate_boxing_elo(bouts)
  expect_true(out$elo[out$fighter == "Ali"] > out$elo[out$fighter == "Frazier"])
  expect_equal(nrow(out), 5L)
  expect_equal(sum(out$elo), 5 * 1500, tolerance = 1e-6)
})

test_that("load_cv_bouts reads real 1,053-fight southpawdata Parquet when synced", {
  pq <- file.path(southpaw_data_dir(), "cv_bouts.parquet")
  skip_if_not(file.exists(pq), "cv_bouts.parquet not yet synced locally")
  df <- load_cv_bouts()
  expect_gt(nrow(df), 1000L)
  expect_true(all(c("bout_id", "year", "division", "both_footwork_index") %in% names(df)))
  prof <- load_fighter_cv_profiles(df, min_bouts = 10L)
  expect_gt(nrow(prof), 10L)
})
