#' Resolve local southpawdata directory or user cache
#'
#' @param data_dir Optional explicit directory path containing Parquet files.
#' @return Character path to the data/cache directory.
#' @export
southpaw_data_dir <- function(data_dir = NULL) {
  if (!is.null(data_dir) && nzchar(data_dir)) {
    return(normalizePath(data_dir, winslash = "/", mustWork = FALSE))
  }
  env_dir <- Sys.getenv("SOUTHPAW_DATA_DIR", unset = "")
  if (nzchar(env_dir) && dir.exists(env_dir)) {
    return(normalizePath(env_dir, winslash = "/", mustWork = FALSE))
  }
  candidates <- c(
    file.path(getwd(), "southpawdata"),
    file.path(dirname(getwd()), "southpawdata"),
    "C:/dev/southpawverse/southpawdata"
  )
  for (cand in candidates) {
    if (dir.exists(cand)) {
      return(normalizePath(cand, winslash = "/", mustWork = FALSE))
    }
  }
  cache_dir <- tools::R_user_dir("southpaw", which = "cache")
  if (!dir.exists(cache_dir)) dir.create(cache_dir, recursive = TRUE)
  normalizePath(cache_dir, winslash = "/", mustWork = FALSE)
}

#' Clear cached Parquet files downloaded by southpaw
#'
#' @export
clear_southpaw_cache <- function() {
  cache_dir <- tools::R_user_dir("southpaw", which = "cache")
  if (dir.exists(cache_dir)) {
    files <- list.files(cache_dir, pattern = "\\.parquet$", full.names = TRUE)
    if (length(files) > 0) unlink(files)
    cli::cli_alert_success("Cleared {length(files)} cached southpaw Parquet file{?s}.")
  }
  invisible(TRUE)
}

.read_southpaw_parquet <- function(filename, tag = "cv-v1", repo = "peteowen1/southpawverse", data_dir = NULL) {
  dir_path <- southpaw_data_dir(data_dir)
  local_path <- file.path(dir_path, filename)
  if (!file.exists(local_path)) {
    if (!requireNamespace("piggyback", quietly = TRUE)) {
      cli::cli_abort(c(
        "File {.file {local_path}} not found locally.",
        "i" = "Run {.code python scripts/sync_from_forensics.py} or install {.pkg piggyback} to fetch from GitHub Releases ({repo}@{tag})."
      ))
    }
    if (!dir.exists(dir_path)) dir.create(dir_path, recursive = TRUE)
    piggyback::pb_download(file = filename, repo = repo, tag = tag, dest = dir_path)
  }
  tibble::as_tibble(arrow::read_parquet(local_path))
}
