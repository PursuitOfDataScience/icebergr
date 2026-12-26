# Servers, filesystems and clocks that misbehave, from tests/faults. They run on
# Linux, where ICEBERGR_TEST_FAULTS names that directory: the `engines` job in CI.

fault <- function(file) {
  dir <- Sys.getenv("ICEBERGR_TEST_FAULTS")
  testthat::skip_if(!nzchar(dir), "ICEBERGR_TEST_FAULTS is not set")
  file.path(dir, file)
}

# Start one of the Python servers and return its address. It ends with the test.
local_fault_server <- function(script, ..., env = parent.frame()) {
  log <- withr::local_tempfile(.local_envir = env)
  command <- shQuote(c(Sys.getenv("ICEBERGR_TEST_PYTHON", "python3"), "-I", fault(script), "0", ...))
  pid <- system(paste(paste(command, collapse = " "), ">", shQuote(log), "2>&1 & echo $!"), intern = TRUE)
  withr::defer(tools::pskill(as.integer(pid)), envir = env)
  # It prints its port once it listens.
  deadline <- Sys.time() + 20
  while (!length(port <- grep("^[0-9]+$", readLines(log, warn = FALSE), value = TRUE))) {
    if (Sys.time() > deadline) stop("the server did not start: ", paste(readLines(log), collapse = "\n"))
    Sys.sleep(0.05)
  }
  paste0("http://127.0.0.1:", port[[1L]])
}

# Ask one of the servers something, or tell it what to do from now on.
ask <- function(server, ...) {
  con <- url(paste0(server, "/", ...))
  on.exit(close(con))
  readLines(con, warn = FALSE)
}

# Compile one of the libraries that stand between a process and the C library, and
# return the environment variables that put it there.
local_shim <- function(source, ..., env = parent.frame()) {
  library <- withr::local_tempfile(fileext = ".so", .local_envir = env)
  status <- system2("cc", shQuote(c("-shared", "-fPIC", "-o", library, fault(source), "-ldl")))
  stopifnot(status == 0)
  c(paste0("LD_PRELOAD=", library), ...)
}
