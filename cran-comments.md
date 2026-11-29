## Resubmission

This is a resubmission of pubsubr 1.0.3, addressing the review comments on
that submission:

* Software names in the Description are in single quotes ('R', 'Python').
* The `\value` section was added to `message-constants.Rd`
  (`MESSAGE_FORMAT_VERSION`, `SUPPORTED_MESSAGE_VERSIONS`,
  `MESSAGE_MAGIC_NUMBER`).
* The default storage directory is no longer the working directory. It is
  `PUBSUB_HOME` if set, otherwise `/dev/shm/pubsub` on Linux (a tmpfs, the
  standard in-memory temporary file system), otherwise a folder in the system
  temporary directory. If none exists, the package stops with an error asking
  the user to set `PUBSUB_HOME`.

The version was bumped from 1.0.3 to 1.0.4 for the resubmission.

## Test environments

* Local: Ubuntu 26.04 (WSL2), R 4.6.2
* GitHub Actions: ubuntu-latest and macos-latest, R release

## R CMD check results

0 errors | 0 warnings | 1 note

* NOTE (expected on CRAN's incoming check): "New submission".
* NOTE: "Compilation used the following non-portable flag(s):
  '-mno-omit-leaf-frame-pointer'". This comes from the Debian/Ubuntu R build
  configuration, not from the package.

## Notes for the reviewer

* The package relies on FIFO named pipes and `/dev/shm`, so `DESCRIPTION` has
  `OS_type: unix`.
* `src/sigterm.c` is adapted from the 'sigterm' package (Apache License 2.0,
  Aaron Jacobs), which is not on CRAN. It is embedded instead of used as a
  dependency; the author is listed as `ctb`/`cph` in `Authors@R`, and the
  license text is in `inst/licenses/` with a notice in `inst/COPYRIGHTS`.
* Examples and tests only write under `tempdir()`; nothing is written to
  `/dev/shm` or the user's home directory. Tests that fork a process are
  skipped on CRAN.
