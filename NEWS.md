# pubsubr 1.0.4

* Resubmission addressing CRAN review comments:
  * Software names in the DESCRIPTION are in single quotes.
  * `MESSAGE_FORMAT_VERSION`, `SUPPORTED_MESSAGE_VERSIONS` and
    `MESSAGE_MAGIC_NUMBER` now have a `\value` section in their documentation.
  * The default storage directory no longer falls back to the working
    directory. If no temporary directory is found, the package stops with an
    error asking the user to set `PUBSUB_HOME`.

# pubsubr 1.0.3

* Fix the invalid file URI reported by CRAN: the README now links to
  `LICENSE.md` with an absolute URL, since that file is not part of the
  package tarball.

# pubsubr 1.0.2

* First CRAN release. The version is 1.0.2 and not 1.0.0 because pubsubr is
  versioned in sync with the Python library 'formix-pubsub' (see the
  "Versioning" section of the README).
* Serverless publish-subscribe messaging between local processes, built on
  kernel FIFO named pipes and the shared-memory filesystem, with no broker.
* Topics with `=` (one word) and `+` (one or more words) wildcards.
* `subscribe()` exits gracefully on SIGINT and SIGTERM. SIGTERM is caught by a
  small C handler adapted from the 'sigterm' package (Apache License 2.0),
  embedded because that package is not on CRAN.
* Uses the same on-disk and wire formats as the Python library
  'formix-pubsub', so R and Python processes can exchange messages.
* Unix-like systems only (`OS_type: unix`).
