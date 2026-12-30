# Changelog

Releases are tagged `v<version>`; this file starts after 0.4.12.

## [0.5.1]

### Changed

- A sink of your own that prints the arguments itself, without
  `hive-weave.log/message`, no longer gets the fixed line when printing fails.
  That now counts as a failure of the sink: the entry goes to the platform's
  log, where a `:debug` line is silent by default. `message` now throws an
  `ex-info` whose cause is the original exception.

### Fixed

- An interrupt that is set before a log call, or that arrives while an argument
  of the line is being printed, stays with the thread that logs, with timbre
  too. Before, it could be swallowed, for example the interrupt of a caller of
  `guarded-await!` or `guarded-future-call`. It is still lost when the code that
  logs or prints wraps the `InterruptedException` in another exception, and when
  it arrives while timbre prints the data of a logged exception or while encore
  looks up the host name.
- A lazy sequence that throws while it is printed gives the fixed line, like any
  other argument that cannot be printed. Before, the line was lost.
- When a sink fails, the arguments are no longer printed a second time only to
  find out why.

## [0.5.0]

### Breaking

- hive-weave no longer depends on `com.taoensso/timbre`, so it no longer brings
  timbre and encore onto your class path. If your code uses timbre and had it
  only through hive-weave, add `com.taoensso/timbre` to your own dependencies.
- The log lines of hive-weave no longer go to timbre by default. They go to
  `System.Logger` on the JVM (without further setup: `java.util.logging`, which
  prints `:info` and above to stderr, so the `:debug` lines are silent), to the
  console on ClojureScript and to stderr under babashka. To send them to timbre
  as before, with timbre among your own dependencies, call once at startup:

  ```clojure
  (require '[hive-weave.log.timbre :as weave-timbre])
  (weave-timbre/install!)
  ```
- On the JVM hive-weave needs Java 9 or newer, for `System.Logger`.
- Take this version with a restart of a running JVM, not with a reload. A
  `(require ... :reload)` over an older version is refused because the alias
  `log` still points to timbre, and a reload that gets past this defines the
  protocols and records anew, so a resource broker created before it stops
  working.

### Added

- `hive-weave.log`: `set-sink!` sends the log lines of hive-weave anywhere. A
  sink receives the level, namespace, line, arguments and exception. A sink that
  throws does not affect the work that logged. When an argument cannot be
  evaluated or printed, a fixed line with the level and namespace goes out
  instead.
- `hive-weave.log.timbre`: the optional sink for timbre. No other namespace
  loads it.

### Changed

- `hive-weave.retry/with-recovery` logs its retry on ClojureScript too.
- `wrap-timed`, `timed-handler`, `guarded-await!` and the `:on-cancel` hook of
  the guarded calls cancel the abandoned work before they log it, so a slow log
  destination no longer keeps that work running.
