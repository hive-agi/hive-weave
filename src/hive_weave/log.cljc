(ns hive-weave.log
  "Where the log lines of hive-weave go. Needs no logging library.

   By default a line goes to what the platform has: `System.Logger` on the JVM
   (the logger is named after the namespace that logs), the console on
   ClojureScript, stderr under babashka. A host sends them elsewhere with
   `set-sink!`; `hive-weave.log.timbre` is a ready-made sink for timbre.

   A sink is a map:

     :write!   (fn [entry]) - required. Writes one entry.
     :enabled? (fn [level ns-str]) - optional, default: every level is on.
               When it answers false, the arguments of the log call are not
               evaluated and no entry is made.

   An entry is a map:

     :level     :debug | :info | :warn | :error
     :ns        name of the namespace that logs, a string
     :line      line of the log call, or nil
     :args      vector of the logged values, without the exception
     :throwable the exception given as first argument, or nil

   `message` renders the :args of an entry as one string.

   A sink runs on the thread that logs, which is often one that handles a
   timeout or a rejection: a sink that does slow work hands it to a thread of
   its own. What a sink throws never reaches the caller; that entry goes to the
   platform's log instead, and so does a line logged from inside a sink.

   Work that a sink starts with `future`, `send` or a go block still counts as
   inside the sink, because Clojure hands dynamic bindings on: whatever a worker
   started that way logs through hive-weave later goes to the platform's log. So
   start the worker before `set-sink!`, or as a plain `(Thread. f)`, and let the
   sink only fill its queue. Render the entry with `message` before you queue
   it: an argument that cannot be printed would throw in the worker instead. And
   queue with `.offer`, not with `.put`: `.put` throws when the logging thread
   is interrupted, and the line then goes to the platform's log.

   When an argument cannot be evaluated or printed, one fixed line with the
   level and namespace of the call goes out instead. A sink of your own gets
   that line when it renders the arguments with `message` and lets what
   `message` throws pass; any other exception counts as a fault of the sink."
  (:require [clojure.string :as str])
  #?@(:bb   []
      :clj  [(:import [java.io PrintWriter StringWriter]
                      [java.lang System$Logger System$Logger$Level])]
      :cljs [(:require-macros [hive-weave.log])]))

;; Copyright (C) 2026 Pedro Gomes Branquinho (BuddhiLW) <pedrogbranquinho@gmail.com>
;;
;; SPDX-License-Identifier: LicenseRef-MITNC-1.1

;; =============================================================================
;; Entries
;; =============================================================================

(defn- throwable? [x]
  (instance? #?(:clj Throwable :cljs js/Error) x))

(defn- ->entry
  "The entry for `args`, logged by `call`, a map of :level, :ns and :line."
  [call args]
  (let [thrown (when (throwable? (first args)) (first args))]
    (assoc call
           :args      (if thrown (subvec args 1) args)
           :throwable thrown)))

(defn- keep-interrupt!
  "Set the thread's interrupt flag again when `t` is what consumed it: the
   caller's interrupt is not the log's to consume."
  [t]
  #?(:clj  (when (instance? InterruptedException t)
             (.interrupt (Thread/currentThread)))
     :cljs t))

(defn ^:no-doc unprintable
  "The exception that says: `t` was thrown while a logged value was printed.
   A sink that throws it, or anything it caused, gets the fixed line."
  [t]
  (keep-interrupt! t)
  (ex-info "a logged value cannot be printed" {::unprintable? true} t))

(defn- unprintable?
  "Whether `t` or one of its causes comes from `unprintable`. False when `t`
   cannot be asked: its getCause or getData may throw."
  [t]
  (try
    (boolean (some #(::unprintable? (ex-data %))
                   ;; bounded: a chain of causes may be a circle
                   (take 32 (take-while some? (iterate ex-cause t)))))
    (catch #?(:clj Throwable :cljs :default) _
      false)))

(defn message
  "The :args of `entry` as one string, separated by spaces: strings as they
   are, everything else printed readably. Throws when one cannot be printed; a
   sink lets that pass, and gets a fixed line instead."
  [entry]
  (try
    (str/join " " (map #(if (string? %) % (pr-str %)) (:args entry)))
    (catch #?(:clj Throwable :cljs :default) t
      (throw (unprintable t)))))

(defn- unreadable-entry
  "What goes out instead of a line that cannot be evaluated or printed."
  [call]
  (->entry call ["a log line could not be evaluated or printed"]))

#?(:clj
   (defn- print-throwable
     "Print `t` to nowhere: throws when it cannot be printed."
     [t]
     (try
       #?(:bb  (str t)
          :clj (.printStackTrace ^Throwable t (PrintWriter. (StringWriter.))))
       (catch Throwable e
         (throw (unprintable e))))))

;; =============================================================================
;; The platform's log
;; =============================================================================

#?(:bb  nil
   :clj (def ^:private system-levels
          {:debug System$Logger$Level/DEBUG
           :info  System$Logger$Level/INFO
           :warn  System$Logger$Level/WARNING
           :error System$Logger$Level/ERROR}))

#?(:bb  nil
   :clj (defn- system-logger
          ^System$Logger [^String ns-str]
          (System/getLogger ns-str)))

(defn- platform-write!
  [{:keys [level throwable] ns-str :ns :as entry}]
  #?(:bb   (binding [*out* *err*]
             (println (str (str/upper-case (name level)) " [" ns-str "] "
                           (message entry)
                           (when throwable (str " | " (print-throwable throwable))))))
     :clj  (do
             ;; java.util.logging drops a record whose exception cannot be printed
             (some-> throwable print-throwable)
             (.log (system-logger ns-str)
                   ^System$Logger$Level (system-levels level)
                   ^String (message entry)
                   ^Throwable throwable))
     :cljs (let [write (case level
                         :debug js/console.debug
                         :info  js/console.info
                         :warn  js/console.warn
                         js/console.error)
                 text  (str "[" ns-str "] " (message entry))]
             (if throwable
               (.call write js/console text throwable)
               (.call write js/console text)))))

(def ^:private platform-sink
  {:enabled? #?(:bb   (fn [level _ns-str] (not= :debug level))
                :clj  (fn [level ns-str]
                        (.isLoggable (system-logger ns-str)
                                     ^System$Logger$Level (system-levels level)))
                :cljs (constantly true))
   :write!   platform-write!})

;; =============================================================================
;; The active sink
;; =============================================================================

(defonce ^:private active-sink
  ;; nil: the platform's log
  (atom nil))

(def ^:private ^:dynamic *in-sink*
  "True while a sink runs: a line logged from inside it goes to the platform's
   log, so a sink that uses hive-weave cannot call itself without end."
  false)

(defn set-sink!
  "Send every log line of hive-weave to `sink` (see the ns docstring), or back
   to the platform's log when `sink` is nil. Returns the sink set before, nil
   for the platform's log, so it can be put back."
  [sink]
  {:pre [(or (nil? sink) (ifn? (:write! sink)))]}
  (first (reset-vals! active-sink
                      (when sink
                        (merge {:enabled? (constantly true)} sink)))))

(defn- offer!
  "Give `sink` the delayed `entry` when the level of `call` is on. Answers
   :done, :unprintable when a logged value could not be printed, or :failed
   when anything else threw. An interrupt flag that is set before stays set,
   also when the sink consumes it without a word."
  [{:keys [enabled? write!]} call entry]
  (let [interrupted? #?(:clj  (.isInterrupted (Thread/currentThread))
                        :cljs false)]
    (try
      (when (enabled? (:level call) (:ns call))
        (write! @entry))
      :done
      (catch #?(:clj Throwable :cljs :default) t
        (keep-interrupt! t)
        (if (unprintable? t) :unprintable :failed))
      (finally
        (when interrupted?
          #?(:clj  (.interrupt (Thread/currentThread))
             :cljs nil))))))

(defn- offer-line!
  "`offer!`, and once more with the fixed line when `entry` cannot be printed.
   Answers nil when `sink` is done, else the delayed entry for the next one."
  [sink call entry]
  (case (offer! sink call entry)
    :done        nil
    :failed      entry
    :unprintable (let [fixed (delay (unreadable-entry call))]
                   (case (offer! sink call fixed)
                     :done        nil
                     :failed      fixed
                     ;; it cannot print the fixed line either: the fault is the
                     ;; sink's own, not that of a logged value
                     :unprintable entry))))

(defn ^:no-doc log!
  "What the level macros expand to. `args-fn` answers the vector of logged
   values and runs at most once. Never throws; returns nil."
  [level ns-str line args-fn]
  (let [sink  (or (when-not *in-sink* @active-sink) platform-sink)
        call  {:level level :ns ns-str :line line}
        entry (delay (try
                       (->entry call (args-fn))
                       (catch #?(:clj Throwable :cljs :default) t
                         (keep-interrupt! t)
                         (unreadable-entry call))))]
    (binding [*in-sink* true]
      (when-let [undelivered (offer-line! sink call entry)]
        (when-not (identical? sink platform-sink)
          (offer-line! platform-sink call undelivered))))
    nil))

;; =============================================================================
;; Log calls: (warn "pool" name "rejected") or (warn ex "pool" name "failed")
;; =============================================================================

#?(:clj
   (defn- log-form
     [level form env args]
     `(log! ~level
            ~(str (or (-> env :ns :name) (ns-name *ns*)))
            ~(:line (meta form))
            (fn [] [~@args]))))

#?(:clj
   (defmacro debug
     "Log `args` at :debug. An exception given first becomes the :throwable."
     [& args]
     (log-form :debug &form &env args)))

#?(:clj
   (defmacro info
     "Log `args` at :info. An exception given first becomes the :throwable."
     [& args]
     (log-form :info &form &env args)))

#?(:clj
   (defmacro warn
     "Log `args` at :warn. An exception given first becomes the :throwable."
     [& args]
     (log-form :warn &form &env args)))

#?(:clj
   (defmacro error
     "Log `args` at :error. An exception given first becomes the :throwable."
     [& args]
     (log-form :error &form &env args)))
