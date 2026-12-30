(ns hive-weave.log.timbre
  "Optional: sends the log lines of hive-weave to timbre.

     (require '[hive-weave.log.timbre :as weave-timbre])
     (weave-timbre/install!)

   No other namespace of hive-weave loads this one, and hive-weave does not
   depend on timbre: the application that calls `install!` has
   com.taoensso/timbre among its own dependencies. Level, namespace filter,
   appenders and output are those of the application's timbre config.

   The oldest timbre this was tested with is 6.6.1. With an older one, a line
   that cannot be printed goes to the platform's log instead of to timbre.

   An appender with `:async? true` prints on a thread of timbre's own, so there
   a line that cannot be printed is lost without a trace."
  (:require [hive-weave.log :as log]
            [taoensso.timbre :as timbre]))

;; Copyright (C) 2026 Pedro Gomes Branquinho (BuddhiLW) <pedrogbranquinho@gmail.com>
;;
;; SPDX-License-Identifier: LicenseRef-MITNC-1.1

(defn- print-failure
  "What was thrown while timbre printed a line, or nil when `t` comes from
   elsewhere, an appender for example. Timbre wraps the first kind in an
   exception whose data names the :output-fn and the :log-data, and does so
   twice when an output function prints the message: the innermost counts."
  [t]
  (when-let [wrapper (->> (iterate ex-cause t)
                          (take-while some?)
                          ;; bounded: a chain of causes may be a circle
                          (take 32)
                          (filter #(let [data (ex-data %)]
                                     (and (contains? data :output-fn)
                                          (contains? data :log-data))))
                          last)]
    (or (ex-cause wrapper) wrapper)))

(defn- write! [{:keys [level line args throwable] ns-str :ns}]
  (try
    (timbre/log! level :p args {:?ns-str ns-str
                                :?file   nil
                                :?line   line
                                :?column nil
                                :?err    throwable})
    (catch Throwable t
      (throw (if-let [cause (print-failure t)]
               (log/unprintable cause)
               t)))))

(def sink
  "A sink for `hive-weave.log/set-sink!` that writes with timbre."
  {:enabled? (fn [level ns-str] (timbre/may-log? level ns-str))
   :write!   write!})

(defn install!
  "Send the log lines of hive-weave to timbre. Returns the sink set before."
  []
  (log/set-sink! sink))
