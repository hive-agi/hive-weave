(ns hive-weave.log.timbre
  "Optional: sends the log lines of hive-weave to timbre.

     (require '[hive-weave.log.timbre :as weave-timbre])
     (weave-timbre/install!)

   No other namespace of hive-weave loads this one, and hive-weave does not
   depend on timbre: the application that calls `install!` has
   com.taoensso/timbre among its own dependencies. Level, namespace filter,
   appenders and output are those of the application's timbre config."
  (:require [hive-weave.log :as log]
            [taoensso.timbre :as timbre]))

;; Copyright (C) 2026 Pedro Gomes Branquinho (BuddhiLW) <pedrogbranquinho@gmail.com>
;;
;; SPDX-License-Identifier: LicenseRef-MITNC-1.1

(def sink
  "A sink for `hive-weave.log/set-sink!` that writes with timbre."
  {:enabled? (fn [level ns-str] (timbre/may-log? level ns-str))
   :write!   (fn [{:keys [level line args throwable] ns-str :ns}]
               (timbre/log! level :p args {:?ns-str ns-str
                                           :?file   nil
                                           :?line   line
                                           :?column nil
                                           :?err    throwable}))})

(defn install!
  "Send the log lines of hive-weave to timbre. Returns the sink set before."
  []
  (log/set-sink! sink))
