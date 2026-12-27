(ns hive-weave.budget
  "Unit-agnostic budget gate. 1 permit = 1 unit; caller picks the unit
   (bytes/MiB/slots/etc). Saturation policy: block up to :timeout-ms,
   then (r/err :budget/timeout ...).

   ClojureScript: the JVM Semaphore is replaced by the platform atom-semaphore
   and acquisition is synchronous (single-threaded node has no real
   contention). The future-based byte-fork-join runs workloads sequentially
   on cljs; the :timeout-ms admission budget is therefore advisory there."
  (:require [hive-dsl.result :as r]
            [hive-weave.budget.schema :as schema]
            [hive-weave.platform :as platform]
            [malli.core :as m])
  #?(:clj (:import [java.util.concurrent Semaphore TimeUnit])))

;; Copyright (C) 2026 Pedro Gomes Branquinho (BuddhiLW) <pedrogbranquinho@gmail.com>
;;
;; SPDX-License-Identifier: LicenseRef-MITNC-1.1

(defprotocol IBudgetGate
  (-acquire [g cost timeout-ms]
    "Reserve cost units. Returns Result. On ok, caller MUST -release the same cost.")
  (-release [g cost]
    "Release cost units. Call exactly once per successful -acquire.")
  (-stats [g]
    "Snapshot: {:name :capacity :unit :inflight :available :queued
                :admitted-total :rejected-total :timeout-ms}."))

(defrecord ByteBudgetGate
  [name capacity unit timeout-ms semaphore
   inflight queued admitted-total rejected-total])

(defn- over-capacity-err [g cost]
  (swap! (:rejected-total g) inc)
  (r/err :budget/over-capacity
         {:name      (:name g)
          :capacity  (:capacity g)
          :unit      (:unit g)
          :requested cost}))

(defn- timeout-err [g cost]
  (r/err :budget/timeout
         {:name       (:name g)
          :capacity   (:capacity g)
          :unit       (:unit g)
          :requested  cost
          :inflight   @(:inflight g)
          :timeout-ms (:timeout-ms g)}))

(extend-type ByteBudgetGate
  IBudgetGate
  (-acquire [g cost timeout-ms]
    (let [sem      (:semaphore g)
          capacity (:capacity g)
          cost     (int cost)
          tms      (int (or timeout-ms (:timeout-ms g)))]
      (cond
        (or (not (pos? cost)) (> cost capacity))
        (over-capacity-err g cost)

        :else
        (do
          (swap! (:queued g) inc)
          (try
            (if #?(:clj  (.tryAcquire ^Semaphore sem cost tms TimeUnit/MILLISECONDS)
                   :cljs (platform/sem-try-acquire! sem cost))
              (do
                (swap! (:inflight g) + cost)
                (swap! (:admitted-total g) inc)
                (r/ok cost))
              (timeout-err g cost))
            (finally
              (swap! (:queued g) dec)))))))

  (-release [g cost]
    (let [sem  (:semaphore g)
          cost (int cost)]
      (swap! (:inflight g) - cost)
      #?(:clj  (.release ^Semaphore sem cost)
         :cljs (platform/sem-release! sem cost))
      nil))

  (-stats [g]
    (let [sem (:semaphore g)]
      {:name           (:name g)
       :capacity       (:capacity g)
       :unit           (:unit g)
       :inflight       @(:inflight g)
       :available      #?(:clj (.availablePermits ^Semaphore sem) :cljs (platform/sem-available sem))
       :queued         @(:queued g)
       :queue-length   #?(:clj (.getQueueLength ^Semaphore sem) :cljs (platform/sem-queue-length sem))
       :admitted-total @(:admitted-total g)
       :rejected-total @(:rejected-total g)
       :timeout-ms     (:timeout-ms g)})))

(defn byte-budget-gate
  "Options: :capacity (required), :unit (default :mib), :timeout-ms (30000),
   :name (\"byte-budget-gate\"), :fair? (true)."
  [{:keys [capacity unit timeout-ms name fair?]
    :or   {unit :mib timeout-ms 30000 name "byte-budget-gate" fair? true}}]
  (assert (and (integer? capacity) (pos? capacity))
          "byte-budget-gate requires positive :capacity")
  (->ByteBudgetGate name capacity unit timeout-ms
                    #?(:clj  (Semaphore. (int capacity) (boolean fair?))
                       :cljs (platform/make-semaphore capacity))
                    (atom 0) (atom 0) (atom 0) (atom 0)))

(defn byte-gate-stats [g] (-stats g))

(defn with-budget
  "Acquire cost units, run thunk, release. Returns Result.
   Errors: :budget/over-capacity, :budget/timeout, :budget/execution-failed."
  ([g cost thunk]
   (with-budget g cost nil thunk))
  ([g cost timeout-ms thunk]
   (let [acq (-acquire g cost (or timeout-ms (:timeout-ms g) 30000))]
     (if (r/ok? acq)
       (try
         (r/ok (thunk))
         (catch #?(:clj Exception :cljs :default) e
           (r/err :budget/execution-failed
                  {:name    (:name g)
                   :message (ex-message e)
                   :class   (platform/ex-class-name e)}))
         (finally
           (-release g cost)))
       acq))))

(defn with-byte-budget [g cost thunk] (with-budget g cost thunk))

;; --- byte-fork-join ---

(defrecord Workload [key thunk cost fallback])
(defrecord Submission [workload future])

(defn ->workload
  "Parse [k thunk cost] or [k thunk cost fallback] into a Workload."
  [task]
  (let [n (count task)]
    (cond
      (= n 3) (->Workload (nth task 0) (nth task 1) (nth task 2) nil)
      (= n 4) (->Workload (nth task 0) (nth task 1) (nth task 2) (nth task 3))
      :else
      (throw (ex-info "byte-fork-join task must be [k thunk cost] or [k thunk cost fallback]"
                      {:task task :count n})))))

(defn ->deadline [total-ms]
  (+ (platform/now-ms) total-ms))

(defn remaining-ms [deadline]
  (max 0 (- deadline (platform/now-ms))))

(defn resolve-outcome
  "Map an awaited outcome onto [key value-or-fallback]. Total fn."
  [{:keys [key fallback]} outcome]
  (cond
    (= outcome ::timed-out)               [key fallback]
    (and (map? outcome) (r/ok? outcome))  [key (:ok outcome)]
    (and (map? outcome) (r/err? outcome)) [key fallback]
    :else                                 [key outcome]))

#?(:clj
   (defn submit-workload [gate workload]
     (->Submission workload
                   (future (with-budget gate (:cost workload) (:thunk workload))))))

#?(:clj
   (defn await-outcome [submission deadline]
     (deref (:future submission) (remaining-ms deadline) ::timed-out)))

#?(:clj
   (defn cancel-if-timed-out [submission outcome]
     (when (= outcome ::timed-out)
       (future-cancel (:future submission)))
     outcome))

#?(:clj
   (defn collect-submission [submission deadline]
     (->> (await-outcome submission deadline)
          (cancel-if-timed-out submission)
          (resolve-outcome (:workload submission)))))

(defn byte-fork-join
  "Concurrent dispatch under one IBudgetGate. Tasks: [k thunk cost] or
   [k thunk cost fallback]. Returns {k result-or-fallback}.

   Options: :gate (required), :total-ms (default 30000).

   ClojureScript: single-threaded — workloads run sequentially under the
   gate; :total-ms is advisory."
  [{:keys [gate total-ms] :or {total-ms 30000}} & tasks]
  (assert gate "byte-fork-join requires :gate (an IBudgetGate impl)")
  (let [workloads (mapv ->workload tasks)]
    #?(:clj
       (let [submissions (mapv #(submit-workload gate %) workloads)
             deadline    (->deadline total-ms)]
         (into {} (map #(collect-submission % deadline)) submissions))
       :cljs
       (into {}
             (map (fn [wl]
                    (resolve-outcome wl (with-budget gate (:cost wl) (:thunk wl)))))
             workloads))))

;; --- Contracts ---

(def GateSchema
  "Any IBudgetGate implementation."
  [:fn {:error/message "IBudgetGate"} #(satisfies? IBudgetGate %)])

#?(:clj
   (def ^:private SubmissionSchema
     [:and [:fn {:error/message "Submission record"} #(instance? Submission %)]
      schema/Submission]))

(def ^:private ForkJoinOpts
  [:map
   [:gate GateSchema]
   [:total-ms {:optional true} nat-int?]])

(m/=> byte-budget-gate [:=> [:cat schema/GateOpts] GateSchema])
(m/=> byte-gate-stats [:=> [:cat GateSchema] schema/GateStats])
(m/=> with-budget [:function
                   [:=> [:cat GateSchema schema/Cost ifn?] schema/BudgetResult]
                   [:=> [:cat GateSchema schema/Cost schema/TimeoutMs ifn?] schema/BudgetResult]])
(m/=> with-byte-budget [:=> [:cat GateSchema schema/Cost ifn?] schema/BudgetResult])
(m/=> ->workload [:=> [:cat schema/Task] schema/Workload])
(m/=> ->deadline [:=> [:cat :int] schema/Deadline])
(m/=> remaining-ms [:=> [:cat schema/Deadline] nat-int?])
(m/=> resolve-outcome [:=> [:cat schema/OutcomeSource :any] schema/Outcome])
#?(:clj
   (do
     (m/=> submit-workload [:=> [:cat GateSchema schema/Workload] SubmissionSchema])
     (m/=> await-outcome [:=> [:cat SubmissionSchema schema/Deadline] :any])
     (m/=> cancel-if-timed-out [:=> [:cat SubmissionSchema :any] :any])
     (m/=> collect-submission [:=> [:cat SubmissionSchema schema/Deadline] schema/Outcome])))
(m/=> byte-fork-join [:=> [:cat ForkJoinOpts [:* schema/Task]] [:map-of :any :any]])

;; Protocol methods (registered for discovery/instrumentation; impls above).
(m/=> -acquire [:=> [:cat GateSchema [:maybe schema/Cost] schema/TimeoutMs] schema/AcquireResult])
(m/=> -release [:=> [:cat GateSchema [:maybe schema/Cost]] :nil])
(m/=> -stats [:=> [:cat GateSchema] schema/GateStats])
