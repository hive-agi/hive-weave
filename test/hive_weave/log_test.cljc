(ns hive-weave.log-test
  "The logging seam: what a sink receives, that a level which is off costs
   nothing, and that a sink which fails never reaches the guarded work."
  (:require #?(:clj  [clojure.test :refer [deftest is testing use-fixtures]]
               :cljs [cljs.test :refer [deftest is testing use-fixtures]])
            [hive-weave.log :as log]
            [hive-weave.retry :as retry]
            #?@(:clj [[hive-dsl.result :as r]
                      [hive-weave.guarded :as guarded]
                      [hive-weave.heap :as heap]
                      [hive-weave.pool :as pool]
                      [hive-weave.safe :as safe]
                      [hive-weave.serializer :as serializer]
                      [hive-weave.timed :as timed]]))
  #?(:clj (:import [java.util.concurrent CountDownLatch])))

#?(:clj
   (defn- restore-sink [f]
     (let [before (log/set-sink! nil)]
       (try (f) (finally (log/set-sink! before))))))

(use-fixtures :each #?(:clj  restore-sink
                       :cljs {:after #(log/set-sink! nil)}))

(defn- collect!
  "Install a collecting sink; answers the atom of entries."
  []
  (let [entries (atom [])]
    (log/set-sink! {:write! #(swap! entries conj %)})
    entries))

;; =============================================================================
;; Entries
;; =============================================================================

(deftest an-entry-carries-level-namespace-line-args-and-exception
  (let [entries (collect!)
        ex      (ex-info "boom" {})]
    (log/debug "a" 1)
    (log/info "b")
    (log/warn ex "pool" "db" {:k "v"})
    (log/error "d" nil)
    (is (= [:debug :info :warn :error] (mapv :level @entries)))
    (is (= #{"hive-weave.log-test"} (set (map :ns @entries))))
    (is (every? pos-int? (map :line @entries)))
    (is (= [["a" 1] ["b"] ["pool" "db" {:k "v"}] ["d" nil]] (mapv :args @entries)))
    (is (= [nil nil ex nil] (mapv :throwable @entries)))
    (is (= "pool db {:k \"v\"}" (log/message (nth @entries 2))))
    (is (= "d nil" (log/message (nth @entries 3))))))

(deftest a-level-that-is-off-evaluates-nothing
  (let [entries (atom [])
        asked   (atom [])
        built   (atom 0)]
    (log/set-sink! {:enabled? (fn [level ns-str]
                                (swap! asked conj [level ns-str])
                                (= :warn level))
                    :write!   #(swap! entries conj %)})
    (log/debug "x" (swap! built inc))
    (is (= 0 @built) "the arguments of a silent call are not evaluated")
    (log/warn "x" (swap! built inc))
    (is (= 1 @built))
    (is (= [["x" 1]] (mapv :args @entries)))
    (is (= [[:debug "hive-weave.log-test"] [:warn "hive-weave.log-test"]] @asked))))

(deftest set-sink-answers-the-sink-before
  (let [write! (fn [_])]
    (is (nil? (log/set-sink! {:write! write!})))
    (is (= write! (:write! (log/set-sink! nil))))
    (is (nil? (log/set-sink! nil))))
  (is (thrown? #?(:clj AssertionError :cljs js/Error) (log/set-sink! {:enabled? any?}))))

;; =============================================================================
;; A sink that fails
;; =============================================================================

(deftest a-failing-sink-never-reaches-the-caller
  (let [fail (fn [& _] (throw (ex-info "sink down" {})))]
    (testing "write! throws; the arguments are evaluated once all the same"
      (let [built (atom 0)]
        (log/set-sink! {:write! fail})
        (is (nil? (log/warn "w" (swap! built inc))))
        (is (= 1 @built))))
    (testing "enabled? throws"
      (log/set-sink! {:enabled? fail :write! fail})
      (is (nil? (log/warn "e"))))
    (testing "an argument throws"
      (collect!)
      (is (nil? (log/warn "a" (fail)))))
    (testing "the retry ladder is unchanged"
      (log/set-sink! {:write! fail})
      (let [calls (atom 0)]
        (is (= :ok (retry/with-recovery {:timeout-ms 1000 :name "r"}
                     #(if (= 1 (swap! calls inc)) (throw (ex-info "x" {})) :ok))))))))

(deftest a-sink-that-logs-does-not-call-itself
  (let [entries (atom 0)]
    (log/set-sink! {:write! (fn [_] (swap! entries inc) (log/warn "from the sink"))})
    (log/warn "outer")
    (is (= 1 @entries))))

(deftest a-retry-is-logged-at-warn
  (let [entries (collect!)
        calls   (atom 0)]
    (retry/with-recovery {:timeout-ms 1000 :name "r"}
      #(if (= 1 (swap! calls inc)) (throw (ex-info "x" {})) :ok))
    (is (= [[:warn "hive-weave.retry"]] (mapv (juxt :level :ns) @entries)))
    (is (= {:operation "r" :error :weave/exception} (last (:args (first @entries)))))))

;; =============================================================================
;; JVM: the namespaces that log
;; =============================================================================

#?(:clj
   (defn- saturated-pool
     "[pool release!]: one worker held, queue full, :abort."
     []
     (let [p    (pool/make-pool {:name "log-test" :size 1 :queue-capacity 1 :rejection :abort})
           held (CountDownLatch. 1)]
       (dotimes [_ 2] (pool/submit! p #(.await held)))
       [p #(do (.countDown held) (pool/shutdown! p))])))

#?(:clj
   (deftest timeouts-rejections-and-failures-arrive-at-the-sink
     (let [entries (collect!)
           seen    #(let [es @entries] (reset! entries []) (mapv (juxt :ns :level) es))
           slow    #(Thread/sleep 2000)
           boom    #(throw (ex-info "boom" {}))]
       (testing "timeouts"
         (is (= :fb (safe/deref-safe (promise) 5 :fb)))
         (is (= [["hive-weave.safe" :debug]] (seen)))
         (is (r/err? (safe/safe-future-call {:timeout-ms 5} slow)))
         (is (= [["hive-weave.safe" :warn]] (seen)))
         (is (= 1 ((timed/wrap-timed (fn [_] (slow)) {:timeout-ms 5}) 1)))
         (is (= [["hive-weave.timed" :warn]] (seen))))
       (testing "a saturated pool"
         (let [[p release!] (saturated-pool)]
           (try
             (is (= :fb (pool/await! p (constantly 1) {:timeout-ms 50 :fallback :fb})))
             (is (= [["hive-weave.pool" :warn]] (seen)))
             (is (= :weave/rejected
                    (:error (guarded/guarded-await! p (constantly 1) {:timeout-ms 50}))))
             (is (= [["hive-weave.guarded" :warn]] (seen)))
             (finally (release!)))))
       (testing "a failure carries its exception"
         (is (r/err? (guarded/guarded-future-call {:timeout-ms 1000} boom)))
         (is (= "boom" (ex-message (:throwable (first @entries)))))
         (is (= [["hive-weave.guarded" :warn]] (seen))))
       (testing "a heap observer that throws"
         ;; the scheduler never gets to tick: the one tick is ours
         (let [s (heap/start-sentinel! {:interval-ms 3600000
                                        :watermarks  {:low-mark 0.0 :high-mark 0.0
                                                      :critical-mark 2.0}})]
           (try
             (heap/register-observer! s :bad (fn [& _] (boom)))
             (#'heap/on-tick! s)
             (is (= [["hive-weave.heap" :debug] ["hive-weave.heap" :warn]] (seen)))
             (finally (heap/stop-sentinel! s))))))))

#?(:clj
   (deftest guarded-work-survives-a-failing-sink
     (log/set-sink! {:write! (fn [_] (throw (StackOverflowError. "sink")))})
     (is (= :weave/timeout
            (:error (guarded/guarded-future-call {:timeout-ms 5} #(Thread/sleep 2000)))))
     (let [[p release!] (saturated-pool)]
       (try
         (is (= :fb (pool/await! p (constantly 1) {:timeout-ms 50 :fallback :fb})))
         (finally (release!))))
     (let [s (serializer/serializer {:name "log-test"})]
       (try
         (is (= :task/failed (:adt/variant (serializer/submit-and-wait! s #(throw (ex-info "x" {}))))))
         (is (= 2 (:value (serializer/submit-and-wait! s (constantly 2)))) "the worker lives on")
         (finally (serializer/close! s))))))

#?(:clj
   (deftest an-interrupt-inside-a-sink-stays-with-the-thread
     (log/set-sink! {:write! (fn [_] (throw (InterruptedException.)))})
     (log/warn "x")
     (is (true? (Thread/interrupted)) "the flag is set again, and cleared here")))

;; =============================================================================
;; JVM: the platform's log
;; =============================================================================

#?(:clj
   (defn- jul-records
     "What `f` logs through java.util.logging, the default end of System.Logger,
      under logger `ns-str`."
     [^String ns-str f]
     (let [records (atom [])
           logger  (java.util.logging.Logger/getLogger ns-str)
           handler (proxy [java.util.logging.Handler] []
                     (publish [record] (swap! records conj record))
                     (flush [])
                     (close []))]
       (.addHandler logger handler)
       (.setUseParentHandlers logger false)
       (try (f)
            (finally (.setUseParentHandlers logger true)
                     (.removeHandler logger handler)))
       @records)))

#?(:clj
   (deftest without-a-sink-lines-go-to-the-system-logger
     (let [ex  (ex-info "boom" {})
           log #(do (log/debug "off by default")
                    (log/warn ex "pool" "{0}" 1)
                    (log/error "worse"))
           shape (fn [^java.util.logging.LogRecord r]
                   [(str (.getLevel r)) (.getMessage r) (.getThrown r)])]
       (is (= [["WARNING" "pool {0} 1" ex] ["SEVERE" "worse" nil]]
              (mapv shape (jul-records "hive-weave.log-test" log))))
       (testing "and an entry the host's sink failed on arrives there"
         (log/set-sink! {:write! (fn [_] (throw (ex-info "sink down" {})))})
         (is (= 2 (count (jul-records "hive-weave.log-test" log))))))))
