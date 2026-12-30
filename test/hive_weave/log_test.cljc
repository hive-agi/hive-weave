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

(deftest a-line-that-cannot-be-evaluated-still-reaches-the-sink
  (let [entries (collect!)
        built   (atom 0)]
    (log/debug "a" (do (swap! built inc) (throw (ex-info "no value" {}))))
    (is (= 1 @built) "a failing argument is evaluated once")
    (is (= [[:debug "hive-weave.log-test" nil]]
           (mapv (juxt :level :ns :throwable) @entries)))
    (is (= ["a log line could not be evaluated or printed"]
           (mapv log/message @entries)))))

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

#?(:clj
   (defn- close-and-join!
     "Close serializer `s` and wait for its worker, whose last line would
      otherwise reach the sink of the next test."
     [s]
     (serializer/close! s)
     (.join ^Thread (:worker s) 5000)))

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
         (finally (close-and-join! s))))))

#?(:clj
   (defn- stopped-when-logged?
     "Run `(run task)`, where `task` sleeps until it is interrupted. Answers
      whether that interrupt came while the first line was still being written:
      a slow sink must not keep abandoned work running."
     [run]
     (let [stopped (CountDownLatch. 1)
           seen    (promise)
           ;; no blocking wait: the thread that logs may be interrupted itself
           wait    #(let [deadline (+ (System/nanoTime) 1000000000)]
                      (while (and (pos? (.getCount stopped)) (< (System/nanoTime) deadline))
                        (Thread/yield))
                      (zero? (.getCount stopped)))]
       (log/set-sink! {:write! (fn [_] (deliver seen (wait)))})
       (run (fn [& _]
              (try (Thread/sleep 10000)
                   (catch InterruptedException _ (.countDown stopped)))))
       (deref seen 5000 :nothing-logged))))

#?(:clj
   (deftest a-slow-sink-does-not-keep-abandoned-work-running
     (testing "timed wrappers"
       (is (true? (stopped-when-logged? #((timed/wrap-timed % {:timeout-ms 500}) 1))))
       (is (true? (stopped-when-logged? #((timed/timed-handler % {:timeout-ms 500}))))))
     (testing "a cleanup hook that hangs"
       (is (true? (stopped-when-logged?
                   #(guarded/guarded-future-call
                     {:timeout-ms 20 :on-cancel % :cleanup-timeout-ms 500}
                     (fn [] (Thread/sleep 5000)))))))
     (testing "a pooled task whose caller is interrupted"
       (let [p (pool/make-pool {:name "log-test" :size 1})]
         (try
           (is (true? (stopped-when-logged?
                       (fn [task]
                         (let [started (CountDownLatch. 1)
                               caller  (future (guarded/guarded-await!
                                                p
                                                #(do (.countDown started) (task))
                                                {:timeout-ms 60000}))]
                           (.await started)
                           (future-cancel caller))))))
           (finally (pool/shutdown! p)))))))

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

#?(:clj
   (deftest a-line-that-cannot-be-printed-still-goes-out
     (let [bad   (reify Object (toString [_] (throw (ex-info "no text" {}))))
           fixed "a log line could not be evaluated or printed"
           ;; [level message thrown] of each line `f` logs to the platform
           lines (fn [ns-str f]
                   (mapv (fn [^java.util.logging.LogRecord r]
                           [(str (.getLevel r)) (.getMessage r) (.getThrown r)])
                         (jul-records ns-str f)))]
       (testing "the platform's log"
         (is (= [["WARNING" fixed nil]]
                (lines "hive-weave.log-test" #(log/warn "a" bad))))
         (is (= [["SEVERE" fixed nil]]
                (lines "hive-weave.log-test"
                       #(log/error (RuntimeException. "y" (ex-info "x" {:k bad})) "a")))
             "an exception whose cause cannot be printed"))
       (testing "a sink that prints gets the fixed line itself, at any level"
         (let [printed (atom [])]
           (log/set-sink! {:write! #(swap! printed conj [(:level %) (:ns %) (log/message %)])})
           (is (= [] (lines "hive-weave.log-test" #(log/debug "a" bad))))
           (is (= [[:debug "hive-weave.log-test" fixed]] @printed))))
       (testing "a sink that always fails: the platform's log gets it"
         (log/set-sink! {:write! (fn [_] (throw (ex-info "sink down" {})))})
         (is (= [["WARNING" fixed nil]]
                (lines "hive-weave.log-test" #(log/warn "a" bad)))))
       (testing "a serializer task that fails with such a value"
         (log/set-sink! nil)
         (let [s (serializer/serializer {:name "log-test"})]
           (try
             (is (= [["WARNING" fixed nil]]
                    (lines "hive-weave.serializer"
                           #(serializer/submit-and-wait!
                             s (fn [] (throw (ex-info "x" {:k bad})))))))
             (finally (close-and-join! s))))))))

#?(:clj
   (defn- platform-lines
     "[level message thrown] of each line `f` logs to the platform's log under
      logger `ns-str`."
     [ns-str f]
     (mapv (fn [^java.util.logging.LogRecord r]
             [(str (.getLevel r)) (.getMessage r) (.getThrown r)])
           (jul-records ns-str f))))

#?(:clj
   (deftest a-lazy-seq-that-throws-gives-the-fixed-line
     (let [rows  #(map (fn [_] (throw (ex-info "row" {}))) [1])
           fixed "a log line could not be evaluated or printed"
           here  #(platform-lines "hive-weave.log-test" %)]
       (testing "the platform's log"
         (is (= [["WARNING" fixed nil]] (here #(log/warn "a" (rows)))))
         (is (= [["WARNING" fixed nil]] (here #(log/warn (ex-info "x" {:k (rows)}) "a")))))
       (testing "a sink that prints"
         (let [printed (atom [])]
           (log/set-sink! {:write! #(swap! printed conj [(:level %) (log/message %)])})
           (is (= [] (here #(log/debug "a" (rows)))))
           (is (= [[:debug fixed]] @printed))))
       (testing "a sink that prints and then fails"
         (log/set-sink! {:write! #(throw (ex-info (log/message %) {}))})
         (is (= [["WARNING" fixed nil]] (here #(log/warn "a" (rows))))))
       (testing "a serializer task that fails with one"
         (log/set-sink! nil)
         (let [s (serializer/serializer {:name "log-test"})]
           (try
             (is (= [["WARNING" fixed nil]]
                    (platform-lines "hive-weave.serializer"
                                    #(serializer/submit-and-wait!
                                      s (fn [] (throw (ex-info "x" {:k (rows)})))))))
             (finally (close-and-join! s))))))))

#?(:clj
   (deftest a-sink-that-fails-on-a-printable-line-gets-no-fixed-line
     (let [prints  (atom 0)
           value   (reify Object (toString [_] (swap! prints inc) "value"))
           offered (atom [])]
       (log/set-sink! {:write! #(do (swap! offered conj (:args %))
                                    (throw (ex-info "sink down" {})))})
       (is (= [["WARNING" "a 1" nil]]
              (platform-lines "hive-weave.log-test" #(log/warn "a" 1))))
       (is (= [["a" 1]] @offered) "offered once, as it was logged")
       (testing "and nothing is printed only to find out why the sink failed"
         (log/debug "a" value)
         (is (= 0 @prints) "no destination prints this level")
         (is (= 1 (count (platform-lines "hive-weave.log-test" #(log/warn "a" value)))))
         (is (= 1 @prints))))))

#?(:clj
   (deftest an-interrupt-while-an-argument-is-evaluated-stays-with-the-thread
     (let [entries (collect!)]
       (log/warn "a" (throw (InterruptedException.)))
       (is (true? (Thread/interrupted)) "the flag is set again, and cleared here")
       (is (= 1 (count @entries))))))

#?(:clj
   (deftest an-interrupt-while-a-line-is-printed-stays-with-the-caller
     (let [printing (CountDownLatch. 1)
           flag     (promise)
           blocks   (reify Object
                      (toString [_] (.countDown printing) (Thread/sleep 10000) "late"))
           caller   (Thread. ^Runnable
                             (fn []
                               (guarded/guarded-future-call
                                {:timeout-ms 5000 :name "log-test"}
                                #(throw (ex-info "x" {:k blocks})))
                               (deliver flag (.isInterrupted (Thread/currentThread)))))]
       (.start caller)
       (is (true? (.await printing 5 java.util.concurrent.TimeUnit/SECONDS))
           "the value is printed")
       (.interrupt caller)
       (is (true? (deref flag 5000 :no-answer))))))

#?(:clj
   (deftest an-interrupt-among-the-causes-is-not-the-threads-own
     (let [wrapped #(RuntimeException. "wrapped" (InterruptedException.))
           flag    (fn [f] (f) (Thread/interrupted))
           bad     (reify Object (toString [_] (throw (wrapped))))]
       (log/set-sink! {:write! log/message})
       (is (false? (flag #(log/debug "a" bad))) "while a value is printed")
       (is (false? (flag #(log/debug "a" (throw (wrapped))))) "while one is evaluated")
       (log/set-sink! {:write! (fn [_] (throw (wrapped)))})
       (is (false? (flag #(log/debug "a" 1))) "inside the sink"))))

#?(:clj
   (deftest a-sink-may-wrap-what-message-throws
     (let [fixed   "a log line could not be evaluated or printed"
           printed (atom [])]
       (log/set-sink! {:write! #(swap! printed conj
                                       (try (log/message %)
                                            (catch Throwable t
                                              (throw (RuntimeException. "wrapped" t)))))})
       (log/debug "a" (map (fn [_] (throw (ex-info "row" {}))) [1]))
       (is (= [fixed] @printed)))))

#?(:clj
   (deftest a-sink-that-cannot-print-any-line-leaves-the-entry-to-the-platform
     (let [bad (reify Object (toString [_] (throw (ex-info "no text" {}))))]
       (log/set-sink! {:write! (fn [_] (log/message {:args [bad]}))})
       (is (= [["WARNING" "a 1" nil]]
              (platform-lines "hive-weave.log-test" #(log/warn "a" 1)))))))

#?(:clj
   (deftest a-sink-whose-exception-is-its-own-cause-does-not-hang-the-caller
     (let [circle (proxy [RuntimeException] ["circle"] (getCause [] this))
           done   (promise)]
       (log/set-sink! {:write! (fn [_] (throw circle))})
       (doto (Thread. ^Runnable (fn [] (log/debug "a" 1) (deliver done :returned)))
         (.setDaemon true)
         (.start))
       (is (= :returned (deref done 5000 :hangs))))))

#?(:clj
   (deftest a-serializer-survives-a-sink-whose-exception-cannot-be-read
     (doseq [[what ex] {"its cause" (proxy [RuntimeException] ["x"]
                                      (getCause [] (throw (IllegalStateException. "cause"))))
                        "its data"  (proxy [RuntimeException clojure.lang.IExceptionInfo] ["x"]
                                      (getData [] (throw (IllegalStateException. "data"))))}]
       (testing what
         (log/set-sink! {:write! (fn [_] (throw ex))})
         (let [s (serializer/serializer {:name "log-test"})]
           (try
             (is (= (str (class (ex-info "" {})))
                    (:class (serializer/submit-and-wait! s {} #(throw (ex-info "x" {})) 2000)))
                 "the outcome of the task, not that of waiting for it")
             (is (= 2 (:value (serializer/submit-and-wait! s {} (constantly 2) 2000)))
                 "the worker lives on")
             (finally (close-and-join! s))))))))
