(ns hive-weave.log.timbre-test
  "The optional adapter: hive-weave's lines through a timbre config."
  (:require [clojure.test :refer [deftest is testing]]
            [hive-weave.log :as log]
            [hive-weave.log.timbre :as weave-timbre]
            [hive-weave.pool :as pool]
            [taoensso.timbre :as timbre]))

(defn- timbre-data
  "The data maps timbre hands its appender while `f` runs with the adapter
   installed and `config` merged in."
  [config f]
  (let [seen   (atom [])
        before (weave-timbre/install!)]
    (try
      (timbre/with-merged-config
        (merge-with merge
                    ;; a config's own appenders run before :seen
                    {:appenders (:appenders config)}
                    (dissoc config :appenders)
                    {:appenders {:println {:enabled? false}
                                 :seen    {:enabled? true
                                           :fn #(swap! seen conj (assoc % :msg (force (:msg_ %))))}}})
        (f))
      @seen
      (finally (log/set-sink! before)))))

(deftest lines-arrive-in-timbre-as-they-did-before
  (let [ex (ex-info "boom" {})]
    (is (= [[:warn "hive-weave.log.timbre-test" ex "pool db {:k 1}"]
            [:error "hive-weave.log.timbre-test" nil "worse nil"]]
           (mapv (juxt :level :?ns-str :?err :msg)
                 (timbre-data {:min-level :debug}
                              #(do (log/warn ex "pool" "db" {:k 1})
                                   (log/error "worse" nil))))))))

(deftest the-timbre-config-decides-the-level
  (let [built (atom 0)
        line  #(log/debug "x" (swap! built inc))]
    (is (empty? (timbre-data {:min-level :info} line)))
    (is (= 0 @built))
    (is (= 1 (count (timbre-data {:min-level :debug} line))))
    (testing "per namespace too"
      (is (empty? (timbre-data {:min-level [["hive-weave.*" :error] ["*" :debug]]} line))))))

(deftest a-line-timbre-cannot-print-gives-the-fixed-line
  (let [fixed [[:debug "a log line could not be evaluated or printed"]]
        rows  #(map (fn [_] (throw (ex-info "row" {}))) [1])
        lines (fn [config f]
                (mapv (juxt :level :msg) (timbre-data (merge {:min-level :debug} config) f)))]
    (is (= fixed (lines {} #(log/debug "a" (reify Object
                                             (toString [_] (throw (ex-info "no text" {}))))))))
    (is (= fixed (lines {} #(log/debug "a" (rows)))))
    (testing "an exception that cannot be printed"
      (is (= fixed (lines {:output-fn #(pr-str (ex-data (:?err %)))
                           :appenders {:out {:enabled? true :fn #(force (:output_ %))}}}
                          #(log/debug (ex-info "x" {:k (rows)}) "a")))))
    (testing "an interrupt that ends the printing stays with the thread"
      (doseq [config [{}
                      ;; timbre wraps what is thrown here twice
                      {:output-fn #(force (:msg_ %))
                       :appenders {:out {:enabled? true :fn #(force (:output_ %))}}}]]
        (let [flag (atom nil)]
          (is (= fixed (lines config
                              #(do (log/debug "a" (reify Object
                                                    (toString [_] (throw (InterruptedException.)))))
                                   ;; at once: a test reporter may consume the flag
                                   (reset! flag (Thread/interrupted))))))
          (is (true? @flag)))))))

(deftest an-appender-that-fails-gets-no-fixed-line
  (let [offered (atom [])]
    (timbre-data {:min-level :debug
                  :appenders {:out {:enabled? true
                                    :fn #(do (swap! offered conj (force (:msg_ %)))
                                             (throw (ex-info "appender down" {})))}}}
                 #(log/debug "a" 1))
    (is (= ["a 1"] @offered))))

(deftest a-failed-pool-task-reaches-timbre
  (let [p (pool/make-pool {:name "timbre-test" :size 1})]
    (try
      (let [[line :as lines]
            (timbre-data {:min-level :debug}
                         #(pool/await! p (fn [] (throw (ex-info "boom" {})))
                                       {:timeout-ms 1000 :name "t"}))]
        (is (= 1 (count lines)))
        (is (= [:warn "hive-weave.pool"] ((juxt :level :?ns-str) line)))
        (is (= "boom" (ex-message (ex-cause (:?err line))))))
      (finally (pool/shutdown! p)))))
