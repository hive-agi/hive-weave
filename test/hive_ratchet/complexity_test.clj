(ns hive-ratchet.complexity-test
  "Complexity gate: no function of src/ goes over the carto budget (cyclomatic
   9, nesting 6, arity 4, body 48 lines, no rebinding) unless the baseline
   file lists it, and no listed number grows. The numbers come from the
   source files, read here (see hive-ratchet.complexity); no hive
   runtime and no carto index are needed.

   A listed number above the live one fails too: run
   `clojure -M:ratchet` to lower the baseline."
  (:require [clojure.edn :as edn]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [hive-ratchet.complexity :as cr]))

(deftest the-counter-follows-the-detector-rule
  (testing "decision points, nesting, arity, rebinding and body lines"
    (is (= {:cyclomatic 1 :nesting-depth 0 :arity 1 :body-loc 1 :rebinding 0}
           (cr/metrics-of "(defn f [x] x)")))
    (is (= {:cyclomatic 5 :nesting-depth 2 :arity 2 :body-loc 1 :rebinding 0}
           (cr/metrics-of "(defn f [a b] (if a (when b 1) (and a b 2)))")))
    (is (= 3 (:cyclomatic (cr/metrics-of "(defn f [x] (cond (a x) 1 (b x) 2 :else 3))"))))
    (is (= 3 (:cyclomatic (cr/metrics-of "(defn f [x] (case x 1 :a 2 :b :c))"))))
    (is (= 2 (:cyclomatic (cr/metrics-of "(defn f [x] (try x (catch Exception e e)))"))))
    (is (= 1 (:rebinding (cr/metrics-of "(defn f [x] (let [a 1 a (inc a)] a))"))))
    (is (= 3 (:arity (cr/metrics-of "(defn f ([a] a) ([a b c] a))"))))
    (is (= 2 (:arity (cr/metrics-of "(defn f [a & more] a)"))))
    ;; #() is one level and its head form is not counted a second time
    (is (= 2 (:nesting-depth (cr/metrics-of "(defn f [x] (let [y 1] (map #(if % y 0) x)))")))))
  (testing "over budget is strictly above the limit"
    (is (= {} (cr/over-budget {:cyclomatic 9 :nesting-depth 6 :arity 4 :body-loc 48 :rebinding 0})))
    (is (= {:cyclomatic 10 :rebinding 1}
           (cr/over-budget {:cyclomatic 10 :nesting-depth 6 :arity 4 :body-loc 48 :rebinding 1})))))

(deftest the-rule-flags-growth-and-loose-rows
  (let [base {"a.clj::f" {:cyclomatic 12} "a.clj::g" {:body-loc 60}}]
    (is (empty? (cr/growth-violations base {"a.clj::f" {:cyclomatic 12}})))
    (is (empty? (cr/growth-violations base {"a.clj::f" {:cyclomatic 11}})))
    (is (= [:cyclomatic] (keys (:worse (first (cr/growth-violations base {"a.clj::f" {:cyclomatic 13}}))))))
    (is (= "a.clj::h" (:key (first (cr/growth-violations base {"a.clj::h" {:arity 5}})))))
    (is (seq (cr/growth-violations base {"a.clj::f" {:cyclomatic 12 :nesting-depth 7}})))
    (is (= ["a.clj::g"] (map :key (cr/loose-rows base {"a.clj::f" {:cyclomatic 12}}))))
    (is (= ["a.clj::f"] (map :key (cr/loose-rows base {"a.clj::f" {:cyclomatic 11} "a.clj::g" {:body-loc 60}}))))
    (is (empty? (cr/loose-rows base base)))))

(deftest the-baseline-text-is-deterministic
  (let [fns {"b.clj::z" {:cyclomatic 10 :body-loc 50} "a.clj::y" {:arity 5}}
        text (cr/baseline-text {:since "2026-12-06" :functions fns})]
    (is (= text (cr/baseline-text {:since "2026-12-06" :functions (reverse fns)})))
    (is (< (.indexOf ^String text "a.clj::y") (.indexOf ^String text "b.clj::z")))
    (is (= {:since "2026-12-06" :thresholds cr/thresholds :functions fns}
           (edn/read-string text)))))

(def ^:private live (delay (cr/live-census)))

(deftest the-gate-reads-every-source-file
  (testing "a file the reader cannot read throws instead of being skipped"
    (is (seq (cr/source-files)))
    (doseq [f (cr/source-files)]
      (is (vector? (cr/file-defns f)) (str "unreadable: " f))))
  (testing "the census is not vacuous"
    (is (seq @live))))

(deftest no-function-goes-over-budget-and-no-listed-number-grows
  (let [base (cr/read-baseline)]
    (is (map? base) (str cr/baseline-file " must exist; write it with " cr/rewrite-command " --init"))
    (is (re-matches #"\d{4}-\d{2}-\d{2}" (str (:since base))) ":since names the baseline date")
    (is (= cr/thresholds (:thresholds base)) "the baseline was written under other limits")
    (testing "no new function over budget, no listed number higher"
      (let [bad (cr/growth-violations (:functions base) @live)]
        (is (empty? bad)
            (str "complexity above the baseline (" (count bad) "):\n"
                 (str/join "\n" (map cr/describe-growth bad))
                 "\nsplit the function; a baseline row is only ever lowered"))))
    (testing "a listed number above the live one is lowered"
      (let [loose (cr/loose-rows (:functions base) @live)]
        (is (empty? loose)
            (str "lower or drop these baseline rows with " cr/rewrite-command ":\n"
                 (str/join "\n" (map cr/describe-loose loose))))))))
