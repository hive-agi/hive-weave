(ns hive-ratchet.complexity-test
  "Complexity gate (hive-test.ratchet.complexity): a new function of src/
   over budget fails; a change that lowers or removes a listed function runs
   `clojure -M:ratchet` and commits the baseline in the same pull request."
  (:require [clojure.test :refer [deftest is]]
            [hive-test.ratchet.complexity :as ratchet]))

(deftest complexity-ratchet
  (let [v (ratchet/gate {:baseline-file "test/resources/hive_ratchet/complexity_baseline.edn"
                         :roots ["src"]})]
    (is (empty? v) (ratchet/explain v))))
