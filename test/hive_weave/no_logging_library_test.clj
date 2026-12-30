(ns hive-weave.no-logging-library-test
  "hive-weave needs no logging library: on a class path with neither timbre nor
   encore every namespace of src loads (the optional adapter excepted), and a
   timeout, a rejected pool task and a retry are logged.

   The check runs in a JVM of its own, on this JVM's class path without the
   jars of com.taoensso, because the adapter's test has timbre here."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.java.shell :as shell]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]))

(def ^:private adapter 'hive-weave.log.timbre)

(defn- src-ns-forms
  "The ns form of every Clojure source file under src."
  []
  (for [^java.io.File file (sort (file-seq (io/file "src")))
        :when (re-find #"\.cljc?$" (.getName file))]
    (with-open [in (java.io.PushbackReader. (io/reader file))]
      (binding [*read-eval* false]
        (read {:read-cond :allow} in)))))

(defn- bare-class-path []
  (->> (str/split (System/getProperty "java.class.path")
                  (re-pattern java.io.File/pathSeparator))
       (remove #(str/includes? % "taoensso"))
       (str/join java.io.File/pathSeparator)))

(def ^:private three-lines
  "Run in the bare JVM: a timeout, a rejected pool task and a retry, with a
   sink that collects. Prints what arrived, and what of taoensso is there."
  '(let [entries (atom [])
         calls   (atom 0)
         slow    (fn [] (Thread/sleep 2000))
         p       (hive-weave.pool/make-pool
                  {:name "bare" :size 1 :queue-capacity 1 :rejection :abort})]
     (hive-weave.log/set-sink!
      {:write! (fn [e] (swap! entries conj [(:ns e) (:level e)]))})
     (hive-weave.safe/safe-future-call {:timeout-ms 5} slow)
     (dotimes [_ 2] (hive-weave.pool/submit! p slow))
     (hive-weave.pool/await! p slow {:timeout-ms 5})
     (hive-weave.retry/with-recovery
      {:timeout-ms 1000}
      (fn [] (when (= 1 (swap! calls inc)) (throw (ex-info "once" {})))))
     (prn {:entries @entries
           :found   (filterv (fn [r] (.getResource (ClassLoader/getSystemClassLoader) r))
                             ["taoensso/timbre.cljc" "taoensso/encore.cljc"])
           :loaded  (filterv (fn [n] (.startsWith (str n) "taoensso"))
                             (map ns-name (all-ns)))})
     (flush)
     (System/exit 0)))

(deftest every-namespace-loads-and-logs-without-a-logging-library
  (let [namespaces (remove #{adapter} (map second (src-ns-forms)))
        program    (str (pr-str `(run! require '~(vec namespaces))) "\n"
                        (pr-str three-lines))
        {:keys [exit out err]}
        (shell/sh (str (System/getProperty "java.home") "/bin/java")
                  "-cp" (bare-class-path) "clojure.main" "-" :in program)]
    (is (< 15 (count namespaces)) "the namespaces of src were found")
    (is (= 0 exit) err)
    (is (= {:entries [["hive-weave.safe" :warn]
                      ["hive-weave.pool" :warn]
                      ["hive-weave.retry" :warn]]
            :found   []
            :loaded  []}
           (some-> (not-empty out) str/split-lines last edn/read-string)))))

(deftest only-the-adapter-names-timbre
  (testing "no other namespace of src requires it, and none requires the adapter"
    (is (= [adapter]
           (for [form (src-ns-forms)
                 :let [clauses (filter seq? form)]
                 :when (re-find #"taoensso|hive-weave\.log\.timbre" (pr-str clauses))]
             (second form)))))
  (testing "deps.edn declares nothing of com.taoensso for a consumer"
    (is (not-any? #(= "com.taoensso" (namespace %))
                  (keys (:deps (edn/read-string (slurp "deps.edn"))))))))
