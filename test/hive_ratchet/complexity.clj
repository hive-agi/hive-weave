(ns hive-ratchet.complexity
  "Complexity ratchet helper: counts the branch forms of every top-level defn
   and defn- under the source roots, straight from the files, with no hive
   runtime and no carto index.

   The counter repeats the rule of the hive-carto complexity detector
   (hive-carto.cartography.detectors.complexity) over the same rewrite-clj
   zipper walk. hive-carto is not a dependency of this repository, so the rule
   is kept here, form for form.

   Metrics, per top-level defn/defn- (a metric is over budget when it is
   STRICTLY greater than its limit in `thresholds`):

     :cyclomatic     1 + decision points: if if-not if-let if-some when
                     when-not when-let when-some when-first doseq for loop
                     while catch (1 each), a cond test/expr pair other than
                     :else, a case/condp branch other than the trailing
                     default, and (count args)-1 for and/or.
     :nesting-depth  deepest nest of control-flow and binding forms
                     (see `nesting-heads`; #() nests; and/or/->/do do not).
     :arity          widest fixed arglist (& is not counted).
     :body-loc       lines of the whole defn text.
     :rebinding      most times one symbol is re-bound in one let/loop.

   The baseline file lists every function over budget, with the metrics that
   are over budget, as {\"file::name\" {metric n}}. The gate
   (hive-ratchet.complexity-test) fails when a function is over budget
   and not listed, when a listed metric grows or another metric goes over
   budget, and when a listed number is above the live one (lower it).

   Rewrite the baseline after a function got simpler:

     clojure -M:ratchet          ; lowers and drops rows; never adds or raises
     clojure -M:ratchet --init   ; writes every live row (first run only)"
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [rewrite-clj.zip :as z]))

(def thresholds
  "Limits of the hive-carto detector (default-thresholds); strictly greater
   is over budget."
  {:cyclomatic 9 :nesting-depth 6 :arity 4 :body-loc 48 :rebinding 0})

(def source-roots ["src"])

(def baseline-file "test/resources/hive_ratchet/complexity_baseline.edn")

(def rewrite-command "clojure -M:ratchet")

;; =============================================================================
;; Zipper vocabulary (the rules of hive-carto's action-algebra.zip)
;; =============================================================================

(defn- safe-sexpr [loc]
  (try (z/sexpr loc) (catch Exception _ nil)))

(defn- children [loc]
  (some->> (z/down loc) (iterate z/right) (take-while some?)))

(defn- head-sym [loc]
  (when (contains? #{:list :fn} (z/tag loc))
    (let [s (some-> (z/down loc) safe-sexpr)]
      (when (symbol? s) (symbol (name s))))))

(defn- core-head [loc]
  (when (= :list (z/tag loc))
    (let [s (some-> (z/down loc) safe-sexpr)]
      (when (and (symbol? s) (contains? #{nil "clojure.core"} (namespace s)))
        (symbol (name s))))))

(defn- defn-loc? [loc]
  (boolean (and loc (contains? '#{defn defn-} (core-head loc)))))

(def ^:private nesting-heads
  '#{if if-not if-let if-some
     when when-not when-let when-some when-first
     cond condp case let letfn loop doseq for
     try binding with-open with-redefs with-local-vars fn fn*})

(defn- nests? [loc]
  (or (= :fn (z/tag loc))
      (contains? nesting-heads (head-sym loc))))

(def ^:private unit-branch-heads
  '#{if if-not if-let if-some
     when when-not when-let when-some when-first
     doseq for loop while catch})

;; =============================================================================
;; Metrics
;; =============================================================================

(defn- cond-points [loc]
  (->> (rest (children loc))
       (partition 2)
       (remove #(= :else (safe-sexpr (first %))))
       count))

(defn- clause-points [loc drop-n]
  (quot (count (drop drop-n (children loc))) 2))

(defn- decision-points [loc]
  (let [h (head-sym loc)]
    (cond
      (nil? h)                        0
      (contains? unit-branch-heads h) 1
      (= 'cond h)                     (cond-points loc)
      (= 'case h)                     (clause-points loc 2)
      (= 'condp h)                    (clause-points loc 3)
      (or (= 'and h) (= 'or h))       (max 0 (- (count (children loc)) 2))
      :else                           0)))

(defn- cyclomatic* [loc]
  (inc (reduce + 0 (map #(+ (decision-points %) (dec (cyclomatic* %)))
                        (children loc)))))

(defn- max-depth* [loc d]
  (let [d' (if (nests? loc) (inc d) d)]
    (reduce max d' (map #(max-depth* % d') (children loc)))))

(defn- unwrap-meta [loc]
  (if (= :meta (z/tag loc))
    (recur (z/rightmost (z/down loc)))
    loc))

(defn- vector-kid? [c]
  (= :vector (z/tag (unwrap-meta c))))

(defn- first-arglist [loc]
  (some-> (filter vector-kid? (children loc)) first unwrap-meta))

(defn- arglist-locs [root]
  (let [kids (children root)]
    (cond
      (not (defn-loc? root)) []
      (some vector-kid? kids) [(first-arglist root)]
      :else (into [] (keep (fn [kid]
                             (when (and (= :list (z/tag kid))
                                        (some-> (z/down kid) vector-kid?))
                               (first-arglist kid))))
                  kids))))

(defn- param-count [vec-loc]
  (->> (children vec-loc)
       (map safe-sexpr)
       (remove #(= '& %))
       count))

(defn- binding-run [loc]
  (if-let [bv (first (filter #(= :vector (z/tag %)) (children loc)))]
    (->> (children bv)
         (partition 2)
         (map (comp safe-sexpr first))
         (filter symbol?)
         frequencies
         vals
         (reduce max 0)
         dec
         (max 0))
    0))

(defn- max-rebinding* [loc]
  (let [here (if (contains? '#{let loop} (head-sym loc)) (binding-run loc) 0)]
    (reduce max here (map max-rebinding* (children loc)))))

(defn metrics-of
  "Metrics map of the source text of one defn, nil when it does not parse."
  [source]
  (when-let [root (try (z/of-string source) (catch Exception _ nil))]
    {:cyclomatic    (cyclomatic* root)
     :nesting-depth (max-depth* root 0)
     :arity         (reduce max 0 (map param-count (arglist-locs root)))
     :body-loc      (count (str/split-lines source))
     :rebinding     (max-rebinding* root)}))

(defn over-budget
  "The entries of `metrics` strictly above their limit, as a sorted map; {}
   when the function is within budget."
  [metrics]
  (into (sorted-map)
        (filter (fn [[k v]] (> v (get thresholds k Long/MAX_VALUE))))
        metrics))

;; =============================================================================
;; Reading source files
;; =============================================================================

(defn- source-file? [^java.io.File f]
  (and (.isFile f) (boolean (re-find #"\.clj[cs]?$" (.getName f)))))

(defn source-files
  "Relative paths, sorted, of the Clojure files under `roots`."
  ([] (source-files source-roots))
  ([roots]
   (->> roots
        (map io/file)
        (filter #(.isDirectory ^java.io.File %))
        (mapcat file-seq)
        (filter source-file?)
        (map #(str/replace (.getPath ^java.io.File %) java.io.File/separator "/"))
        sort
        vec)))

(defn file-defns
  "Vector of [name source-text] of the top-level defn/defn- forms of one
   file, in file order. A file that does not parse throws, so the gate never
   skips what it cannot read."
  [path]
  (try
    (loop [loc (z/of-string (slurp path)) acc []]
      (if (or (nil? loc) (z/end? loc))
        acc
        (recur (z/right loc)
               (if (defn-loc? loc)
                 (let [nm (some-> loc z/down z/right safe-sexpr)]
                   (if (symbol? nm) (conj acc [(name nm) (z/string loc)]) acc))
                 acc))))
    (catch Exception e
      (throw (ex-info (str "complexity ratchet cannot read " path) {:file path} e)))))

(defn- keyed
  "Row keys \"file::name\"; a second defn of one name in a file is
   \"file::name#2\"."
  [path defns]
  (loop [[[nm src] & more] defns seen {} acc []]
    (if-not nm
      acc
      (let [n (inc (get seen nm 0))]
        (recur more (assoc seen nm n)
               (conj acc [(str path "::" nm (when (> n 1) (str "#" n))) src]))))))

(defn live-census
  "Sorted map {\"file::name\" {over-budget-metric n}} for every defn over
   budget under `roots`."
  ([] (live-census source-roots))
  ([roots]
   (into (sorted-map)
         (keep (fn [[k src]]
                 (when-let [m (metrics-of src)]
                   (let [over (over-budget m)]
                     (when (seq over) [k over])))))
         (mapcat #(keyed % (file-defns %)) (source-files roots)))))

;; =============================================================================
;; The rule
;; =============================================================================

(defn growth-violations
  "Rows for functions over budget in `live` that `baseline` does not allow:
   not listed, a metric above its listed number, or a metric over budget that
   the row does not list."
  [baseline live]
  (into []
        (keep (fn [[k m]]
                (let [b (get baseline k)
                      worse (into (sorted-map)
                                  (filter (fn [[d v]] (> v (get b d (get thresholds d)))))
                                  m)]
                  (when (seq worse)
                    {:key k :listed? (some? b) :live m :waived b :worse worse}))))
        live))

(defn loose-rows
  "Rows of `baseline` whose function is gone, within budget, or has a listed
   number above its live one."
  [baseline live]
  (into []
        (keep (fn [[k b]]
                (let [m (get live k)
                      lower (into (sorted-map)
                                  (filter (fn [[d v]] (< (get m d (get thresholds d)) v)))
                                  b)]
                  (when (seq lower)
                    {:key k :live m :waived b}))))
        baseline))

(defn describe-growth [{:keys [key listed? live waived worse]}]
  (str "  " key
       (if listed? " grew: " " is over budget and not in the baseline: ")
       (str/join ", " (map (fn [[d v]]
                             (str (name d) " " v
                                  (if-let [w (get waived d)]
                                    (str " > " w " waived")
                                    (str " > " (get thresholds d) " limit"))))
                           worse))
       (when-not (= live worse) (str "  (live " (pr-str live) ")"))))

(defn describe-loose [{:keys [key live waived]}]
  (str "  " key
       (if live " got simpler: " " is gone or within budget, row waives ")
       (pr-str waived)
       (when live (str ", live " (pr-str live)))))

;; =============================================================================
;; Baseline file
;; =============================================================================

(defn read-baseline
  "The baseline map {:since :thresholds :functions}; nil when absent."
  ([] (read-baseline baseline-file))
  ([path]
   (let [f (io/file path)]
     (when (.exists f) (edn/read-string (slurp f))))))

(defn baseline-text
  "Deterministic text of a baseline: one function per line, sorted by key."
  [{:keys [since functions]}]
  (str "{:since " (pr-str since) "\n"
       " :thresholds " (pr-str (into (sorted-map) thresholds)) "\n"
       " :functions\n {"
       (str/join "\n  " (map (fn [[k m]] (str (pr-str k) " " (pr-str (into (sorted-map) m))))
                            (into (sorted-map) functions)))
       "}}\n"))

(defn write-baseline! [path baseline]
  (io/make-parents (io/file path))
  (spit path (baseline-text baseline)))

(defn init!
  "Write every live row. First run only: it can raise numbers."
  []
  (let [live (live-census)]
    (write-baseline! baseline-file
                     {:since (str (java.time.LocalDate/now)) :functions live})
    (println "wrote" (count live) "rows to" baseline-file)))

(defn ratchet-down!
  "Lower or drop rows to the live numbers. Refuses (false) when a function
   grew or is not listed; never adds a row."
  []
  (let [base (read-baseline)
        live (live-census)
        bad (growth-violations (:functions base) live)]
    (if (seq bad)
      (do (println "refusing to rewrite: over budget and above the baseline:")
          (run! (comp println describe-growth) bad)
          false)
      (let [kept (into (sorted-map)
                       (filter (fn [[k _]] (contains? (:functions base) k)))
                       live)]
        (write-baseline! baseline-file (assoc base :functions kept))
        (println "baseline" (count (:functions base)) "->" (count kept) "rows")
        true))))

(defn -main [& args]
  (case (first args)
    nil (System/exit (if (ratchet-down!) 0 1))
    "--init" (init!)
    (do (println "usage: clojure -M:ratchet [--init]") (System/exit 2)))
  (shutdown-agents))
