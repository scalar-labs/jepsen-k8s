(ns jepsen.k8s.chaos-mesh.network
  "NetworkChaos helpers.
  Supported faults: :partition and :packet. The packet fault's behaviors are
  :delay, :loss, :corrupt, :duplicate, :reorder and :rate."
  (:require [clj-yaml.core :as yaml]
            [clojure.string :as str]
            [clojure.tools.logging :refer [warn]]
            [jepsen.k8s.chaos-mesh.experiment :as exp]
            [jepsen.k8s.chaos-mesh.probe :as probe]
            [jepsen.k8s.chaos-mesh.probe.partition :as partition-probe]
            [jepsen.k8s.core :as k8s]
            [jepsen.nemesis :as n]
            [jepsen.net :as net]
            [jepsen.nemesis.combined :as jn]
            [jepsen.util :as util]))

(def ^:private partition-label
  "Label applied to every partition NetworkChaos so they can be torn down
  together, regardless of how many rules a grudge produced."
  :jepsen-partition)

(def ^:private default-probe-interval-ms 5000)
(def ^:private default-probe-port 22)

(defn- pod-grudge
  "Computes a grudge over the given pods for a partition spec. Mirrors
  jepsen.nemesis.combined/grudge, but operates on the live Kubernetes pods
  rather than the test's placeholder :nodes. Returns an empty grudge when there
  are no pods."
  [pods part-spec]
  (if (empty? pods)
    {}
    (case part-spec
      :one              (n/complete-grudge (n/split-one pods))
      :majority         (n/complete-grudge (n/bisect (shuffle pods)))
      :majorities-ring  (n/majorities-ring pods)
      :minority-third   (n/complete-grudge (split-at (util/minority-third
                                                      (count pods))
                                                     (shuffle pods)))
      (throw (ex-info "unknown partition spec" {:spec part-spec})))))

(defn- grudge->rules
  "Turns a grudge ({node #{nodes it drops inbound traffic from}}) into partition
  rules. Mirrors jepsen.net/drop-all!: each node drops inbound traffic from the
  pods in its grudge set. Nodes sharing the same drop-set are grouped into one
  rule to keep the resource count down; the result faithfully reproduces any
  grudge, including asymmetric ones such as :majorities-ring.

  Nodes, sources, and the rule sequence are all sorted so that a given grudge
  always yields the same rules in the same order (stable resource names and
  YAML)."
  [grudge]
  (->> grudge
       (filter (fn [[_node sources]] (seq sources)))
       (group-by (fn [[_node sources]] sources))
       (map (fn [[sources entries]]
              {:nodes   (vec (sort (map first entries)))
               :sources (vec (sort sources))}))
       (sort-by :nodes)
       vec))

(defn- make-partition-manifest
  "A NetworkChaos that blocks traffic from `sources` to `nodes` (direction
  :from), the Chaos Mesh equivalent of dropping inbound traffic on `nodes`."
  [test name nodes sources]
  (let [ns (k8s/namespace test)]
    (yaml/generate-string
     {:apiVersion "chaos-mesh.org/v1alpha1"
      :kind "NetworkChaos"
      :metadata {:name name
                 :namespace "chaos-mesh"
                 :labels {partition-label "true"}}
      :spec {:action "partition"
             :mode "all"
             :selector {:pods {ns (vec nodes)}}
             :direction "from"
             :target {:mode "all"
                      :selector {:pods {ns (vec sources)}}}}})))

(defn- partition-chaos-names
  "Names of the partition NetworkChaos resources currently applied. Re-throws if
  the listing fails: a cleanup that cannot see the live resources must surface as
  a failed op rather than a false heal that leaves the partition in place."
  [test]
  (try
    (->> (k8s/kubectl-lines! test :get :networkchaos
                             :-n "chaos-mesh"
                             :-l (str (name partition-label) "=true")
                             :-o :name
                             :--request-timeout "10s")
         (mapv (fn [line] (last (str/split line #"/")))))
    (catch Exception e
      (warn "failed to list partition NetworkChaos" {:error (.getMessage e)})
      (throw e))))

(defn- stop-partition!
  [test]
  (doseq [name (partition-chaos-names test)]
    (exp/stop! test {:name name :kind "networkchaos"}))
  :network-healed)

(defn- apply-partition!
  [test grudge dir]
  ;; Clear any prior partition first, so a shrinking rule count never leaves
  ;; superseded partition-* resources behind.
  (stop-partition! test)
  (let [rules (grudge->rules grudge)]
    ;; A grudge that produces no rules (e.g. :minority-third on a small cluster)
    ;; applies nothing yet still reports :isolated success, so warn rather than
    ;; let the fault silently become a no-op.
    (when (empty? rules)
      (warn "partition grudge produced no rules; fault is a no-op"
            {:grudge grudge}))
    (try
      (doseq [[i {:keys [nodes sources]}] (map-indexed vector rules)]
        (exp/apply! test
                    (make-partition-manifest test (str "partition-" i) nodes sources)
                    dir))
      (catch Exception e
        ;; Guard the rollback so a failing relist can't shadow the original
        ;; apply! error as the recorded root cause.
        (try
          (stop-partition! test)
          (catch Exception cleanup-e
            (warn "rollback after failed partition apply also failed"
                  {:error (.getMessage cleanup-e)})))
        (throw e))))
  {:isolated grudge})

(defn- validate-probe-config
  [config]
  (when (contains? config :probe?)
    (when-not (instance? Boolean (:probe? config))
      (throw (ex-info "probe? must be a boolean"
                      {:probe? (:probe? config)}))))
  (when (contains? config :probe-interval-ms)
    (when-not (and (integer? (:probe-interval-ms config))
                   (pos? (:probe-interval-ms config)))
      (throw (ex-info "probe-interval-ms must be a positive integer"
                      {:probe-interval-ms (:probe-interval-ms config)}))))
  (when (contains? config :probe-port)
    (when-not (and (integer? (:probe-port config))
                   (<= 1 (:probe-port config) 65535))
      (throw (ex-info "probe-port must be an integer from 1 through 65535"
                      {:probe-port (:probe-port config)}))))
  (when (contains? config :probe-sample-size)
    (when-not (and (integer? (:probe-sample-size config))
                   (pos? (:probe-sample-size config)))
      (throw (ex-info "probe-sample-size must be a positive integer"
                      {:probe-sample-size (:probe-sample-size config)}))))
  config)

(defn- partition-nemesis
  "Partition nemesis for Chaos Mesh. Computes the grudge over the live pods in
  the test namespace, so partitions target real Kubernetes pods rather than
  Jepsen's placeholder :nodes."
  [config dir]
  (let [runner (when (:probe? config)
                 (probe/runner
                  (partition-probe/probe)
                  {:interval-ms (get config
                                     :probe-interval-ms
                                     default-probe-interval-ms)}))]
    (reify
      n/Reflection
      (fs [_this] [:start-partition :stop-partition])

      n/Nemesis
      (setup! [this test]
        (when runner
          (probe/stop! runner))
        (stop-partition! test)
        this)

      (invoke! [_this test {:keys [f value] :as op}]
        (let [result (case f
                       :start-partition
                       (do
                         (when runner
                           (probe/stop! runner))
                         (let [pods   (k8s/pod-names test {})
                               grudge (pod-grudge pods value)
                               result (apply-partition! test grudge dir)]
                           (when runner
                             (probe/start!
                              runner
                              test
                              (assoc result
                                     :fault-kind :partition
                                     :namespace (k8s/namespace test)
                                     :targets (vec pods)
                                     :probe {:port (get config
                                                        :probe-port
                                                        default-probe-port)
                                             :sample-size (get config
                                                               :probe-sample-size
                                                               partition-probe/default-sample-size)}
                                     :nemesis-op-index (:index op))))
                           result))
                       :stop-partition
                       (do
                         (when runner
                           (probe/stop! runner))
                         (stop-partition! test)))]
          (assoc op :value result)))

      (teardown! [_this test]
        (when runner
          (probe/stop! runner))
        (stop-partition! test)))))

(defn partition-package
  "Replaces partition-nemesis for Chaos Mesh.

  Options under :partition besides :targets:

    :probe?             Log pod-to-pod TCP connectivity while the partition is
                        active. Defaults to false.
    :probe-port         TCP port to check. Defaults to 22. The port does not
                        need to be open: a refused connection counts as
                        reachable, while a timeout counts as blocked.
    :probe-interval-ms  Milliseconds between samples. Defaults to 5000.
    :probe-sample-size  Connections checked per sample. Defaults to 3. Pairs
                        rotate round-robin, so all ordered pairs are covered
                        across samples.

  The probe runs in each pod's first container and needs bash and timeout.
  Samples go to the console and jepsen.log. Each sampled connection is logged by
  source and target pod. The probe is observational: it does not compare a
  sample against the grudge, so connections may still be reachable before Chaos
  Mesh has reconciled the partition."
  [opts]
  (let [needed? (contains? (:faults opts) :partition)
        config  (if needed?
                  (validate-probe-config (or (:partition opts) {}))
                  {})]
    (assoc (jn/partition-package opts)
           :nemesis (partition-nemesis config (:dir opts)))))

(defn- pod-targets
  "Selects pods from the test namespace for the given node spec. Operates on the
  live Kubernetes pods rather than the test's placeholder :nodes. Returns an
  empty selection when there are no pods."
  [pods node-spec]
  (if (empty? pods)
    []
    (case node-spec
      nil             (util/random-nonempty-subset pods)
      :one            (list (rand-nth pods))
      :minority       (take (dec (util/majority (count pods))) (shuffle pods))
      :majority       (take (util/majority (count pods)) (shuffle pods))
      :minority-third (take (util/minority-third (count pods)) (shuffle pods))
      :all            pods
      (throw (ex-info "unknown target spec" {:spec node-spec})))))

(defn- make-packet-manifest
  [test targets behaviour]
  (let [[kind params] (first behaviour)
        action (case kind
                 :reorder :delay
                 :rate :netem
                 kind)
        get-percent-fn #(-> % :percent name (str/replace "%" ""))
        get-correlation-fn #(-> % :correlation name (str/replace "%" ""))
        base {:apiVersion "chaos-mesh.org/v1alpha1"
              :kind "NetworkChaos"
              :metadata {:name kind :namespace "chaos-mesh"}
              :spec {:action action
                     :mode "all"
                     :selector {:pods {(k8s/namespace test) (vec targets)}}}}
        fault-spec (case kind
                     :delay {:latency (-> params :time name)
                             :jitter (-> params :jitter name)
                             :correlation (get-correlation-fn params)}
                     :loss {:loss (get-percent-fn params)
                            :correlation (get-correlation-fn params)}
                     :corrupt {:corrupt (get-percent-fn params)
                               :correlation (get-correlation-fn params)}
                     :duplicate {:duplicate (get-percent-fn params)
                                 :correlation (get-correlation-fn params)}
                     ;; with delay fault
                     :reorder {:latency (-> net/all-packet-behaviors :delay :time name)
                               :jitter (-> net/all-packet-behaviors :delay :jitter name)
                               :correlation (-> net/all-packet-behaviors
                                                :delay
                                                get-correlation-fn)
                               :reorder {:reorder (get-percent-fn params)
                                         :correlation (get-correlation-fn params)}}
                     :rate {:rate (-> params :rate name (str/replace "bit" "bps"))})]
    (->> (assoc-in base [:spec (if (= kind :rate) :rate action)] fault-spec)
         yaml/generate-string)))

(defn- apply-packet!
  [test targets behaviour dir]
  (let [manifest (make-packet-manifest test targets behaviour)]
    (exp/apply! test manifest dir)
    {:fault-kind (-> behaviour first first)
     :targets targets}))

(defn- stop-packet!
  [test]
  (mapv #(exp/stop! test {:name % :kind "networkchaos"})
        ["delay" "loss" "corrupt" "duplicate" "reorder" "rate"])
  :packet-healed)

(defn- packet-nemesis
  "A nemesis to disrupt packets with Chaos Mesh."
  [opts]
  (reify
    n/Reflection
    (fs [_this]
      [:start-packet  :stop-packet])

    n/Nemesis
    (setup! [this test]
      (stop-packet! test)
      this)

    (invoke! [_ test {:keys [f value] :as op}]
      (let [result (case f
                     :start-packet (let [[spec behavior] value
                                         pods    (k8s/pod-names test {})
                                         targets (pod-targets pods spec)]
                                     (apply-packet! test
                                                    targets
                                                    behavior
                                                    (:dir opts)))
                     :stop-packet  (stop-packet! test))]
        (assoc op :value result)))

    (teardown! [_ test]
      (stop-packet! test))))

(defn packet-package
  "Replaces packet-nemesis for Chaos Mesh."
  [opts]
  (assoc (jn/packet-package opts)
         :nemesis (packet-nemesis opts)))
