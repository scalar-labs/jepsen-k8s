(ns jepsen.k8s.chaos-mesh.pod
  "PodChaos helpers. Supports :pause and :kill faults,
  which translate to 'pod-failure' and 'pod-kill' actions in Chaos Mesh, respectively."
  (:require [clj-yaml.core :as yaml]
            [jepsen.k8s.chaos-mesh.experiment :as exp]
            [jepsen.k8s.chaos-mesh.probe :as probe]
            [jepsen.k8s.chaos-mesh.probe.pod :as pod-probe]
            [jepsen.k8s.core :as k8s]
            [jepsen.nemesis :as n]
            [jepsen.nemesis.combined :as jn]))

(def ^:private default-probe-interval-ms 5000)

(defn- make-manifest
  [test fault targets]
  (let [action (case fault
                 :pause "pod-failure"
                 :kill "pod-kill"
                 (throw (ex-info "Unexpected pod-fault type" {:fault fault})))
        base-spec {:action action
                   :mode "all"
                   :selector {:pods {(k8s/namespace test) targets}}}
        spec (if (= action "pod-failure")
               (assoc base-spec :duration "60s")
               base-spec)]
    (yaml/generate-string
     {:apiVersion "chaos-mesh.org/v1alpha1"
      :kind "PodChaos"
      :metadata {:name action :namespace "chaos-mesh"}
      :spec spec})))

(defn- apply!
  [test fault target-spec dir]
  (let [pods        (:items (k8s/pods test {:namespace (k8s/namespace test)}))
        names       (mapv #(get-in % [:metadata :name]) pods)
        targets     (exp/select-targets names target-spec)
        target-info (pod-probe/target-metadata pods targets)
        manifest    (make-manifest test fault targets)]
    (exp/apply! test manifest dir)
    {:result      {fault targets}
     :target-info target-info}))

(defn- stop!
  [test]
  (mapv #(exp/stop! test {:name % :kind "podchaos"})
        ["pod-failure" "pod-kill"])
  :pod-healed)

(defn- fault-runner
  "Builds a probe runner for a fault config when :probe? is true."
  [config]
  (when (:probe? config)
    (probe/runner (pod-probe/probe)
                  {:interval-ms (get config
                                     :probe-interval-ms
                                     default-probe-interval-ms)})))

(defn- stop-runners!
  "Stops all fault runners, kill first, then pause."
  [runners]
  (doseq [runner ((juxt :kill :pause) runners)]
    (when runner
      (probe/stop! runner))))

(defn- apply-fault!
  "Applies the fault and starts its probe runner, if any, after a successful
  apply."
  [runner test fault target-spec dir]
  (let [{:keys [result target-info]} (apply! test fault target-spec dir)]
    (when runner
      (probe/start! runner
                    test
                    {:fault-kind  fault
                     :namespace   (k8s/namespace test)
                     :targets     (vec (get result fault))
                     :target-info target-info}))
    result))

(defn- pod-nemesis
  "Based on the db-nemesis in jepsen.control,
   but with Chaos Mesh operations instead of process control. Each of :kill and
   :pause may own an independent pod-status probe."
  [kill-config pause-config dir]
  (let [runners {:kill  (fault-runner kill-config)
                 :pause (fault-runner pause-config)}]
    (reify
      n/Reflection
      (fs [_] #{:start :kill :pause :resume})

      n/Nemesis
      (setup! [this test]
        (stop-runners! runners)
        (stop! test)
        this)

      (invoke! [_ test op]
        (let [result (case (:f op)
                       :start  (stop! test)
                       :resume (stop! test)
                       :kill   (apply-fault! (:kill runners)
                                             test
                                             :kill
                                             (:value op)
                                             dir)
                       :pause  (apply-fault! (:pause runners)
                                             test
                                             :pause
                                             (:value op)
                                             dir))]
          (assoc op :value result)))

      (teardown! [_ test]
        (stop-runners! runners)
        (stop! test)))))

(defn pod-package
  "Replace db-nemesis for Chaos Mesh.

  Options under :kill and :pause:

    :targets            Specs to pick from, one per op. Each element is nil,
                        :one, :minority, :majority, :minority-third, :all, or a
                        nested collection of pod names. Defaults to [:one].
    :probe?             Log pod status after the fault is applied, continuing
                        until teardown. Defaults to false.
    :probe-interval-ms  Milliseconds between samples. Defaults to 5000.

  Each fault's probe is independent: it starts when its fault is applied and
  samples until teardown, without needing an image or shell in the pods. Each
  sample is stateless: it lists the pods in the test namespace and reports the
  current pods of each tracked controller-owner group captured before the
  fault, with :name, :uid, :phase, :ready, and :restart-count per pod, plus
  per-owner previous and current pod-name sets. Comparing the sets identifies
  the pods the fault removed and the pods that replaced them; pre-existing
  siblings under the same owner stay visible as context, and a StatefulSet pod
  recreated under the same name appears in both sets while its entry shows its
  new UID. A failed listing reports an error per target. Samples go to the
  console and jepsen.log."
  [opts]
  (let [kill-config (when (contains? (:faults opts) :kill)
                      (probe/validate-config (or (:kill opts) {})))
        pause-config (when (contains? (:faults opts) :pause)
                       (probe/validate-config (or (:pause opts) {})))]
    (-> (jn/db-package opts)
        (assoc :nemesis (pod-nemesis kill-config pause-config (:dir opts))))))