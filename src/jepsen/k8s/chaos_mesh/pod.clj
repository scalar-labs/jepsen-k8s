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
  config)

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

(defn- pod-nemesis
  "Based on the db-nemesis in jepsen.control,
   but with Chaos Mesh operations instead of process control. Each of :kill and
   :pause may own an independent pod-status probe."
  [kill-config pause-config dir]
  (let [kill-runner (when (:probe? kill-config)
                      (probe/runner
                       (pod-probe/probe)
                       {:interval-ms (get kill-config
                                          :probe-interval-ms
                                          default-probe-interval-ms)}))
        pause-runner (when (:probe? pause-config)
                       (probe/runner
                        (pod-probe/probe)
                        {:interval-ms (get pause-config
                                           :probe-interval-ms
                                           default-probe-interval-ms)}))]
    (reify
      n/Reflection
      (fs [_] #{:start :kill :pause :resume})

      n/Nemesis
      (setup! [this test]
        (when kill-runner
          (probe/stop! kill-runner))
        (when pause-runner
          (probe/stop! pause-runner))
        (stop! test)
        this)

      (invoke! [_ test op]
        (let [result (case (:f op)
                       :start  (stop! test)
                       :resume (stop! test)
                       :kill   (let [{:keys [result target-info]}
                                     (apply! test :kill (:value op) dir)]
                                 (when kill-runner
                                   (probe/start!
                                    kill-runner
                                    test
                                    {:fault-kind  :kill
                                     :namespace   (k8s/namespace test)
                                     :targets     (vec (:kill result))
                                     :target-info target-info}))
                                 result)
                       :pause  (let [{:keys [result target-info]}
                                     (apply! test :pause (:value op) dir)]
                                 (when pause-runner
                                   (probe/start!
                                    pause-runner
                                    test
                                    {:fault-kind  :pause
                                     :namespace   (k8s/namespace test)
                                     :targets     (vec (:pause result))
                                     :target-info target-info}))
                                 result))]
          (assoc op :value result)))

      (teardown! [_ test]
        (when kill-runner
          (probe/stop! kill-runner))
        (when pause-runner
          (probe/stop! pause-runner))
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
  sample lists the pods in the test namespace and reports one entry per target
  with :name, :uid, :phase, :ready, and :restart-count. When a controller
  replaces a target pod under a new name, the probe follows the replacement and
  adds :replaces with the original target name; pre-existing sibling pods are
  ignored. Targets absent from the listing report :status :missing; a failed
  listing reports :status :error with :error and :error-class. Samples go to
  the console and jepsen.log."
  [opts]
  (let [kill-config (when (contains? (:faults opts) :kill)
                      (validate-probe-config (or (:kill opts) {})))
        pause-config (when (contains? (:faults opts) :pause)
                       (validate-probe-config (or (:pause opts) {})))]
    (-> (jn/db-package opts)
        (assoc :nemesis (pod-nemesis kill-config pause-config (:dir opts))))))