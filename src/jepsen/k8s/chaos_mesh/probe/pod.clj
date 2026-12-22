(ns jepsen.k8s.chaos-mesh.probe.pod
  "Observes pod status for the kill and pause nemesis.

  Each sample reports one entry per target pod. When a target disappears, the
  probe follows a replacement created by the same controller (matching the
  original pod's owner reference) and marks it with :replaces. Pre-existing
  sibling pods are ignored. Targets without a replacement are reported as
  missing."
  (:require [jepsen.k8s.chaos-mesh.probe :as probe]
            [jepsen.k8s.core :as k8s]))

(defn- pod-owner
  "Returns the controller owner reference of pod, or nil."
  [pod]
  (let [owners (get-in pod [:metadata :ownerReferences])
        owner  (or (first (filter :controller owners))
                   (first owners))]
    (when owner
      (select-keys owner [:kind :name :uid]))))

(defn- owner-key
  [owner]
  (when owner
    [(:kind owner) (:name owner) (:uid owner)]))

(defn target-metadata
  "Captures controller ownership for the selected targets.

  Must be called before a fault is applied. Returns a map of target pod name to
  {:owner ... :owner-pod-names ...}, where :owner-pod-names is the set of pods
  in pods that shared the target's owner before the fault. The probe uses it to
  distinguish replacements from pre-existing siblings."
  [pods targets]
  (let [pods-by-name  (into {}
                            (map (fn [pod]
                                   [(get-in pod [:metadata :name]) pod]))
                            pods)
        pods-by-owner (reduce (fn [acc pod]
                                (if-let [owner (pod-owner pod)]
                                  (update acc
                                          (owner-key owner)
                                          (fnil conj #{})
                                          (get-in pod [:metadata :name]))
                                  acc))
                              {}
                              pods)]
    (into {}
          (keep (fn [target]
                  (when-let [pod (get pods-by-name target)]
                    (let [owner (pod-owner pod)]
                      [target
                       {:owner owner
                        :owner-pod-names (if owner
                                           (get pods-by-owner
                                                (owner-key owner)
                                                #{})
                                           #{})}]))))
          targets)))

(defn- ready?
  [pod]
  (boolean
   (some (fn [condition]
           (and (= "Ready" (:type condition))
                (= "True" (:status condition))))
         (get-in pod [:status :conditions]))))

(defn- restart-count
  [pod]
  (reduce + 0
          (map (fn [container]
                 (get container :restartCount 0))
               (get-in pod [:status :containerStatuses]))))

(defn- pod-fields
  [target current-name pod]
  (cond-> {:name          current-name
           :uid           (get-in pod [:metadata :uid])
           :phase         (get-in pod [:status :phase])
           :ready         (ready? pod)
           :restart-count (restart-count pod)}
    (not= target current-name)
    (assoc :replaces target)))

(defn- replacement-pod
  [pods-by-name owner descriptor used]
  (when owner
    (let [owner-id     (owner-key owner)
          pre-existing (or (:owner-pod-names descriptor) #{})]
      (->> pods-by-name
           vals
           (filter (fn [pod]
                     (let [pod-name (get-in pod [:metadata :name])]
                       (and (= owner-id (owner-key (pod-owner pod)))
                            (not (contains? pre-existing pod-name))
                            (not (contains? used pod-name))))))
           (sort-by (fn [pod]
                      [(or (get-in pod [:metadata :creationTimestamp]) "")
                       (get-in pod [:metadata :name])]))
           first))))

(defn- reset-state!
  [state probe-run-id targets target-info]
  (let [targets (vec targets)]
    (when (or (nil? @state)
              (not= probe-run-id (:probe-run-id @state))
              (not= (set targets) (set (keys (:mapping @state)))))
      (reset! state
              {:probe-run-id probe-run-id
               :target-info (or target-info {})
               :mapping (zipmap targets targets)}))))

(defn- error-entry
  [target e]
  {:name        target
   :status      :error
   :error       (.getMessage e)
   :error-class (.getName (class e))})

(defrecord PodProbe [state]
  probe/Probe
  (sample! [_ test {:keys [targets target-info probe-run-id] :as _context}]
    (let [namespace (k8s/namespace test)]
      (try
        (let [pods         (:items (k8s/pods test {:namespace namespace}))
              pods-by-name (into {}
                                 (map (fn [pod]
                                        [(get-in pod [:metadata :name]) pod]))
                                 pods)]
          (reset-state! state probe-run-id targets target-info)
          (let [state-map @state
                info      (:target-info state-map)
                {:keys [mapping entries]}
                (reduce (fn [{:keys [mapping used entries]} target]
                          (let [current    (get mapping target)
                                pod        (get pods-by-name current)
                                descriptor (get info target)]
                            (if pod
                              {:mapping mapping
                               :used    used
                               :entries (conj entries
                                              (pod-fields target current pod))}
                              (if-let [replacement
                                       (replacement-pod pods-by-name
                                                        (:owner descriptor)
                                                        descriptor
                                                        used)]
                                (let [new-name (get-in replacement
                                                       [:metadata :name])]
                                  {:mapping (assoc mapping target new-name)
                                   :used    (conj used new-name)
                                   :entries (conj entries
                                                  (pod-fields target
                                                              new-name
                                                              replacement))})
                                {:mapping mapping
                                 :used    used
                                 :entries (conj entries
                                                (cond-> {:name   current
                                                         :status :missing}
                                                  (not= target current)
                                                  (assoc :replaces target)))}))))
                        {:mapping (:mapping state-map)
                         :used    (set (vals (:mapping state-map)))
                         :entries []}
                        targets)]
            (swap! state assoc :mapping mapping)
            {:pods entries}))
        (catch Exception e
          {:pods (vec (map #(error-entry % e) targets))})))))

(defn probe
  "Returns a new pod probe."
  []
  (->PodProbe (atom nil)))
