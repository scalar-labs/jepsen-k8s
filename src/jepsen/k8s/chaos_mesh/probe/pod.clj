(ns jepsen.k8s.chaos-mesh.probe.pod
  "Observes pod status for the kill and pause nemesis.

  Each sample is stateless: it lists the pods in the namespace and reports the
  current pods of the controller-owner groups captured before the fault, with
  per-owner previous and current pod-name sets. Comparing the sets identifies
  the pods the fault removed and the pods that replaced them; pre-existing
  siblings under the same owner stay visible as context. A StatefulSet pod
  recreated under the same name appears in both sets while its entry shows the
  new UID."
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

(defn- pod-name
  [pod]
  (get-in pod [:metadata :name]))

(defn- group-sort-key
  "Deterministic group order: owned groups by owner, then unowned by name.
  Uses a string key because sort orders vectors of differing length by
  length, not element-wise."
  [group]
  (if-let [owner (:owner group)]
    (str "0" (:kind owner) "/" (:name owner) "/" (:uid owner))
    (str "1" (first (:targets group)))))

(defn target-metadata
  "Captures controller ownership for the selected targets.

  Must be called before a fault is applied. Returns a deterministic vector of
  group descriptors:

    {:owner ... :previous-pod-names ... :targets ...}

  Selected owned targets are grouped by controller owner; :previous-pod-names
  is the set of pods in pods sharing that owner before the fault, including
  pre-existing siblings, and :targets are the selected names of the group.
  Targets without a controller owner each get their own group with :owner
  nil. Targets missing from the listing are not tracked."
  [pods targets]
  (let [pods-by-name  (into {} (map (fn [pod] [(pod-name pod) pod]) pods))
        pods-by-owner (reduce (fn [acc pod]
                                (if-let [owner (pod-owner pod)]
                                  (update acc
                                          (owner-key owner)
                                          (fnil conj #{})
                                          (pod-name pod))
                                  acc))
                              {}
                              pods)
        target-owner  (fn [target]
                        (some-> (get pods-by-name target) pod-owner))
        owned-groups  (->> targets
                           (filter (fn [target]
                                     (target-owner target)))
                           (group-by (fn [target]
                                       (owner-key (target-owner target))))
                           (map (fn [[owner-id group-targets]]
                                  {:owner              (target-owner (first group-targets))
                                   :previous-pod-names (get pods-by-owner owner-id)
                                   :targets            (set group-targets)})))
        unowned-groups (keep (fn [target]
                               (when-let [pod (get pods-by-name target)]
                                 (when-not (pod-owner pod)
                                   {:owner            nil
                                    :previous-pod-names #{target}
                                    :targets          #{target}})))
                             targets)]
    (->> (concat owned-groups unowned-groups)
         (sort-by group-sort-key)
         vec)))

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

(defn- pod-entry
  [pod]
  {:name          (pod-name pod)
   :uid           (get-in pod [:metadata :uid])
   :phase         (get-in pod [:status :phase])
   :ready         (ready? pod)
   :restart-count (restart-count pod)})

(defn- tracked-pods
  "Current pods tracked for a group, in deterministic order."
  [pods group]
  (let [owner-id (when-let [owner (:owner group)]
                   (owner-key owner))]
    (->> pods
         (filter (fn [pod]
                   (if owner-id
                     (= owner-id (owner-key (pod-owner pod)))
                     (contains? (:targets group) (pod-name pod)))))
         (sort-by (fn [pod]
                    [(or (get-in pod [:metadata :creationTimestamp]) "")
                     (pod-name pod)])))))

(defn- sample-measurement
  [pods target-info]
  (let [tracked (mapv (fn [group]
                        [group (tracked-pods pods group)])
                      target-info)]
    {:pods            (mapv pod-entry
                            (mapcat second tracked))
     :owner-pod-names (mapv (fn [[group current]]
                              {:owner              (:owner group)
                               :previous-pod-names (:previous-pod-names group)
                               :current-pod-names  (set (map pod-name current))
                               :targets            (:targets group)})
                            tracked)}))

(defn- error-entry
  [target e]
  {:name        target
   :status      :error
   :error       (.getMessage e)
   :error-class (.getName (class e))})

(defrecord PodProbe []
  probe/Probe
  (sample! [_ test {:keys [targets target-info]}]
    (let [namespace (k8s/namespace test)]
      (try
        (sample-measurement (:items (k8s/pods test {:namespace namespace}))
                            target-info)
        (catch Exception e
          {:pods            (mapv #(error-entry % e) targets)
           :owner-pod-names []})))))

(defn probe
  "Returns a new pod probe."
  []
  (->PodProbe))