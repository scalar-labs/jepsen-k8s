(ns jepsen.k8s.chaos-mesh.probe.pod
  "Observes pod status for the kill and pause nemesis."
  (:require [jepsen.k8s.chaos-mesh.probe :as probe]
            [jepsen.k8s.core :as k8s]))

(defrecord PodProbe []
  probe/Probe
  (sample! [_ test {:keys [targets] :as _context}]
    (let [namespace (k8s/namespace test)]
      (try
        (let [pods-by-name (into {}
                                 (map (fn [pod]
                                        [(get-in pod [:metadata :name]) pod]))
                                 (:items (k8s/pods test {:namespace namespace})))]
          {:pods (vec
                  (for [target targets
                        :let [pod (get pods-by-name target)]]
                    (if pod
                      {:name target
                       :uid (get-in pod [:metadata :uid])
                       :phase (get-in pod [:status :phase])
                       :ready (boolean
                               (some (fn [condition]
                                       (and (= "Ready" (:type condition))
                                            (= "True" (:status condition))))
                                     (get-in pod [:status :conditions])))
                       :restart-count (reduce + 0
                                              (map (fn [container]
                                                     (get container :restartCount 0))
                                                   (get-in pod [:status :containerStatuses])))}
                      {:name target
                       :status :missing})))})
        (catch Exception e
          {:pods (vec
                  (for [target targets]
                    {:name        target
                     :status      :error
                     :error       (.getMessage e)
                     :error-class (.getName (class e))}))})))))

(defn probe
  "Returns a new stateless pod probe."
  []
  (->PodProbe))