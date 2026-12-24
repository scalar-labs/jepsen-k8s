(ns jepsen.k8s.chaos-mesh.probe.pod-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.k8s.chaos-mesh.probe :as probe]
            [jepsen.k8s.chaos-mesh.probe.pod :as pod-probe]
            [jepsen.k8s.core :as k8s]))

(def pg-0
  {:metadata {:name "pg-0" :uid "uid-0"}
   :status   {:phase "Running"
              :conditions [{:type "Ready" :status "True"}
                           {:type "PodScheduled" :status "True"}]
              :containerStatuses [{:name "postgres" :restartCount 2}
                                  {:name "sidecar" :restartCount 1}]}})

(def pg-1
  {:metadata {:name "pg-1" :uid "uid-1"}
   :status   {:phase "Failed"
              :conditions [{:type "Ready" :status "False"}]
              :containerStatuses [{:name "postgres" :restartCount 5}]}})

(def pods
  {:items [pg-0 pg-1]})

(def test-env
  {:k8s {:namespace "database"}})

(defn- owned-pod
  [name uid owner-name & {:keys [ready?] :or {ready? true}}]
  {:metadata {:name              name
              :uid               uid
              :creationTimestamp "2026-12-22T00:00:00Z"
              :ownerReferences   [{:kind       "ReplicaSet"
                                   :name       owner-name
                                   :uid        "rs-uid"
                                   :controller true}]}
   :status   {:phase             "Running"
              :conditions        [{:type   "Ready"
                                   :status (if ready? "True" "False")}]
              :containerStatuses [{:name "app" :restartCount 0}]}})

(defn- sample-once
  [p pods context]
  (with-redefs [k8s/pods (fn [& _] pods)]
    (probe/sample! p test-env context)))

(defn- sample-tracked
  "Samples with target-info captured from the same listing."
  ([pods targets]
   (sample-tracked (pod-probe/probe) pods targets))
  ([p pods targets]
   (sample-once p pods {:targets     targets
                        :target-info (pod-probe/target-metadata (:items pods)
                                                                targets)})))

(defn- ready?
  [conditions]
  (:ready (first (:pods (sample-tracked {:items [{:metadata {:name "pg-0"}
                                                  :status   {:conditions conditions}}]}
                                        ["pg-0"])))))

(deftest reports-pod-fields-test
  (is (= {:pods [{:name "pg-0"
                  :uid "uid-0"
                  :phase "Running"
                  :ready true
                  :restart-count 3}]
          :owner-pod-names [{:owner              nil
                             :previous-pod-names #{"pg-0"}
                             :current-pod-names  #{"pg-0"}
                             :targets            #{"pg-0"}}]}
         (sample-tracked pods ["pg-0"]))))

(deftest ready-condition-test
  (testing "Ready True reports ready"
    (is (true? (ready? [{:type "Ready" :status "True"}]))))
  (testing "Ready False reports not ready"
    (is (false? (ready? [{:type "Ready" :status "False"}]))))
  (testing "an absent Ready condition reports not ready"
    (is (false? (ready? [{:type "PodScheduled" :status "True"}]))))
  (testing "Ready Unknown reports not ready"
    (is (false? (ready? [{:type "Ready" :status "Unknown"}]))))
  (testing "a pod without conditions reports not ready"
    (is (false? (ready? nil)))))

(deftest restart-counts-are-summed-test
  (is (= 3 (:restart-count (first (:pods (sample-tracked pods ["pg-0"]))))))
  (is (= 5 (:restart-count (first (:pods (sample-tracked pods ["pg-1"])))))))

(deftest restart-count-defaults-to-zero-test
  (is (= 0 (:restart-count
            (first (:pods (sample-tracked {:items [{:metadata {:name "pg-0"}
                                                    :status   {:phase "Running"}}]}
                                          ["pg-0"])))))))

(deftest empty-target-info-reports-nothing-test
  (is (= {:pods [] :owner-pod-names []}
         (sample-once (pod-probe/probe) pods {:targets [] :target-info []}))))

(deftest unowned-groups-are-reported-in-deterministic-order-test
  (testing "group order follows target name, not context order"
    (is (= ["pg-0" "pg-1"]
           (mapv :name (:pods (sample-tracked pods ["pg-1" "pg-0"])))))))

(deftest pods-within-a-group-are-sorted-test
  (let [pod-a (owned-pod "pod-a" "uid-a" "rs-1")
        pod-b (owned-pod "pod-b" "uid-b" "rs-1")
        later (-> (owned-pod "pod-c" "uid-c" "rs-1")
                  (assoc-in [:metadata :creationTimestamp]
                            "2026-12-23T00:00:00Z"))]
    (testing "sorted by creation timestamp, then name"
      (is (= ["pod-a" "pod-b" "pod-c"]
             (mapv :name
                   (:pods (sample-tracked {:items [pod-b pod-a later]}
                                          ["pod-a"]))))))))

(deftest list-errors-test
  (with-redefs [k8s/pods (fn [& _] (throw (ex-info "list failed" {})))]
    (is (= {:pods [{:name "pg-0"
                    :status :error
                    :error "list failed"
                    :error-class "clojure.lang.ExceptionInfo"}
                   {:name "pg-1"
                    :status :error
                    :error "list failed"
                    :error-class "clojure.lang.ExceptionInfo"}]
            :owner-pod-names []}
           (probe/sample! (pod-probe/probe) test-env
                          {:targets     ["pg-0" "pg-1"]
                           :target-info []})))))

(deftest target-metadata-groups-owned-targets-test
  (let [pg-0 (owned-pod "pg-0" "uid-0" "rs-1")
        pg-1 (owned-pod "pg-1" "uid-1" "rs-1")
        solo {:metadata {:name "solo"} :status {}}]
    (is (= [{:owner              {:kind "ReplicaSet"
                                  :name "rs-1"
                                  :uid  "rs-uid"}
             :previous-pod-names #{"pg-0" "pg-1"}
             :targets            #{"pg-0"}}
            {:owner              nil
             :previous-pod-names #{"solo"}
             :targets            #{"solo"}}]
           (pod-probe/target-metadata [pg-0 pg-1 solo] ["pg-0" "solo"])))))

(deftest target-metadata-groups-several-targets-of-one-owner-test
  (let [pod-a (owned-pod "pod-a" "uid-a" "rs-1")
        pod-b (owned-pod "pod-b" "uid-b" "rs-1")
        pod-c (owned-pod "pod-c" "uid-c" "rs-1")]
    (is (= [{:owner              {:kind "ReplicaSet"
                                  :name "rs-1"
                                  :uid  "rs-uid"}
             :previous-pod-names #{"pod-a" "pod-b" "pod-c"}
             :targets            #{"pod-a" "pod-b"}}]
           (pod-probe/target-metadata [pod-a pod-b pod-c]
                                      ["pod-a" "pod-b"])))))

(deftest target-metadata-orders-groups-deterministically-test
  (let [pod-b (owned-pod "b-0" "uid-b" "rs-b")
        pod-a (owned-pod "a-0" "uid-a" "rs-a")
        solo  {:metadata {:name "solo"} :status {}}]
    (testing "owned groups sort by owner, unowned groups come last"
      (is (= [{:kind "ReplicaSet" :name "rs-a" :uid "rs-uid"}
              {:kind "ReplicaSet" :name "rs-b" :uid "rs-uid"}
              nil]
             (map :owner
                  (pod-probe/target-metadata [pod-b solo pod-a]
                                             ["b-0" "solo" "a-0"])))))))

(deftest target-metadata-skips-targets-absent-from-the-listing-test
  (is (= []
         (pod-probe/target-metadata [{:metadata {:name "pg-0"}}] ["pg-9"]))))

(deftest owner-group-reports-previous-and-current-sets-test
  (let [original    (owned-pod "pg-0" "uid-0" "rs-1")
        sibling     (owned-pod "pg-1" "uid-1" "rs-1")
        replacement (owned-pod "pg-2" "uid-2" "rs-1")
        p           (pod-probe/probe)
        context     {:targets     ["pg-0"]
                     :target-info (pod-probe/target-metadata [original sibling]
                                                             ["pg-0"])}]
    (testing "gone targets leave the current set; siblings and replacements stay"
      (is (= {:pods [{:name "pg-1"
                      :uid "uid-1"
                      :phase "Running"
                      :ready true
                      :restart-count 0}
                     {:name "pg-2"
                      :uid "uid-2"
                      :phase "Running"
                      :ready true
                      :restart-count 0}]
              :owner-pod-names [{:owner              {:kind "ReplicaSet"
                                                      :name "rs-1"
                                                      :uid  "rs-uid"}
                                 :previous-pod-names #{"pg-0" "pg-1"}
                                 :current-pod-names  #{"pg-1" "pg-2"}
                                 :targets            #{"pg-0"}}]}
             (sample-once p {:items [sibling replacement]} context))))
    (testing "before the replacement appears, only the sibling remains"
      (is (= #{"pg-1"}
             (:current-pod-names
              (first (:owner-pod-names
                      (sample-once p {:items [sibling]} context)))))))
    (testing "each sample is recomputed from the listing"
      (is (= #{"pg-2"}
             (:current-pod-names
              (first (:owner-pod-names
                      (sample-once p {:items [replacement]} context)))))))))

(deftest unrelated-controllers-and-pods-are-ignored-test
  (let [tracked (owned-pod "pg-0" "uid-0" "rs-1")
        other   (owned-pod "other-0" "uid-x" "rs-2")
        solo    {:metadata {:name "solo"} :status {}}
        context {:targets     ["pg-0"]
                 :target-info (pod-probe/target-metadata [tracked] ["pg-0"])}]
    (is (= {:pods [{:name "pg-0"
                    :uid "uid-0"
                    :phase "Running"
                    :ready true
                    :restart-count 0}]
            :owner-pod-names [{:owner              {:kind "ReplicaSet"
                                                    :name "rs-1"
                                                    :uid  "rs-uid"}
                               :previous-pod-names #{"pg-0"}
                               :current-pod-names  #{"pg-0"}
                               :targets            #{"pg-0"}}]}
           (sample-once (pod-probe/probe)
                        {:items [tracked other solo]}
                        context)))))

(deftest multiple-owner-groups-test
  (let [a-0 (owned-pod "a-0" "uid-a0" "rs-1")
        b-0 (owned-pod "b-0" "uid-b0" "rs-2")
        a-1 (owned-pod "a-1" "uid-a1" "rs-1")
        context {:targets     ["a-0" "b-0"]
                 :target-info (pod-probe/target-metadata [a-0 b-0]
                                                         ["a-0" "b-0"])}]
    (testing "each owner group reports its own pods"
      (is (= [{:owner              {:kind "ReplicaSet"
                                    :name "rs-1"
                                    :uid  "rs-uid"}
               :previous-pod-names #{"a-0"}
               :current-pod-names  #{"a-1"}
               :targets            #{"a-0"}}
              {:owner              {:kind "ReplicaSet"
                                    :name "rs-2"
                                    :uid  "rs-uid"}
               :previous-pod-names #{"b-0"}
               :current-pod-names  #{"b-0"}
               :targets            #{"b-0"}}]
             (:owner-pod-names
              (sample-once (pod-probe/probe) {:items [a-1 b-0]} context)))))
    (testing "pods are reported per group in deterministic order"
      (is (= ["a-1" "b-0"]
             (mapv :name
                   (:pods (sample-once (pod-probe/probe)
                                       {:items [a-1 b-0]}
                                       context))))))))

(deftest same-name-recreation-shows-new-uid-test
  (let [original  (owned-pod "pg-0" "uid-old" "rs-1")
        recreated (owned-pod "pg-0" "uid-new" "rs-1")
        context   {:targets     ["pg-0"]
                   :target-info (pod-probe/target-metadata [original]
                                                           ["pg-0"])}]
    (testing "the name stays in both sets; the entry shows the new UID"
      (is (= {:pods [{:name "pg-0"
                      :uid "uid-new"
                      :phase "Running"
                      :ready true
                      :restart-count 0}]
              :owner-pod-names [{:owner              {:kind "ReplicaSet"
                                                      :name "rs-1"
                                                      :uid  "rs-uid"}
                                 :previous-pod-names #{"pg-0"}
                                 :current-pod-names  #{"pg-0"}
                                 :targets            #{"pg-0"}}]}
             (sample-once (pod-probe/probe) {:items [recreated]}
                          context))))))

(deftest unowned-target-missing-via-set-diff-test
  (let [context {:targets     ["pg-0"]
                 :target-info (pod-probe/target-metadata [{:metadata {:name "pg-0"}}]
                                                         ["pg-0"])}]
    (testing "an unowned target is tracked by name"
      (is (= {:pods [{:name "pg-0"
                      :uid nil
                      :phase nil
                      :ready false
                      :restart-count 0}]
              :owner-pod-names [{:owner              nil
                                 :previous-pod-names #{"pg-0"}
                                 :current-pod-names  #{"pg-0"}
                                 :targets            #{"pg-0"}}]}
             (sample-once (pod-probe/probe)
                          {:items [{:metadata {:name "pg-0"}}]}
                          context))))
    (testing "a gone target is absent from :pods and the current set"
      (is (= {:pods []
              :owner-pod-names [{:owner              nil
                                 :previous-pod-names #{"pg-0"}
                                 :current-pod-names  #{}
                                 :targets            #{"pg-0"}}]}
             (sample-once (pod-probe/probe)
                          {:items [{:metadata {:name "other"}}]}
                          context))))))

(deftest without-target-info-nothing-is-tracked-test
  (is (= {:pods [] :owner-pod-names []}
         (sample-once (pod-probe/probe) pods {:targets ["pg-0"]}))))

(deftest no-replaces-key-test
  (let [original    (owned-pod "pg-0" "uid-0" "rs-1")
        replacement (owned-pod "pg-1" "uid-1" "rs-1")
        sample      (sample-once (pod-probe/probe)
                                 {:items [replacement]}
                                 {:targets     ["pg-0"]
                                  :target-info (pod-probe/target-metadata
                                                [original] ["pg-0"])})]
    (testing "pod and group entries carry no :replaces"
      (is (not-any? :replaces (:pods sample)))
      (is (not-any? :replaces (:owner-pod-names sample))))))