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

(defn- sample
  ([targets]
   (sample pods targets))
  ([pods targets]
   (with-redefs [k8s/pods (fn [& _] pods)]
     (probe/sample! (pod-probe/probe) test-env {:targets targets}))))

(defn- ready?
  [conditions]
  (:ready (first (:pods (sample {:items [{:metadata {:name "pg-0"}
                                          :status   {:conditions conditions}}]}
                                ["pg-0"])))))

(deftest reports-pod-fields-test
  (is (= {:pods [{:name "pg-0"
                  :uid "uid-0"
                  :phase "Running"
                  :ready true
                  :restart-count 3}]}
         (sample ["pg-0"]))))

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
  (is (= 3 (:restart-count (first (:pods (sample ["pg-0"]))))))
  (is (= 5 (:restart-count (first (:pods (sample ["pg-1"])))))))

(deftest restart-count-defaults-to-zero-test
  (is (= 0 (:restart-count
            (first (:pods (sample {:items [{:metadata {:name "pg-0"}
                                            :status   {:phase "Running"}}]}
                                  ["pg-0"])))))))

(deftest missing-target-test
  (is (= {:name "pg-9" :status :missing}
         (first (:pods (sample ["pg-9"]))))))

(deftest empty-targets-test
  (is (= {:pods []} (sample []))))

(deftest targets-are-reported-in-context-order-test
  (is (= ["pg-1" "pg-0"]
         (mapv :name (:pods (sample ["pg-1" "pg-0"]))))))

(deftest list-errors-test
  (with-redefs [k8s/pods (fn [& _] (throw (ex-info "list failed" {})))]
    (is (= {:pods [{:name "pg-0"
                    :status :error
                    :error "list failed"
                    :error-class "clojure.lang.ExceptionInfo"}
                   {:name "pg-1"
                    :status :error
                    :error "list failed"
                    :error-class "clojure.lang.ExceptionInfo"}]}
           (probe/sample! (pod-probe/probe) test-env
                          {:targets ["pg-0" "pg-1"]})))))

(defn- owned-pod
  [name uid owner-name & {:keys [ready?] :or {ready? true}}]
  {:metadata {:name              name
              :uid               uid
              :creationTimestamp "2026-12-22T00:00:00Z"
              :ownerReferences   [{:kind       "ReplicaSet"
                                   :name       owner-name
                                   :uid        "rs-uid"
                                   :controller true}]}
   :status   {:phase              "Running"
              :conditions         [{:type   "Ready"
                                    :status (if ready? "True" "False")}]
              :containerStatuses  [{:name "app" :restartCount 0}]}})

(defn- sample-once
  [p pods context]
  (with-redefs [k8s/pods (fn [& _] pods)]
    (probe/sample! p test-env context)))

(deftest target-metadata-test
  (let [pg-0 (owned-pod "pg-0" "uid-0" "rs-1")
        pg-1 (owned-pod "pg-1" "uid-1" "rs-1")
        solo {:metadata {:name "solo"} :status {}}]
    (is (= {"pg-0" {:owner            {:kind "ReplicaSet"
                                       :name "rs-1"
                                       :uid  "rs-uid"}
                    :owner-pod-names #{"pg-0" "pg-1"}}
            "solo" {:owner            nil
                    :owner-pod-names #{}}}
           (pod-probe/target-metadata [pg-0 pg-1 solo] ["pg-0" "solo"])))))

(deftest follows-replacement-pod-test
  (let [original      (owned-pod "pg-0" "uid-0" "rs-1")
        sibling       (owned-pod "pg-1" "uid-1" "rs-1")
        replacement   (owned-pod "pg-2" "uid-2" "rs-1")
        target-info   (pod-probe/target-metadata [original sibling] ["pg-0"])
        p             (pod-probe/probe)
        context       {:targets      ["pg-0"]
                       :target-info  target-info
                       :probe-run-id "run-1"}
        replacement-entry {:name          "pg-2"
                           :uid           "uid-2"
                           :phase         "Running"
                           :ready         true
                           :restart-count 0
                           :replaces      "pg-0"}]
    (testing "missing until replacement appears; sibling is ignored"
      (is (= {:pods [{:name "pg-0" :status :missing}]}
             (sample-once p {:items [sibling]} context))))
    (testing "follows replacement with matching owner"
      (is (= {:pods [replacement-entry]}
             (sample-once p {:items [sibling replacement]} context))))
    (testing "keeps reporting replacement on later samples"
      (is (= {:pods [replacement-entry]}
             (sample-once p {:items [sibling replacement]} context))))))

(deftest replacement-mapping-is-one-to-one-test
  (let [pod-a       (owned-pod "pod-a" "uid-a" "rs-1")
        pod-b       (owned-pod "pod-b" "uid-b" "rs-1")
        pod-c       (owned-pod "pod-c" "uid-c" "rs-1")
        pod-d       (owned-pod "pod-d" "uid-d" "rs-1")
        pod-e       (owned-pod "pod-e" "uid-e" "rs-1")
        target-info (pod-probe/target-metadata [pod-a pod-b pod-c]
                                               ["pod-a" "pod-b"])
        p           (pod-probe/probe)
        context     {:targets      ["pod-a" "pod-b"]
                     :target-info  target-info
                     :probe-run-id "run-2"}]
    (is (= {:pods [{:name          "pod-d"
                    :uid           "uid-d"
                    :phase         "Running"
                    :ready         true
                    :restart-count 0
                    :replaces      "pod-a"}
                   {:name          "pod-e"
                    :uid           "uid-e"
                    :phase         "Running"
                    :ready         true
                    :restart-count 0
                    :replaces      "pod-b"}]}
           (sample-once p {:items [pod-c pod-d pod-e]} context)))))

(deftest same-name-replacement-is-reported-directly-test
  (let [original    (owned-pod "pg-0" "uid-old" "rs-1")
        recreated   (owned-pod "pg-0" "uid-new" "rs-1")
        target-info (pod-probe/target-metadata [original] ["pg-0"])
        p           (pod-probe/probe)
        context     {:targets      ["pg-0"]
                     :target-info  target-info
                     :probe-run-id "run-3"}]
    (is (= {:pods [{:name          "pg-0"
                    :uid           "uid-new"
                    :phase         "Running"
                    :ready         true
                    :restart-count 0}]}
           (sample-once p {:items [recreated]} context)))))

(deftest probe-state-resets-per-run-test
  (let [original    (owned-pod "pg-0" "uid-old" "rs-1")
        sibling     (owned-pod "pg-1" "uid-1" "rs-1")
        replacement (owned-pod "pg-2" "uid-2" "rs-1")
        p           (pod-probe/probe)]
    (sample-once p {:items [sibling replacement]}
                 {:targets      ["pg-0"]
                  :target-info  (pod-probe/target-metadata [original sibling]
                                                           ["pg-0"])
                  :probe-run-id "run-a"})
    (let [recreated (owned-pod "pg-0" "uid-new" "rs-1")]
      (is (= {:pods [{:name          "pg-0"
                      :uid           "uid-new"
                      :phase         "Running"
                      :ready         true
                      :restart-count 0}]}
             (sample-once p {:items [recreated]}
                          {:targets      ["pg-0"]
                           :target-info  (pod-probe/target-metadata [recreated]
                                                                    ["pg-0"])
                           :probe-run-id "run-b"}))))))

(deftest without-target-info-missing-is-reported-test
  (let [p         (pod-probe/probe)
        unrelated (owned-pod "pg-1" "uid-1" "rs-1")]
    (is (= {:pods [{:name "pg-0" :status :missing}]}
           (sample-once p {:items [unrelated]}
                        {:targets      ["pg-0"]
                         :probe-run-id "run-4"})))))