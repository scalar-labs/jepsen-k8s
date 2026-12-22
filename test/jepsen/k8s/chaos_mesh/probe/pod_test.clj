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