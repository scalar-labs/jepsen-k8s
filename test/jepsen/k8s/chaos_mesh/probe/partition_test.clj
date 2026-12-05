(ns jepsen.k8s.chaos-mesh.probe.partition-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.k8s.chaos-mesh.probe :as probe]
            [jepsen.k8s.chaos-mesh.probe.partition :as partition-probe]
            [jepsen.k8s.core :as k8s]))

(def pods
  {:items [{:metadata {:name "pg-0"} :status {:podIP "10.0.0.1"}}
           {:metadata {:name "pg-1"} :status {:podIP "10.0.0.2"}}
           {:metadata {:name "pg-2"} :status {:podIP "10.0.0.3"}}]})

(def ip->pod
  {"10.0.0.1" "pg-0"
   "10.0.0.2" "pg-1"
   "10.0.0.3" "pg-2"})

(defn- kubectl-stub
  "Stub for kubectl! that reports an edge blocked when blocked? says so."
  [blocked?]
  (fn [_test & args]
    (let [source (nth args 1)
          ip     (nth args 11)
          target (ip->pod ip)]
      (if (blocked? source target) "blocked" "reachable"))))

(defn- sample-with
  [p {:keys [pods sample-size] :or {pods pods sample-size 3}}]
  (let [test {:k8s {:namespace "database"}}]
    (with-redefs [k8s/pods (fn [& _] pods)]
      (probe/sample! p test {:namespace "database"
                             :probe {:port 5432 :sample-size sample-size}}))))

(defn- sample
  ([]
   (sample {}))
  ([opts]
   (sample-with (partition-probe/probe) opts)))

(deftest logs-sampled-connections-test
  (with-redefs [k8s/kubectl! (kubectl-stub
                              (fn [source target]
                                (= ["pg-1" "pg-0"] [source target])))]
    (is (= {:checked 3
            :blocked 1
            :reachable 2
            :errors 0
            :connections [{:from "pg-0" :to "pg-1" :status :reachable}
                          {:from "pg-0" :to "pg-2" :status :reachable}
                          {:from "pg-1" :to "pg-0" :status :blocked}]}
           (sample)))))

(deftest rotates-through-connections-test
  (with-redefs [k8s/kubectl! (kubectl-stub (constantly false))]
    (let [p     (partition-probe/probe)
          pairs (fn [result]
                  (mapv (juxt :from :to) (:connections result)))]
      (is (= [["pg-0" "pg-1"] ["pg-0" "pg-2"]]
             (pairs (sample-with p {:sample-size 2}))))
      (is (= [["pg-1" "pg-0"] ["pg-1" "pg-2"]]
             (pairs (sample-with p {:sample-size 2}))))
      (is (= [["pg-2" "pg-0"] ["pg-2" "pg-1"]]
             (pairs (sample-with p {:sample-size 2}))))
      (is (= [["pg-0" "pg-1"] ["pg-0" "pg-2"]]
             (pairs (sample-with p {:sample-size 2})))))))

(deftest sample-size-can-cover-every-pair-test
  (with-redefs [k8s/kubectl! (kubectl-stub (constantly false))]
    (let [result (sample {:sample-size 100})]
      (is (= 6 (:checked result)))
      (is (= 6 (count (:connections result))))
      (is (= 6 (:reachable result))))))

(deftest reports-connection-errors-test
  (with-redefs [k8s/kubectl! (fn [_test & args]
                               (let [source (nth args 1)
                                     target (ip->pod (nth args 11))]
                                 (if (= ["pg-0" "pg-1"] [source target])
                                   (throw (ex-info "exec failed" {}))
                                   "reachable")))]
    (is (= {:checked 2
            :blocked 0
            :reachable 1
            :errors 1
            :connections [{:from "pg-0"
                           :to "pg-1"
                           :status :error
                           :error "exec failed"}
                          {:from "pg-0" :to "pg-2" :status :reachable}]}
           (sample {:sample-size 2})))))

(deftest reports-missing-probe-tool-test
  (with-redefs [k8s/kubectl! (fn [_test & _args] "no-probe-tool")]
    (let [result (sample {:sample-size 2})]
      (is (= 2 (:errors result)))
      (is (every? #(= "pod lacks bash or timeout" (:error %))
                  (:connections result))))))

(deftest reports-probe-errors-test
  (with-redefs [k8s/kubectl! (fn [_test & _args] "probe-error")]
    (let [result (sample {:sample-size 2})]
      (is (= 2 (:errors result)))
      (is (every? #(= "TCP probe failed" (:error %))
                  (:connections result))))))

(deftest pods-without-ips-are-skipped-test
  (with-redefs [k8s/kubectl! (fn [& _]
                               (throw (ex-info "should not exec" {})))]
    (is (= {:checked 0
            :blocked 0
            :reachable 0
            :errors 0
            :connections []}
           (sample {:pods {:items [{:metadata {:name "pg-0"}}]}})))))
