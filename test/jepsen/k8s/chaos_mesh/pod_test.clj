(ns jepsen.k8s.chaos-mesh.pod-test
  (:require [clj-yaml.core :as yaml]
            [clojure.test :refer [deftest is testing]]
            [jepsen.k8s.chaos-mesh.experiment :as exp]
            [jepsen.k8s.chaos-mesh.pod :as pod]
            [jepsen.k8s.chaos-mesh.probe :as probe]
            [jepsen.k8s.core :as k8s]
            [jepsen.nemesis :as n]))

(def ^:private pod-nemesis #'pod/pod-nemesis)

(def test-env
  {:k8s {:namespace "database"}})

(deftest target-selection-test
  (let [applied (atom nil)
        nemesis (pod-nemesis nil nil "/tmp")]
    (with-redefs [k8s/pods    (fn [& _]
                                {:items [{:metadata {:name "pg-0"}}
                                         {:metadata {:name "pg-1"}}
                                         {:metadata {:name "pg-2"}}]})
                  exp/apply!    (fn [_test manifest dir]
                                  (reset! applied
                                          {:manifest (yaml/parse-string manifest)
                                           :dir dir}))
                  exp/stop!     (fn [& _])]
      (testing "kill honors the op value as an explicit target list"
        (let [result (n/invoke! nemesis test-env
                                {:type :info :f :kill :value ["pg-1"]})]
          (is (= {:kill ["pg-1"]} (:value result)))
          (is (= "pod-kill" (get-in @applied [:manifest :spec :action])))
          (is (= "all" (get-in @applied [:manifest :spec :mode])))
          (is (= ["pg-1"]
                 (get-in @applied
                         [:manifest :spec :selector :pods :database])))))
      (testing "kill can target all pods"
        (let [result (n/invoke! nemesis test-env
                                {:type :info :f :kill :value :all})]
          (is (= {:kill ["pg-0" "pg-1" "pg-2"]} (:value result)))))
      (testing "pause applies a pod-failure manifest"
        (let [result (n/invoke! nemesis test-env
                                {:type :info :f :pause :value :all})]
          (is (= {:pause ["pg-0" "pg-1" "pg-2"]} (:value result)))
          (is (= "pod-failure" (get-in @applied [:manifest :spec :action])))
          (is (= "60s" (get-in @applied [:manifest :spec :duration])))))
      (testing "start and resume heal both faults"
        (is (= {:type :info :f :start :value :pod-healed}
               (n/invoke! nemesis test-env
                          {:type :info :f :start :value :all})))
        (is (= {:type :info :f :resume :value :pod-healed}
               (n/invoke! nemesis test-env
                          {:type :info :f :resume :value :all})))))))

(deftest probe-lifecycle-test
  (let [calls (atom [])]
    (with-redefs [probe/runner
                  (fn [_probe opts]
                    (swap! calls conj [:runner opts])
                    (:interval-ms opts))
                  probe/start!
                  (fn [_runner _test context probe-context]
                    (swap! calls conj [:probe-start context probe-context]))
                  probe/stop!
                  (fn [runner]
                    (swap! calls conj [:probe-stop runner]))
                  k8s/pods      (fn [& _]
                                  {:items [{:metadata {:name "pg-0"}}
                                           {:metadata {:name "pg-1"}}]})
                  exp/stop!     (fn [& _] (swap! calls conj :fault-stop))
                  exp/apply!    (fn [& _] (swap! calls conj :fault-apply))]
      (let [nemesis (pod-nemesis {:probe? true :probe-interval-ms 250}
                                 {:probe? true}
                                 "/tmp")]
        (testing "each enabled fault owns a runner with its interval"
          (is (= [[:runner {:interval-ms 250}]
                  [:runner {:interval-ms 5000}]]
                 @calls)))

        (testing "kill starts the kill probe after applying the fault"
          (reset! calls [])
          (n/invoke! nemesis test-env
                     {:type :info :f :kill :value ["pg-0"]})
          (is (= [:fault-apply
                  [:probe-start
                   {:fault-kind :kill
                    :namespace  "database"
                    :targets    ["pg-0"]}
                   {:target-info [{:owner              nil
                                   :previous-pod-names #{"pg-0"}
                                   :targets            #{"pg-0"}}]}]]
                 @calls)))

        (testing "pause starts the pause probe after applying the fault"
          (reset! calls [])
          (n/invoke! nemesis test-env
                     {:type :info :f :pause :value :all})
          (is (= [:fault-apply
                  [:probe-start
                   {:fault-kind :pause
                    :namespace  "database"
                    :targets    ["pg-0" "pg-1"]}
                   {:target-info [{:owner              nil
                                   :previous-pod-names #{"pg-0"}
                                   :targets            #{"pg-0"}}
                                  {:owner              nil
                                   :previous-pod-names #{"pg-1"}
                                   :targets            #{"pg-1"}}]}]]
                 @calls)))

        (testing "re-applying a fault restarts its probe"
          (reset! calls [])
          (n/invoke! nemesis test-env
                     {:type :info :f :kill :value :all})
          (is (= [:fault-apply
                  [:probe-start
                   {:fault-kind :kill
                    :namespace  "database"
                    :targets    ["pg-0" "pg-1"]}
                   {:target-info [{:owner              nil
                                   :previous-pod-names #{"pg-0"}
                                   :targets            #{"pg-0"}}
                                  {:owner              nil
                                   :previous-pod-names #{"pg-1"}
                                   :targets            #{"pg-1"}}]}]]
                 @calls)))

        (testing "start and resume heal faults but leave probes running"
          (reset! calls [])
          (n/invoke! nemesis test-env
                     {:type :info :f :start :value :all})
          (is (= [:fault-stop :fault-stop] @calls))

          (reset! calls [])
          (n/invoke! nemesis test-env
                     {:type :info :f :resume :value :all})
          (is (= [:fault-stop :fault-stop] @calls)))

        (testing "setup and teardown stop both probes, kill first"
          (reset! calls [])
          (n/setup! nemesis test-env)
          (is (= [[:probe-stop 250] [:probe-stop 5000]
                  :fault-stop :fault-stop] @calls))

          (reset! calls [])
          (n/teardown! nemesis test-env)
          (is (= [[:probe-stop 250] [:probe-stop 5000]
                  :fault-stop :fault-stop] @calls)))))))

(deftest probe-default-interval-test
  (let [opts (atom [])]
    (with-redefs [probe/runner
                  (fn [_probe runner-opts]
                    (swap! opts conj runner-opts)
                    ::runner)]
      (pod-nemesis {:probe? true}
                   {:probe? true :probe-interval-ms 100}
                   "/tmp")
      (is (= [{:interval-ms 5000} {:interval-ms 100}] @opts)))))

(deftest disabled-probe-does-not-create-runner-test
  (with-redefs [probe/runner
                (fn [& _]
                  (throw (ex-info "runner should not be created" {})))]
    (is (some? (pod-nemesis nil nil "/tmp")))
    (is (some? (pod-nemesis {:probe? false} nil "/tmp")))))

(deftest single-fault-probe-test
  (let [calls (atom [])]
    (with-redefs [probe/runner
                  (fn [_probe _opts]
                    (swap! calls conj :runner)
                    ::runner)
                  probe/start!
                  (fn [_runner _test context _probe-context]
                    (swap! calls conj [:probe-start (:fault-kind context)]))
                  probe/stop!
                  (fn [_runner]
                    (swap! calls conj :probe-stop))
                  k8s/pods      (fn [& _]
                                  {:items [{:metadata {:name "pg-0"}}]})
                  exp/stop!     (fn [& _])
                  exp/apply!    (fn [& _])]
      (let [nemesis (pod-nemesis {:probe? true} nil "/tmp")]
        (is (= [:runner] @calls))
        (reset! calls [])
        (n/invoke! nemesis test-env
                   {:type :info :f :kill :value :all})
        (is (= [[:probe-start :kill]] @calls))
        (reset! calls [])
        (n/invoke! nemesis test-env
                   {:type :info :f :pause :value :all})
        (is (= [] @calls))))))

(deftest probe-target-info-captured-before-apply-test
  (let [calls      (atom [])
        rs-owner   {:kind       "ReplicaSet"
                    :name       "rs-1"
                    :uid        "rs-uid"
                    :controller true}
        pods-state (atom {:items [{:metadata {:name            "pg-0"
                                              :uid             "uid-0"
                                              :ownerReferences [rs-owner]}}
                                  {:metadata {:name            "pg-1"
                                              :uid             "uid-1"
                                              :ownerReferences [rs-owner]}}]})]
    (with-redefs [probe/runner (fn [_ _] ::runner)
                  probe/start! (fn [_ _ _context probe-context]
                                 (swap! calls conj probe-context))
                  probe/stop!  (fn [_])
                  k8s/pods     (fn [& _] @pods-state)
                  exp/apply!   (fn [& _] (reset! pods-state {:items []}))
                  exp/stop!    (fn [& _])]
      (let [nemesis (pod-nemesis {:probe? true} nil "/tmp")]
        (n/invoke! nemesis test-env
                   {:type :info :f :kill :value :all})
        (is (= [{:owner              {:kind "ReplicaSet"
                                      :name "rs-1"
                                      :uid  "rs-uid"}
                 :previous-pod-names #{"pg-0" "pg-1"}
                 :targets            #{"pg-0" "pg-1"}}]
               (:target-info (last @calls))))))))

(deftest failed-apply-does-not-start-probe-test
  (let [starts (atom 0)]
    (with-redefs [probe/runner (fn [& _] ::runner)
                  probe/stop! (fn [& _])
                  probe/start! (fn [& _] (swap! starts inc))
                  k8s/pods (fn [& _]
                             {:items [{:metadata {:name "pg-0"}}]})
                  exp/stop! (fn [& _])
                  exp/apply! (fn [& _] (throw (ex-info "apply failed" {})))]
      (let [nemesis (pod-nemesis {:probe? true} {:probe? true} "/tmp")]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo
                              #"apply failed"
                              (n/invoke! nemesis test-env
                                         {:type :info
                                          :f :kill
                                          :value :all})))
        (is (zero? @starts))))))