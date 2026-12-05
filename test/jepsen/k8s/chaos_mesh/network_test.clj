(ns jepsen.k8s.chaos-mesh.network-test
  (:require [clojure.test :refer [deftest is testing]]
            [clj-yaml.core :as yaml]
            [jepsen.k8s.chaos-mesh.experiment :as exp]
            [jepsen.k8s.chaos-mesh.network :as network]
            [jepsen.k8s.chaos-mesh.probe :as probe]
            [jepsen.k8s.core :as k8s]
            [jepsen.nemesis :as n]))

(def ^:private pod-grudge #'network/pod-grudge)
(def ^:private grudge->rules #'network/grudge->rules)
(def ^:private make-partition-manifest #'network/make-partition-manifest)
(def ^:private partition-chaos-names #'network/partition-chaos-names)
(def ^:private apply-partition! #'network/apply-partition!)
(def ^:private pod-targets #'network/pod-targets)
(def ^:private validate-probe-config #'network/validate-probe-config)
(def ^:private partition-nemesis #'network/partition-nemesis)

(def pods ["pg-0" "pg-1" "pg-2"])

(deftest pod-grudge-keys-are-pods
  (testing ":one isolates a single pod from the rest"
    (let [grudge (pod-grudge pods :one)]
      (is (= (set pods) (set (keys grudge))))
      ;; exactly one pod is cut off from both others
      (let [[loner cut] (first (filter (fn [[_ v]] (= 2 (count v))) grudge))]
        (is (= (disj (set pods) loner) cut))
        ;; the others can only not reach the loner
        (doseq [[pod v] (dissoc grudge loner)]
          (is (= #{loner} v) (str pod)))))))

(deftest grudge->rules-mirrors-drop-all
  (testing "each node drops inbound traffic from exactly its grudge set"
    (let [grudge (pod-grudge pods :one)
          rules  (grudge->rules grudge)
          ;; reconstruct, for every node, the set it should drop from
          reconstructed (into {}
                              (for [{:keys [nodes sources]} rules
                                    node nodes]
                                [node (set sources)]))]
      (is (= grudge reconstructed)))))

(deftest grudge->rules-handles-asymmetric-grudge
  (testing "an asymmetric grudge yields per-node rules, no info lost"
    (let [grudge {"a" #{"b"}        ; a drops from b, but b does not drop from a
                  "b" #{}
                  "c" #{"a" "b"}}
          rules  (grudge->rules grudge)
          reconstructed (into {}
                              (for [{:keys [nodes sources]} rules
                                    node nodes]
                                [node (set sources)]))]
      ;; empty drop-sets produce no rule
      (is (= {"a" #{"b"} "c" #{"a" "b"}} reconstructed)))))

(deftest partition-manifest-blocks-sources-into-nodes
  (let [test {:k8s {:namespace "jepsen-postgres"}}
        manifest (yaml/parse-string
                  (make-partition-manifest test "partition-0"
                                           ["pg-0"] ["pg-1" "pg-2"]))
        sel (get-in manifest [:spec :selector :pods :jepsen-postgres])
        tgt (get-in manifest [:spec :target :selector :pods :jepsen-postgres])]
    (is (= "partition" (get-in manifest [:spec :action])))
    ;; :from blocks target -> selector, i.e. drops inbound on the selector node
    (is (= "from" (get-in manifest [:spec :direction])))
    (is (= ["pg-0"] sel))
    (is (= ["pg-1" "pg-2"] tgt))
    ;; labelled so the whole partition can be torn down together
    (is (= "true" (get-in manifest [:metadata :labels :jepsen-partition])))
    (is (= "chaos-mesh" (get-in manifest [:metadata :namespace])))))

(deftest grudge->rules-is-deterministic
  (testing "nodes, sources, and rule order are stable for a given grudge"
    (let [grudge {"pg-2" #{"pg-1" "pg-0"}
                  "pg-1" #{"pg-0"}
                  "pg-0" #{"pg-1"}}]
      (is (= (grudge->rules grudge) (grudge->rules grudge)))
      (is (= [{:nodes ["pg-0"]        :sources ["pg-1"]}
              {:nodes ["pg-1"]        :sources ["pg-0"]}
              {:nodes ["pg-2"]        :sources ["pg-0" "pg-1"]}]
             (grudge->rules grudge))))))

(deftest pod-targets-respects-spec
  (is (= 1 (count (pod-targets pods :one))))
  (is (every? (set pods) (pod-targets pods :one)))
  (is (= (set pods) (set (pod-targets pods :all)))))

(deftest empty-pods-do-not-throw
  (testing "no pods yields an empty grudge / selection instead of throwing"
    (doseq [spec [:one :majority :majorities-ring :minority-third]]
      (is (= {} (pod-grudge [] spec)) (str spec)))
    (doseq [spec [nil :one :minority :majority :minority-third :all]]
      (is (= [] (pod-targets [] spec)) (str spec)))))

(deftest listing-failure-propagates-instead-of-false-heal
  (testing "a failed NetworkChaos listing surfaces rather than reporting healed"
    (with-redefs [k8s/kubectl-lines! (fn [& _] (throw (ex-info "api down" {})))]
      (is (thrown? clojure.lang.ExceptionInfo
                   (partition-chaos-names {}))))))

(deftest apply-partition-rolls-back-on-failure
  (testing "a mid-apply failure tears down already-applied rules, then throws"
    (let [list-calls (atom 0)]
      (with-redefs [k8s/kubectl-lines! (fn [& _] (swap! list-calls inc) [])
                    exp/apply! (fn [& _] (throw (ex-info "boom" {})))]
        (is (thrown? clojure.lang.ExceptionInfo
                     (apply-partition! {:k8s {:namespace "ns"}}
                                       {"pg-0" #{"pg-1"} "pg-1" #{"pg-0"}}
                                       "/tmp")))
        ;; listed once for the pre-clear and once for the rollback
        (is (= 2 @list-calls))))))

(deftest partition-probe-config-validation-test
  (testing "probe options are validated before a run starts"
    (is (= {:probe? true :probe-port 5432 :probe-sample-size 2}
           (validate-probe-config {:probe? true
                                   :probe-port 5432
                                   :probe-sample-size 2})))
    (is (= {:probe? true}
           (validate-probe-config {:probe? true})))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"probe\? must be a boolean"
                          (validate-probe-config {:probe? :yes})))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"probe-port"
                          (validate-probe-config {:probe? true :probe-port 0})))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"probe-interval-ms"
                          (validate-probe-config {:probe-interval-ms 0})))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"probe-sample-size"
                          (validate-probe-config {:probe-sample-size 0})))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"probe-sample-size"
                          (validate-probe-config {:probe-sample-size 1.5})))))

(deftest partition-probe-lifecycle-test
  (let [calls (atom [])]
    (with-redefs [probe/runner
                  (fn [_probe opts]
                    (swap! calls conj [:runner opts])
                    ::runner)
                  probe/start!
                  (fn [_runner _test context]
                    (swap! calls conj [:probe-start context]))
                  probe/stop!
                  (fn [_runner]
                    (swap! calls conj :probe-stop))
                  k8s/pod-names (fn [& _] ["pg-0" "pg-1"])
                  k8s/kubectl-lines! (fn [& _] [])
                  exp/stop! (fn [& _] (swap! calls conj :fault-stop))
                  exp/apply! (fn [& _] (swap! calls conj :fault-apply))]
      (let [nemesis (partition-nemesis {:probe? true
                                        :probe-port 5432
                                        :probe-interval-ms 250
                                        :probe-sample-size 2}
                                       "/tmp")
            test    {:k8s {:namespace "database"}}]
        (is (= [[:runner {:interval-ms 250}]] @calls))

        (reset! calls [])
        (let [op (n/invoke! nemesis test
                            {:type :info
                             :f :start-partition
                             :value :one
                             :index 7})]
          (is (= [:probe-stop :fault-apply :fault-apply]
                 (take 3 @calls)))
          (is (= #{"pg-0" "pg-1"}
                 (set (keys (:isolated (:value op))))))
          (let [[event context] (last @calls)]
            (is (= :probe-start event))
            (is (= :partition (:fault-kind context)))
            (is (= "database" (:namespace context)))
            (is (= ["pg-0" "pg-1"] (:targets context)))
            (is (= {:port 5432 :sample-size 2} (:probe context)))
            (is (not (contains? context :rules)))
            (is (= 7 (:nemesis-op-index context)))))

        (reset! calls [])
        (n/invoke! nemesis test {:type :info :f :stop-partition :value nil})
        (is (= [:probe-stop] @calls))

        (reset! calls [])
        (n/setup! nemesis test)
        (is (= [:probe-stop] @calls))

        (reset! calls [])
        (n/teardown! nemesis test)
        (is (= [:probe-stop] @calls))))))

(deftest partition-probe-default-interval-test
  (let [opts (atom nil)]
    (with-redefs [probe/runner
                  (fn [_probe runner-opts]
                    (reset! opts runner-opts)
                    ::runner)]
      (partition-nemesis {:probe? true :probe-port 5432} "/tmp")
      (is (= {:interval-ms 5000} @opts)))))

(deftest partition-probe-defaults-test
  (let [context (atom nil)]
    (with-redefs [probe/runner (fn [& _] ::runner)
                  probe/stop! (fn [& _])
                  probe/start! (fn [_runner _test ctx]
                                 (reset! context ctx))
                  k8s/pod-names (fn [& _] ["pg-0"])
                  k8s/kubectl-lines! (fn [& _] [])]
      (n/invoke! (partition-nemesis {:probe? true} "/tmp")
                 {:k8s {:namespace "database"}}
                 {:type :info :f :start-partition :value :one})
      (is (= {:port 22 :sample-size 3} (:probe @context))))))

(deftest disabled-partition-probe-does-not-create-runner-test
  (with-redefs [probe/runner
                (fn [& _]
                  (throw (ex-info "runner should not be created" {})))]
    (is (some? (partition-nemesis {} "/tmp")))))

(deftest failed-partition-apply-does-not-start-probe-test
  (let [starts (atom 0)]
    (with-redefs [probe/runner (fn [& _] ::runner)
                  probe/stop! (fn [& _])
                  probe/start! (fn [& _] (swap! starts inc))
                  k8s/pod-names (fn [& _] ["pg-0" "pg-1"])
                  k8s/kubectl-lines! (fn [& _] [])
                  exp/stop! (fn [& _])
                  exp/apply! (fn [& _] (throw (ex-info "apply failed" {})))]
      (let [nemesis (partition-nemesis {:probe? true :probe-port 5432} "/tmp")]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo
                              #"apply failed"
                              (n/invoke! nemesis
                                         {:k8s {:namespace "database"}}
                                         {:type :info
                                          :f :start-partition
                                          :value :one})))
        (is (zero? @starts))))))
