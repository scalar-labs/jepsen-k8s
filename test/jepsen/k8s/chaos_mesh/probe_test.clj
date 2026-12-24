(ns jepsen.k8s.chaos-mesh.probe-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.k8s.chaos-mesh.probe :as probe])
  (:import (java.util.concurrent CountDownLatch TimeUnit)))

(deftest runner-samples-until-stopped-test
  (let [calls  (atom 0)
        latch  (CountDownLatch. 2)
        p      (reify probe/Probe
                 (sample! [_ _test _context]
                   (swap! calls inc)
                   (.countDown latch)
                   {:ok true}))
        runner (probe/runner p {:interval-ms 5 :stop-timeout-ms 1000})]
    (try
      (probe/start! runner {} {:fault-kind :stress})
      (is (.await latch 1 TimeUnit/SECONDS))
      (probe/stop! runner)
      (let [stopped-at @calls]
        (Thread/sleep 30)
        (is (= stopped-at @calls)))
      (finally
        (probe/stop! runner)))))

(deftest runner-isolates-sample-failures-test
  (let [latch  (CountDownLatch. 2)
        p      (reify probe/Probe
                 (sample! [_ _test _context]
                   (.countDown latch)
                   (throw (ex-info "sample failed" {}))))
        runner (probe/runner p {:interval-ms 5 :stop-timeout-ms 1000})]
    (try
      (probe/start! runner {} {:fault-kind :stress})
      (is (.await latch 1 TimeUnit/SECONDS)
          "a failed sample does not stop later samples")
      (finally
        (probe/stop! runner)))))

(deftest runner-adds-a-probe-run-id-test
  (let [contexts (atom [])
        latch    (CountDownLatch. 2)
        p        (reify probe/Probe
                   (sample! [_ _test context]
                     (swap! contexts conj context)
                     (.countDown latch)))
        runner   (probe/runner p {:interval-ms 5 :stop-timeout-ms 1000})]
    (try
      (probe/start! runner {} {:fault-kind :stress})
      (is (.await latch 1 TimeUnit/SECONDS))
      (is (string? (:probe-run-id (first @contexts))))
      (is (apply = (map :probe-run-id @contexts)))
      (finally
        (probe/stop! runner)))))

(deftest runner-passes-probe-context-test
  (let [seen   (atom nil)
        latch  (CountDownLatch. 1)
        p      (reify probe/Probe
                 (sample! [_ _test context]
                   (reset! seen context)
                   (.countDown latch)
                   {:ok true}))
        runner (probe/runner p {:interval-ms 5 :stop-timeout-ms 1000})]
    (try
      (probe/start! runner
                    {}
                    {:fault-kind :kill :targets ["pg-0"]}
                    {:target-info [{:owner nil}]})
      (is (.await latch 1 TimeUnit/SECONDS))
      (is (= [{:owner nil}] (:target-info @seen)))
      (is (= :kill (:fault-kind @seen)))
      (finally
        (probe/stop! runner)))))

(deftest runner-validation-test
  (let [p (reify probe/Probe
            (sample! [_ _test _context] nil))]
    (testing "the probe must implement Probe"
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"must satisfy Probe"
                            (probe/runner identity))))
    (testing "intervals and stop timeouts must be positive"
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"interval-ms"
                            (probe/runner p {:interval-ms 0})))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"stop-timeout-ms"
                            (probe/runner p {:stop-timeout-ms 0}))))))

(deftest validate-config-test
  (testing "absent options are left alone"
    (is (= {} (probe/validate-config {}))))
  (testing "valid probe options pass through"
    (is (= {:probe? true :probe-interval-ms 250}
           (probe/validate-config {:probe? true
                                   :probe-interval-ms 250}))))
  (testing "probe? must be a boolean"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"probe\? must be a boolean"
                          (probe/validate-config {:probe? "true"})))
    (is (= {:probe? :yes}
           (ex-data (try (probe/validate-config {:probe? :yes})
                         (catch clojure.lang.ExceptionInfo e e))))))
  (testing "probe-interval-ms must be a positive integer"
    (doseq [interval [0 -5 1.5 "250"]]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"probe-interval-ms must be a positive integer"
                            (probe/validate-config
                             {:probe-interval-ms interval}))))
    (is (= {:probe-interval-ms 0}
           (ex-data (try (probe/validate-config
                          {:probe-interval-ms 0})
                         (catch clojure.lang.ExceptionInfo e e)))))))
