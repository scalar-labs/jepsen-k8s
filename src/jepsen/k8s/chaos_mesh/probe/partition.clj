(ns jepsen.k8s.chaos-mesh.probe.partition
  "Observes NetworkChaos partitions through pod-to-pod TCP checks.

  The probe is observational: each sample checks a rotating batch of ordered pod
  pairs and logs the result of every checked connection, so a sample taken
  before Chaos Mesh has reconciled the partition may report reachable
  connections without fault. It never compares a sample against the requested
  grudge, so an early reachable sample is expected, not a probe failure.

  The probe runs inside each pod, so traffic is shaped by the same partition as
  the application. The target port does not have to be open: a successful
  connection and a refused connection both prove the network path works. Only
  a timeout counts as blocked."
  (:require [clojure.string :as str]
            [jepsen.k8s.chaos-mesh.probe :as probe]
            [jepsen.k8s.core :as k8s]))

(def default-sample-size
  "Default number of connections checked per sample."
  3)

(def ^:private check-script
  "Runs in the source pod. $1 is the target IP and $2 the port.

  A refused connection still proves the path is open, so the port may be
  closed. GNU timeout exits 124 on timeout; BusyBox timeout lets the target die
  by signal, so the shell sees 128 + SIG (143 for TERM, 137 for KILL)."
  (str
   "if ! command -v bash >/dev/null 2>&1 || "
   "! command -v timeout >/dev/null 2>&1; then\n"
   "  printf no-probe-tool\n"
   "  exit 0\n"
   "fi\n"
   "output=$(LC_ALL=C timeout 1 bash -c \"exec 3<>/dev/tcp/$1/$2\" 2>&1)\n"
   "status=$?\n"
   "if [ \"$status\" -eq 0 ]; then\n"
   "  printf reachable\n"
   "# GNU timeout returns 124; BusyBox returns 128 + signal.\n"
   "elif [ \"$status\" -eq 124 ] || [ \"$status\" -ge 128 ]; then\n"
   "  printf blocked\n"
   "else\n"
   "  case \"$output\" in\n"
   "    *\"Connection refused\"*|*\"Connection reset\"*)\n"
   "      printf reachable ;;\n"
   "    *) printf probe-error ;;\n"
   "  esac\n"
   "fi\n"))

(defn- pod-addresses
  "Pod name -> pod IP for every pod in namespace that has an IP."
  [test namespace]
  (into {}
        (keep (fn [pod]
                (when-let [ip (get-in pod [:status :podIP])]
                  [(get-in pod [:metadata :name]) ip])))
        (:items (k8s/pods test {:namespace namespace}))))

(defn- ordered-pairs
  "Every ordered source/target pair, sorted for a stable rotation."
  [addresses]
  (->> (for [[source _] addresses
             [target ip] addresses
             :when (not= source target)]
         {:from source :to target :ip ip})
       (sort-by (juxt :from :to))
       vec))

(defn- next-pairs
  "Takes at most sample-size pairs from the cursor, wrapping around."
  [pairs sample-size cursor]
  (let [n (count pairs)]
    (if (zero? n)
      []
      (let [start    (mod @cursor n)
            size     (min sample-size n)
            selected (->> (concat (subvec pairs start)
                                  (subvec pairs 0 start))
                          (take size)
                          vec)]
        (swap! cursor #(mod (+ % size) n))
        selected))))

(defn- check-connectivity
  "Checks one direction from source to the target IP. Returns :reachable,
  :blocked, or an error map."
  [test namespace source target-ip port]
  (try
    (let [output (-> (k8s/kubectl! test
                                   :exec source
                                   :-n namespace
                                   :--request-timeout "10s"
                                   :-- :sh :-c check-script
                                   :jepsen-probe target-ip (str port))
                     str/trim)]
      (case output
        "reachable" :reachable
        "blocked"   :blocked
        "no-probe-tool"
        {:status :error :error "pod lacks bash or timeout"}
        "probe-error"
        {:status :error :error "TCP probe failed"}
        {:status :error :error (str "unexpected probe output: " output)}))
    (catch Exception e
      {:status :error :error (.getMessage e)})))

(defn- check-pair
  [test namespace port {:keys [from to ip]}]
  (let [observed (check-connectivity test namespace from ip port)]
    (if (keyword? observed)
      {:from from :to to :status observed}
      {:from from :to to :status :error :error (:error observed)})))

(defrecord PartitionProbe [cursor]
  probe/Probe
  (sample! [_ test {:keys [namespace] :as context}]
    (let [probe-config (:probe context)
          addresses   (pod-addresses test namespace)
          port        (:port probe-config)
          sample-size (:sample-size probe-config default-sample-size)
          selected    (next-pairs (ordered-pairs addresses) sample-size cursor)
          connections (->> selected
                           (pmap #(check-pair test namespace port %))
                           (sort-by (juxt :from :to))
                           vec)
          count-status (fn [status]
                         (count (filter #(= status (:status %)) connections)))]
      {:checked     (count connections)
       :blocked     (count-status :blocked)
       :reachable   (count-status :reachable)
       :errors      (count-status :error)
       :connections connections})))

(defn probe
  []
  (->PartitionProbe (atom 0)))
