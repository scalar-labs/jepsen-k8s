# jepsen-k8s

Kubernetes helpers for Jepsen tests.

Leiningen dependency:

```clojure
[com.scalar-labs/jepsen-k8s "0.1.0-SNAPSHOT"]
```

The goal is to keep Jepsen itself unchanged while providing reusable helpers for systems deployed on Kubernetes:

- `kubectl` / `helm` execution wrappers
- pod / service / node discovery
- pod log and event collection
- wait helpers
- Chaos Mesh based nemesis backends
- run artifact collection

This is intended to be a thin extraction target from existing Jepsen tests such as ScalarDB-on-Kubernetes tests.

## Design

```text
Jepsen test
  ├── db setup / lifecycle
  │     └── jepsen.k8s.*
  │          ├── kubectl / helm wrappers
  │          ├── pod/service/node discovery
  │          ├── wait
  │          └── logs/events/artifact collection
  │
  └── nemesis
        └── jepsen.k8s.chaos-mesh.*
             ├── NetworkChaos / PodChaos / TimeChaos / IOChaos skeletons
             └── apply/delete CRDs
```

## Basic usage

```clojure
(require '[jepsen.k8s.core :as k8s]
         '[jepsen.k8s.helm :as helm]
         '[jepsen.k8s.chaos-mesh.core :as chaos-mesh])

(def test
  {:k8s {:context "kind-jepsen"
         :namespace "jepsen-test"}})

(k8s/kubectl! test :create :ns "jepsen-test")
(helm/install! test {:release "my-db"
                     :chart "./chart"
                     :namespace "jepsen-test"
                     :values ["values.yaml"]})
(k8s/wait! test {:namespace "jepsen-test"
                 :for "condition=Ready"
                 :resource "pod"
                 :selector "app=my-db"
                 :timeout "300s"})

(def nemesis
  (chaos-mesh/nemesis-package db interval faults))
```

Supported faults are `:partition`, `:packet`, `:kill`, `:pause`, `:clock`,
`:file-io`, and `:stress`. An optional fourth argument configures individual
fault packages. Each fault key takes a nested map, merged one level deep over
the defaults, so overriding one key of a fault keeps the rest:

```clojure
(def nemesis
  (chaos-mesh/nemesis-package
    db interval faults
    {:partition {:probe? true}
     :kill      {:targets [:all]
                 :probe? true}
     :file-io   {:volume-path "/var/lib/postgresql/data"
                 :file-path   "/var/lib/postgresql/data/pg_wal/**/*"
                 :pod-selector {:app "postgres"}}
     :stress    {:pod-selector {:app "postgres"}
                 :container-names ["postgres"]
                 :targets [:one]
                 :probe? true
                 :cpu {:workers 2 :load 80}
                 :memory {:workers 1
                          :size "256MB"
                          :oom-score-adj 0}}}))
```

`:file-io` requires `:volume-path` and `:file-path`. Its optional keys are
`:pod-selector` (defaults to every pod in the test namespace — this is the
fault's blast radius, so it is worth setting), `:container-names` (the first
container of each pod),
`:methods` (`[:read :write]`), `:errno` (5, EIO), `:percent` (100), and
`:targets` (`[:one]`). A `:targets` element that lists pod names has to be
nested, as in `[["pod-0" "pod-1"]]`, because each op uses one element as its
whole spec.

`:stress` requires `:cpu`, `:memory`, or both. CPU options are `:workers`
(default 1) and `:load` (default 100, from 0 through 100). Memory requires
`:size` (for example, `"256MB"` or `"25%"`) and optionally accepts `:workers`
(default 1) and `:oom-score-adj` (-1000 through 1000). Shared options are
`:pod-selector` (all pods in the test namespace), `:container-names` (the
first container of each pod), and `:targets` (`[:one]`).
Supplying both stressors applies both to the same selected pods. As with
`:file-io`, an explicit pod-name target must be nested.

Set `:probe?` to `true` to log compact cgroup CPU and memory samples from each
targeted container while StressChaos is active. Pressure values use the latest
10-second average. CPU usage is logged as average cores and throttling as a
percentage, both normalized by the measured time since the previous sample.
OOM kills are logged as changes since the previous sample. The probe is
best-effort and does not change the Jepsen result. It runs every 5000 ms by
default; set `:probe-interval-ms` to a positive integer to change the interval.
The target image must provide `sh` and access to its cgroup files.

The `:partition` fault can also sample connectivity while the partition is
active. Set `:probe?` to `true`; `:probe-port` defaults to 22 and can be set to
any port. Every 5000 ms, the probe checks a rotating batch of pod-to-pod
directions from inside the source pod and logs each connection by source and
target. `:probe-sample-size` controls how many connections are checked per
sample and defaults to 3; the ordered pairs rotate round-robin, so all of them
are covered across samples. A successful connection and a refused connection
both count as reachable, so the port does not need to be open; only a timeout is
reported as blocked. Samples go to the console and `jepsen.log`, like the stress
probe; set `:probe-interval-ms` to change the interval. The probe runs in each
pod's first container and needs `bash` and `timeout`. Each sample costs at most
`:probe-sample-size` `kubectl exec` calls. The probe is observational and does
not compare its findings against the applied grudge: a sample taken before
Chaos Mesh has reconciled may show reachable connections, which is not a probe
failure.

The `:kill` and `:pause` faults can also log pod status after the fault is
applied. Set `:probe?` to `true` under `:kill` or `:pause` to give that fault an
independent probe; it starts when its fault is applied and keeps sampling until
teardown. Every 5000 ms, by default — set `:probe-interval-ms` to a positive
integer to change the interval — the probe lists the pods in the test namespace
and reports the current pods of each controller-owner group captured before the
fault, with a name, UID, phase, readiness, and container restart count per pod,
plus the previous and current pod-name sets of each group. Comparing the two
sets identifies the pods the fault removed and the pods that replaced them;
pre-existing sibling pods under the same owner stay visible as context, and a
StatefulSet pod recreated under the same name appears in both sets while its
entry shows its new UID. A failed listing is reported as an error per target
with its message. Samples go to the console and `jepsen.log`, like the other
probes. The probe is observational and does not change the Jepsen result, and
unlike the stress and partition probes it needs no image or shell in the pods
because it only reads the Kubernetes API.

## Notes

- This project assumes an existing kubeconfig/context. It should work with kind, GKE, EKS, AKS, or self-hosted clusters as long as `kubectl` and `helm` can access the target cluster.
- Cloud-specific cluster provisioning is intentionally out of scope for the first version.
- Chaos Mesh availability depends on RBAC, CNI, PodSecurity, and cluster capabilities.
- `chaos-mesh/setup!` pins `chaos-daemon` to the container runtime the cluster's nodes report. The chart defaults to Docker, which no cluster on Kubernetes 1.24 or later runs, and a mismatched runtime leaves every fault but pod chaos unable to inject while still looking applied. The detected values are passed as the first Helm values file, so both `:values` and `:set` override them by Helm's usual precedence: a later `-f` beats an earlier one, and `--set` beats every `-f`. This matters on k3s and RKE2, whose containerd socket is `/run/k3s/containerd/containerd.sock` rather than the detected `/run/containerd/containerd.sock`.
- Pinning `chaosDaemon.runtime` requires `chaosDaemon.socketPath` beside it — the two are one setting in two keys, and a runtime paired with someone else's socket path injects nothing. `setup!` throws rather than install a mismatched pair, and also throws when the runtime can be neither detected nor pinned, rather than fall back to the chart's Docker default.
- The file I/O nemesis needs amd64 nodes. Chaos Mesh injects `IOChaos` with `toda`, whose binary is x86-64 even in the arm64 `chaos-daemon` image, so it dies under emulation and no fault is ever applied. A test that includes the `:file-io` fault checks every node's architecture during nemesis setup and throws before the run starts if any node is not amd64; there is no way to skip the check, because a run whose faults never inject reports no anomalies for the wrong reason.
