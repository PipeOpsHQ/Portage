# Changelog

## Unreleased

### Added

- `Policy.spec.clusterObjects.excludeGVKs` skips matching CRDs and CRs
  (Gateway API experimental channel, dest admission, version skew).

### Docs

- Kind e2e documents SeaweedFS `weed mini` as the CI object store
  (`S3_IMAGE`, bucket, and keys). Cutover no longer points at `E2E_FULL`.
- Capsule registration no longer says one `TenantOwner` updates both
  Capsule users and Tenant owners. `spec.aggregate` only fills
  `CapsuleConfiguration.status.users`. Admission reads
  `Tenant.status.owners`. Policy phase `backup not useful` is documented
  as independent of a healthy `replicaLag`.

### Fixed

- Live `clusterObjects` sync now skips `Sync`+`Attest` (the per-object
  Create/Update/Get calls) when the source object graph's content digest
  matches the last successful pass, instead of redoing all ~340+ objects'
  worth of API calls on every reconcile (every 5-15s during an active
  Replicate/Cutover). A cached match is still re-verified every 2 minutes
  so dest-side drift the digest can't see isn't missed forever.
- Cutover now computes dest readiness for `ClassStateless` workloads
  (scaling them up on dest during `Promoting`/`WaitingReady`/`Switching`,
  then reading `workloads.Ready`). `runCutover` previously only iterated
  `Inventory.Stateful()`, which excludes `ClassStateless` by definition, so
  a Policy with a Deployment left that workload's readiness unset forever
  and `WaitingReady` never advanced, no matter how long the Deployment had
  already been `Available` on dest.
- VolSync `LagZero`/`Probe` no longer report synced while the destination
  `ReplicationDestination` is `spec.paused` (set when a live user pod
  already mounts the dest PVC). A paused destination keeps whatever
  `status.lastSyncTime` it had before the pause, so without this check a
  Cutover could promote destination data that had stopped moving an
  unknown amount of time earlier and still see `lag=0`.
- Replicate prune treats a missing VolSync API as nothing to delete. A
  cluster without the ReplicationSource CRD used to log that 404 on every
  reconcile (`the server could not find the requested resource`).
- Before a Capsule-labeled namespace create, Portage appends the
  destination caller to `Tenant.spec.owners` (`clusterRoles: ["admin"]`)
  and, when `CapsuleConfiguration.status.users` does not already list
  that subject, creates a `TenantOwner` labeled
  `projectcapsule.dev/tenant`. `spec.aggregate` is left at its default,
  which only registers a Capsule user. It does not write
  `Tenant.spec.owners`. Namespace create waits until `status.owners`
  lists the subject, which is the list Capsule admission reads. A
  namespace that already exists without a Tenant ownerReference is still
  not adopted. An empty `SelfSubjectReview` username is still only a hint.
- A Restore that fails while applying on the destination (namespace
  missing, admission, conflict) stays `Rehydrating` and retries. It does
  not set `completionTime`. A Restore already `Failed` with one of those
  messages is resumed. Preflight with nothing restorable, a missing
  Policy, an unsupported type, and Cutover rollback stay terminal.
- Restore reads destination Deployment, StatefulSet, and DaemonSet
  readiness on every reconcile, including a stateless workload.
  `readyReplicas >= 1` (DaemonSet `numberReady`) marks it Ready. A
  Deployment that is already Available no longer sits in `WaitingReady`.
- Capsule namespace admission tells the operator when the SelfSubjectReview
  subject is already a Tenant owner and is still not a Capsule user. Capsule
  0.14 stamps the Tenant ownerReference only from the namespace mutating
  webhook, and that webhook runs only for a Capsule user or a Capsule
  administrator. `CapsuleConfiguration.status.users` is that list. It is
  copied from `spec.users` and from `TenantOwner` objects, not from
  `Tenant.spec.owners`. An Entra service principal added only to the Tenant
  is skipped, and the validating webhook then rejects the tenant label with
  no ownerReference. The error names `CapsuleConfiguration spec.users` for
  that subject. When the destination can be read, it says whether
  `status.owners` and `status.users` already contain the subject.
- Capsule admission names the subject the destination API server
  authenticated (`SelfSubjectReview`), and tells the operator to add that
  subject to destination `Tenant.spec.owners`. For
  `destination.azure.credentialsSecret` the username is the Entra service
  principal object ID (the token `oid` claim, which `kubectl auth whoami`
  prints), `kind: User`. The kubeconfig user `clusterUser` is the API
  username only when the user kubeconfig has a client certificate. The
  application `clientID` is a different value. When the review returns no
  username, the message still says to set `spec.owners` and spells out
  those two values. The hub ServiceAccount is the caller only when the
  destination is this cluster.
- Cluster-object sync unions Capsule `Tenant.spec.owners` by kind and
  name. A destination-only owner stays across the next sync, including
  an owner the source has since dropped. Other destination-only fields
  are still replaced by the source object. `clusterObjects.excludeGVKs`
  entry `capsule.clastix.io/Tenant` stops mirroring that Tenant.
  Namespace creates (cluster objects and the VolSync destination
  namespace) use the same owner hint.
- A reconcile error, including `the object has been modified`, is
  retried. Status writes use `RetryOnConflict`. Any error that remains
  is logged and the Action, Policy, or ClusterPair is requeued. Returning
  that error made controller-runtime drop `RequeueAfter`, so one conflict
  between the Policy label write and the Action status write stopped
  further reconciles until the pod restarted. Every Action reconcile logs
  its type, phase, and name before doing other work. Discovery is
  abandoned after two minutes because client-go discovery ignores the
  reconcile context. The discovery HTTP call can outlive that attempt
  until the socket closes. AKS ARM calls use a 20s per-try timeout.
- Cross-cluster clients cancel a timed-out request. The bearer transport
  cloned the request with `http.Request.Clone`, which drops `Request.Cancel`,
  and did not unwrap `CancelRequest`. After `rest.Config` timeout (~30s)
  client-go logged `unable to cancel request` and the reconcile goroutine
  never returned, so that Action stayed silent until the controller pod
  restarted. Token refresh no longer holds its lock across the cloud call.
- Capsule namespaces are created with `capsule.clastix.io/tenant` already
  set, and only after the destination Tenant exists. Tenants are applied
  before Namespaces. A destination namespace that already exists without a
  Tenant ownerReference is not patched (Capsule will not adopt it). The
  Action error names the destination subject (the bullet above) and says
  to delete that namespace before retrying. A
  Forbidden or BadRequest admission denial on the namespace itself is
  returned with that owner step. It is not treated as a skipped list.
  Updates keep the destination Tenant ownerReference instead of stripping
  it. A forbidden `capsule.clastix.io/tenants` list is returned instead of
  skipped.
- Restore strips `fsGroup: 0` and any Postgres `fsGroup` before the dest
  object is created. Heal ran after the first pod mount, so a PVC that
  cold Replicate had already filled came up with `server.key` group-writable
  while status still listed `strip-root-fsgroup`.
- Each workload gets its own restic repository
  (`<object-store URL>/<namespace>/<name>`) and secret
  `portage-restic-<workload>`. One random password per namespace against
  one ClusterPair URL made every later tenant fail with
  `wrong password or no key found`.
- Backup and Restore Actions reconcile on their own queue, apart from
  Replicate. A new Action is logged as Pending before the status write.
  Failure backoff caps at 30s. `replicate.enabled: false` deletes
  `replicate-<policy>` even without the `portage.io/live-replica` label.
- Dest restic waits until the ReplicationSource has `lastSyncTime`.
  Creating both movers together made source and dest `restic init` the
  same empty repository and damaged the key (`ciphertext verification failed`).
- Dest restic pauses while a Running user pod mounts the PVC, and the
  mover Job is deleted. Direct copyMethod was restoring source PGDATA,
  including `postmaster.pid`, under the live postmaster.
- A logical dump is replayed once per Restore Action. A later reconcile
  that is still `Rehydrating` does not exec `psql` again.
- ReplicationSource and ReplicationDestination are deleted when the source
  PVC is gone, and leftover Portage pairs are pruned when the workload
  leaves the inventory.
- `replicate.enabled: false` deletes the live Replicate Action. The Action
  worker runs four reconciles at a time, and a new Action is marked
  `Pending` as soon as it is picked up.
- Kind e2e serves S3 with SeaweedFS `weed mini` (`chrislusf/seaweedfs:4.48`)
  on the src kind node. `quay.io/minio/minio` and `quay.io/minio/mc` return
  401 to anonymous pulls, which failed the kind job before any check ran.
- Dest workloads drop `fsGroup: 0`, and Postgres drops any `fsGroup`.
  Kubelet ORs `0660` onto the volume when the dest pod mounts, which is
  after restic has written `server.key` as `0600`. Clearing it only on
  the mover left the restored Postgres pod in CrashLoopBackOff. Dest
  restic no longer sets `fsGroup` at all (runAsUser stays the engine UID).
- A NotReady Node object whose name is a source hostname no longer counts
  as a dest node. VolSync Direct resolves `spec.nodeName` of the pod that
  mounts the PVC and will pin the mover to that ghost.
- Dest Replicate deletes dest user pods (not only mover Jobs) whose
  `kubernetes.io/hostname` pin is not a dest node. VolSync Direct
  AffinityFromVolume copies that pin from a Pending dest STS pod onto the
  next mover Job, which is why deleting the Job alone did not stick.
- Dest restic `moverSecurityContext` no longer sets `fsGroup: 0`. Kubelet
  was chmod-ing restored PGDATA `g+rw`, and Postgres then refused
  `server.key` (`u=rw (0600)`). Dest movers restore as the engine UID
  (999 for Postgres/Redis). `fsGroup: 0` still enables privileged movers
  (DAC_OVERRIDE) so source restic can read mode 700 data.
- Dest-local K8up/Velero no longer mount VolSync restic cache PVCs
  (`volsync-*-cache`, including legacy `volsync-portage-*-cache`).
  Replicate/Backup label those claims `velero.io/exclude-from-backup=true`,
  annotate `k8up.io/backup=false`, and delete backup Jobs already attached
  so dest movers are not stuck Multi-Attach. Cluster-object sync skips
  `k8up.io` / `velero.io` / `stash.appscode.com` so dest backup Schedules
  stay dest-local. User replica PVCs remain backupable.
- Logical dumps read `POSTGRES_USER`/`POSTGRES_DB` and `REDIS_PASSWORD`
  from the container environment (marketplace images do not use the
  engine defaults). Redis dumps to a temp file then stdout so
  `redis-cli --rdb /dev/stdout` fsync-on-pipe no longer fails a successful
  transfer.
- Generic PVC Backup uses the VolSync restic ReplicationSource (bytes
  processed / `lastSyncTime`) instead of returning "volsync is replicate,
  not backup" and depending on CSI snapshots or a live pod.
- Restore preflight skips a workload that lacks a useful artifact and
  restores the rest of the namespace; the Action fails only when nothing
  is restorable.
- `excludeGVKs` CRD-name, `group/kind`, `group/version/kind`, and resource
  forms all match the CRD object and its instances (including empty
  discovery Kind and GatewayClass → gatewayclasses).
- Dest Replicate strips source `kubernetes.io/hostname` pins from dest
  STS/Deploy/DS and deletes dest VolSync mover Jobs pinned to a hostname
  that does not exist on dest. Probe reports the pin if it is re-injected.
- Restore no longer patches Bound dest PVCs (VolSync already provisioned
  them). Clearing `spec.volumeName` was rejected as immutable and failed
  preflight whenever Replicate was already running.
- Restore updates existing dest StatefulSet/Deployment specs so
  RuntimeClass / nodeSelector sanitization actually lands.
- Dest VolSync restic/rclone/rsyncTLS sets empty `moverTolerations`;
  Sanitize strips hostname nodeSelector and gvisor RuntimeClass
  tolerations so Direct movers are not pinned to source-only nodes.
- Cluster-object sync retries dest Update on 409 Conflict (stale
  resourceVersion) instead of failing the CRD pass.
- Sanitize maps `spec.runtimeClassName` via `ClusterPair.spec.runtimeClassMap`
  (pod, workload template, CronJob). Unmapped classes are stripped so dest
  admission does not reject gvisor/kata/WASM/nvidia that exist only on source.
- Restic movers set `volsync.backube/privileged-movers=true` on the namespace
  when the workload declares neither `fsGroup` nor `runAsUser`, so VolSync
  grants `DAC_OVERRIDE` for marketplace images that own PVC data (mode 700,
  UID 999) via capabilities instead of a pod security context.
- Object-graph sync skips dest-local `ServiceCIDR` / `IPAddress` (immutable
  cluster CIDR). Applying source `ServiceCIDR/kubernetes` onto dest used to
  fail the whole pass, so namespaces never landed.
- Replicate provisions dest PVCs (source size, `storageClassMap`) before
  VolSync `destinationPVC`, uses realized StatefulSet claim names
  (`<template>-<sts>-<ordinal>`), and does not report Stateless Ready unless
  dest exists.
- Dual-cluster Replicate no longer falls back dest→source on Resolve
  failure (that wrote ReplicationDestination on the source cluster).
  Misplaced VolSync CRs are deleted; cluster-object sync skips VolSync
  and CapsuleConfiguration; source deletions Delete dest instead of
  Update; restic `moverSecurityContext` copies the workload fsGroup.

## [0.2.0] - 2026-09-15

### Added

- `Policy.spec.clusterObjects`: live API-graph backup / replicate / restore
  (dest Get is the probe; not an etcd dump)
- Live Replicate: Action stays CatchingUp and re-attests dest; Policy
  `replicate.enabled` keeps one `replicate-<policy>` Action running
- VolSync ObjectStore uses restic (incremental) and dest schedule-pull;
  `ClusterRef.address` for dest→source Postgres WAL; e2e asserts dest PVC bytes
- Kind e2e installs VolumeSnapshot CRDs (VolSync requires them even for Direct),
  copies restic secrets to dest, and serves MinIO on the src kind node IP
- `ClusterRef` azure / aws / gcp auth (Entra ID, IAM, ADC) in addition to kubeconfig
- `Plugin` CR + `Policy.spec.backup/restore/replicate.mover` to hot-swap
  Velero, restic, or any webhook mover without rebuilding the hub
- Kind e2e pulls MinIO from `quay.io/minio` (Docker Hub `minio/minio` is gone)

### Fixed

- Classifier skips VolSync cache/clone PVCs so restic does not nest
  ReplicationSources (cache-of-cache) and starve the user PVC sync

### Docs

- Classifier, cutover, CLI, and e2e pages document the VolSync cache skip
  and that ObjectStore defaults to restic (rclone is an override)
- Push to `main` with `feat`/`fix` since the last tag cuts a GitHub Release
  (GoReleaser + `ghcr.io/pipeopshq/portage:<tag>`). `docs:`/`chore:`/`ci:` do not.

## [0.1.0] - 2026-08-25

### Added

- CRDs: ClusterPair, Policy, Action
- Classifier, usefulness-gated backup, restore/cutover probe gates
- Dual-cluster clients, object-store dumps, dest Sanitize-apply
- VolSync rclone.conf + rsyncTLS PSK secrets
- Postgres replicator role, source Service, dest pg_basebackup Job
- SigV4 S3 store, Helm chart, kind two-cluster e2e
- CLI `portage inventory`, GitHub Pages docs at https://pipeopshq.github.io/Portage/
