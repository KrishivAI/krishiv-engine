---
description: "The Helm charts in the repository: what they install today, what they cannot do yet, and the steps in order."
---

# Kubernetes

**This is a preview for testing, not a supported form.** A release does not ship the charts; you install them from a
checkout of the repository. For an install that you use, take the [Docker Compose form](deployment.md).

## What works and what does not

| Part | Today |
|---|---|
| `platformd`: console, API, health and metrics | Runs, as one Pod, with a PostgreSQL that you provide |
| The engine's operator, which runs the `KrishivCluster` object that `platformd` makes for each compute | You install it from the engine's repository. No compute member has run on a real cluster yet |
| Computes made in the console | No: the chart sets none of the `KRISHIV_COMPUTES_KUBERNETES_*` settings |
| Managed tables and sample data | No: the chart does not set `KRISHIV_STORAGE_ROOT` |
| Volumes | No: the chart sets no object store |
| A reverse proxy's settings | No: the chart has no value for `KRISHIV_PUBLIC_TRUSTED_*` |
| More than one `platformd` | No: one replica, and an upgrade stops the old Pod before it starts the new one |

The chart has no value for further environment variables, so these limits cannot be lifted from a values file.

## Before you start

- Kubernetes 1.33 or later, `kubectl` and Helm.
- A PostgreSQL server that the cluster can reach, and an administrator's login to it.
- An image of `platformd` that the cluster can pull. The chart asks for `<images.registry>/platformd`, with the chart's
  `appVersion` as the tag unless `images.tag` is set.
- A checkout of the engine's repository, for two of its charts, and an image of `krishiv-cluster-operator` that the
  cluster can pull.
- A network plugin that enforces NetworkPolicy. Without one, the chart's policy has no effect.

The commands below run in the root of the checkout, on the cluster of your current `kubectl` context.

## Install

1. **Make the namespaces.** The second one is for compute members and takes only restricted Pods:

   ```sh
   kubectl create namespace krishiv
   kubectl create namespace krishiv-computes
   kubectl label namespace krishiv-computes pod-security.kubernetes.io/enforce=restricted \
     pod-security.kubernetes.io/enforce-version=latest
   ```

2. **Prepare the database.** As the administrator, make a database `krishiv` and run
   `crates/krishiv-platform-store/src/bootstrap_roles.sql` in it. It makes the platform's roles without passwords. Give
   each of the five its own, and hand the database to the owner role:

   ```sql
   ALTER ROLE krishiv_platform_owner PASSWORD '...';
   ALTER ROLE krishiv_platform_app PASSWORD '...';
   ALTER ROLE krishiv_platform_xorg PASSWORD '...';
   ALTER ROLE krishiv_platform_position PASSWORD '...';
   ALTER ROLE krishiv_platform_housekeeping PASSWORD '...';
   ALTER DATABASE krishiv OWNER TO krishiv_platform_owner;
   ```

3. **Make the Secret with the five addresses.** Write each to a file of its own, in the form
   `postgres://krishiv_platform_app:PASSWORD@HOST:5432/krishiv`, then:

   ```sh
   kubectl -n krishiv create secret generic krishiv-database \
     --from-file=database_owner_url=owner \
     --from-file=database_app_url=app \
     --from-file=database_xorg_url=xorg \
     --from-file=database_position_url=position \
     --from-file=database_housekeeping_url=housekeeping
   ```

   Delete the files afterwards.

4. **Run the migration.** The chart does not do it. Save this as `migrate.yaml`, with your image:

   ```yaml
   apiVersion: batch/v1
   kind: Job
   metadata: {name: migrate}
   spec:
     backoffLimit: 0
     template:
       spec:
         restartPolicy: Never
         containers:
           - name: migrate
             image: REGISTRY/platformd:TAG
             args: [migrate]
             env:
               - {name: KRISHIV_DATABASE_OWNER_URL_FILE, value: /run/secrets/krishiv/database_owner_url}
             volumeMounts:
               - {name: database, mountPath: /run/secrets/krishiv, readOnly: true}
         volumes:
           - {name: database, secret: {secretName: krishiv-database}}
   ```

   ```sh
   kubectl -n krishiv apply -f migrate.yaml
   kubectl -n krishiv wait --for=condition=Complete job/migrate --timeout=120s
   ```

   If the wait runs out, `kubectl -n krishiv logs job/migrate` says why.

5. **Write the values of the engine's operator.** Without them no compute member starts. Save this as
   `engine-operator.yaml`:

   ```yaml
   # The members' network policy finds their Pods by the first label, Kueue by the second.
   copiedLabels:
     - krishiv.ai/member
     - kueue.x-k8s.io/queue-name
   # The sign-in settings that platformd gives a member. The operator refuses all others.
   allowedSettings:
     - krishiv.auth.clientCa
     - krishiv.auth.clientCertificates=optional
     - krishiv.auth.mtls.*
     - krishiv.auth.principals.*
     - krishiv.auth.roles.*
     - krishiv.auth.impersonation.*
     - krishiv.auth.failureThrottle.*
   ```

   With these settings, whoever may write a `KrishivCluster` in the compute namespace decides who signs in to it. The
   operator may also delete any Pod there. So give nobody else rights on that namespace, and run
   nothing else in it, not even the computes of a second Krishiv install.

6. **Install the charts**, the resource definition first. The definition of `KrishivCluster` and the operator for it
   come from the engine's repository; `ENGINE` is the path of its checkout and `ENGINE_TAG` the tag of the operator's
   image. The engine's operator goes into the compute namespace, because it runs only the objects of its own namespace:

   ```sh
   helm install krishiv-engine-crds ENGINE/charts/krishiv-crds -n krishiv --wait
   helm install krishiv-cluster-operator ENGINE/charts/krishiv-cluster-operator -n krishiv-computes --wait \
     -f engine-operator.yaml --set image.tag=ENGINE_TAG
   helm install krishiv charts/krishiv -n krishiv --wait \
     --set images.registry=REGISTRY --set images.tag=TAG \
     --set installId=my-install \
     --set platformd.consoleUrl=https://console.example.com \
     --set platformd.allowPlainHttpInCluster=true
   ```

`--wait` ends when `platformd` answers `/readyz`. The repository's CI runs these steps on a `kind` cluster; it does not
go through the first sign-in, it uses a stand-in for the engine's definition, and it leaves out the engine's operator.

## What you must close yourself

- **`platformd` speaks plain HTTP inside the cluster**, on 8470 (console and API) and 8471 (health and metrics).
  `platformd.allowPlainHttpInCluster=true` says that you accept this. Put TLS in front of the Service, and add a
  NetworkPolicy that admits only your proxy to 8470 and only your monitoring to 8471.
- **Behind the proxy all callers share one address**, so they share one
  [sign-in limit](../reference/reverse-proxy.md#why-sign-in-needs-this).
- The chart's own policy covers compute members only: `platformd` alone may connect to them. What a member connects to
  is not limited.

## Values

| Value | Default | Meaning |
|---|---|---|
| `installId` | none, required | The name of this install |
| `computeNamespace` | `krishiv-computes` | Where members run |
| `images.registry`, `images.tag` | `ghcr.io/krishivai`, the chart's `appVersion` | Where the `platformd` image comes from |
| `platformd.databaseSecret` | `krishiv-database` | The Secret of step 3 |
| `platformd.consoleUrl` | none, required | The address people open in the browser |
| `platformd.allowPlainHttpInCluster` | `false` | Must be `true` to install |
| `platformd.persistence.size`, `.storageClassName` | `1Gi`, the cluster's default | The volume for the platform's keys |

`charts/krishiv/values.yaml` has the rest. To limit the images and versions of computes, set these values of the
engine's operator, in `engine-operator.yaml`:

| Value | Default | Meaning |
|---|---|---|
| `allowedImages` | empty: every image | What a compute's image may start with. The engine's `serverImageRepository` is always allowed |
| `lowestVersion` | empty: every version | The oldest engine a compute may use |

## Refused computes

The engine's operator does not start a `KrishivCluster` that it refuses, and the compute ends at its start. The reason
is on the object's `Ready` condition:

| Reason | Meaning |
|---|---|
| `ImageNotAllowed` | The image matches no entry of `allowedImages` |
| `VersionNotSupported` | The engine's version is older than `lowestVersion`, or not of the form `X.Y.Z` |
| `InvalidSpec` | The object has a setting that `allowedSettings` does not name, or another value the operator does not take |
| `NameNotAllowed` | The operator's `bindNames` is on, and the object names a Secret or ConfigMap that it does not allow |

```sh
kubectl -n krishiv-computes get krishivclusters -o yaml
```

## Upgrade and uninstall

- **Upgrade:** run the new version's migration (step 4, after deleting the old Job), then upgrade
  `krishiv-engine-crds`, then the engine's operator with the same `engine-operator.yaml`, then `krishiv`. A migration
  takes only a database of the minor version before it. The `krishiv` chart refuses to install over a resource
  definition that is missing or too old.
- **Upgrade from a version that made `KrishivCompute` objects for computes:** stop every compute in the console before
  the upgrade, and start them again after it. The new `platformd` has no rights on those objects, so it could not stop
  a member that still runs. List what is left, and delete the objects of stopped computes:

  ```sh
  kubectl -n krishiv-computes get krishivcomputes -l krishiv.ai/compute
  ```

  The `krishiv` chart refuses the upgrade while the compute namespace has such an object. Delete the `KrishivCompute`
  objects that you made yourself before the upgrade too, while the old operator still runs: this version has no operator
  for them. After the upgrade, remove the old chart of definitions with `helm uninstall krishiv-crds -n krishiv`. The
  definition itself stays in the cluster. When no install in the cluster uses it any more, delete it, which also
  deletes every object of its kind that is left: `kubectl delete crd krishivcomputes.compute.krishiv.ai`.

  Such an install has no engine's operator yet. Write `engine-operator.yaml` (step 5), and after the chart of
  definitions, before `krishiv`, install the operator with the command of step 6. Without the operator, or without
  those values, no compute starts after the upgrade.
- **Uninstall:** the volume `krishiv-platformd-data` and the resource definition stay. The volume holds the keys that
  belong to this database. `platformd` does not start over the same database without them, so keep both or delete both.
