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
| The operator, which makes Pods from `KrishivCompute` objects | Runs. No compute member has run on a real cluster yet |
| Computes made in the console | No: the chart sets none of the `KRISHIV_COMPUTES_KUBERNETES_*` settings |
| Managed tables and sample data | No: the chart does not set `KRISHIV_STORAGE_ROOT` |
| Volumes | No: the chart sets no object store |
| A reverse proxy's settings | No: the chart has no value for `KRISHIV_PUBLIC_TRUSTED_*` |
| More than one `platformd` | No: one replica, and an upgrade stops the old Pod before it starts the new one |

The chart has no value for further environment variables, so these limits cannot be lifted from a values file.

## Before you start

- Kubernetes 1.33 or later, `kubectl` and Helm.
- A PostgreSQL server that the cluster can reach, and an administrator's login to it.
- Images of `platformd`, `krishiv-operator` and the log collector that the cluster can pull. The chart asks for
  `<images.registry>/platformd`, `<images.registry>/operator` and `<images.registry>/collector`, with the chart's
  `appVersion` as the tag unless `images.tag` is set. The collector runs beside the engine in every compute
  member's Pod.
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

5. **Install the charts**, the resource definitions first:

   ```sh
   helm install krishiv-crds charts/krishiv-crds -n krishiv --wait
   helm install krishiv charts/krishiv -n krishiv --wait \
     --set images.registry=REGISTRY --set images.tag=TAG \
     --set installId=my-install \
     --set platformd.consoleUrl=https://console.example.com \
     --set platformd.allowPlainHttpInCluster=true
   ```

`--wait` ends when `platformd` answers `/readyz`. The repository's CI runs these steps on a `kind` cluster; it does not
go through the first sign-in.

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
| `images.registry`, `images.tag` | `ghcr.io/krishivai`, the chart's `appVersion` | Where the images come from |
| `platformd.databaseSecret` | `krishiv-database` | The Secret of step 3 |
| `platformd.consoleUrl` | none, required | The address people open in the browser |
| `platformd.allowPlainHttpInCluster` | `false` | Must be `true` to install |
| `platformd.persistence.size`, `.storageClassName` | `1Gi`, the cluster's default | The volume for the platform's keys |
| `operator.imagePrefixes` | `images.registry` | The image names a compute may use |
| `operator.engineMinVersion` | `0.4.0` | The oldest engine a compute may use |

`charts/krishiv/values.yaml` has the rest.

## Refused computes

The operator makes no Pod for a `KrishivCompute` that it refuses; the object's phase is `Refused`. The reason is
`ImageNotAllowed` (its image matches no `operator.imagePrefixes`) or `EngineTooOld`.

## Upgrade and uninstall

- **Upgrade:** run the new version's migration (step 4, after deleting the old Job), then upgrade `krishiv-crds`, then
  `krishiv`. A migration takes only a database of the minor version before it. The `krishiv` chart refuses to install
  over resource definitions that are missing or too old.
- **Uninstall:** the volume `krishiv-platformd-data` and the resource definitions stay. The volume holds the keys that
  belong to this database. `platformd` does not start over the same database without them, so keep both or delete both.
