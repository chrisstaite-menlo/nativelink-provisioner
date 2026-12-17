use std::collections::{HashMap, HashSet};
use std::env;
use std::fs::File;
use std::num::NonZeroU64;
use std::path::Path;
use std::pin::Pin;
use std::time::{Duration, Instant};

use futures::{FutureExt, Stream, StreamExt};
use k8s_openapi::api::core::v1::{EnvVar, Pod};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use kube::api::{Api, ListParams, PostParams};
use kube::runtime::WatchStreamExt;
use kube::runtime::watcher::Event;
use kube::{Client, ResourceExt};
use notify::{RecursiveMode, Watcher};
use notify_debouncer_full::{DebounceEventResult, new_debouncer};
use serde::Deserialize;
use tokio::sync::mpsc::Receiver;

mod action_info;

#[derive(Deserialize)]
struct Config {
    /// The URL for the Redis sentinel which the nativelink scheduler is using.
    redis_address: String,
    /// The pub-sub channel that nativelink notifies with operation changes.
    pub_sub_channel: String,
    /// The Kubernetes namespace to spawn workers into.
    namespace: Option<String>,
    /// The maximum number of instances per container image, this does not
    /// include the base worker.
    max_pods: NonZeroU64,
    /// The number of tasks in the queue per allocated CPU.
    queue_per_cpu: NonZeroU64,
    /// The number of CPUs to allocate on the base worker, this is a worker
    /// that remains for two days after a property set is used.
    base_worker_cpu: action_info::OperationCount,
    /// The number of GB of RAM to allocate per CPU allocated to a worker.
    memory_to_cpu: NonZeroU64,
    /// The number of CPUs to allocate to a standard worker.
    worker_cpu: NonZeroU64,
    /// How long to wait, once a worker is no longer needed, before removing it.
    /// This keeps workers (and their warm caches) over the lulls in a build.
    #[serde(default = "default_scale_down_delay_seconds")]
    scale_down_delay_seconds: u64,
    /// When scaling down, this many of the workers being removed (the oldest,
    /// which have the warmest caches) are kept for `warm_reserve_delay_seconds`
    /// instead of `scale_down_delay_seconds`.  The bulk of an idle pool then
    /// goes quickly, while a few stay for the next build.  0 turns this off.
    #[serde(default)]
    warm_reserve_workers: u64,
    /// How long the warm reserve is kept, defaulting to the normal delay.
    #[serde(default = "default_warm_reserve_delay_seconds")]
    warm_reserve_delay_seconds: Option<u64>,
}

fn default_warm_reserve_delay_seconds() -> Option<u64> {
    None
}

fn default_scale_down_delay_seconds() -> u64 {
    SCALE_DEBOUNCE.as_secs()
}

const DOCKER_IMAGE_PREFIX: &str = "docker://";
const CONTAINER_IMAGE_PROPERTY: &str = "container-image";
const CONTAINER_PROPERTY_ENVIRONMENT_NAME: &str = "PP_CONTAINER_IMAGE";
const CPU_ENVIRONMENT_NAME: &str = "PP_CPU";
// Keep a base worker laying around for up to two days before getting rid of it.
const BASE_WORKER_AGE: Duration = Duration::from_secs(60 * 60 * 24 * 2);
// The default time to keep a worker for to de-bounce queue going up and down.
const SCALE_DEBOUNCE: Duration = Duration::from_secs(90);

type WorkerName = String;

#[derive(Clone, Debug)]
struct WorkerInfo {
    start_time: Instant,
    death_time: Option<Instant>,
}

/// How long workers that are no longer needed are kept for.
#[derive(Clone, Copy)]
struct ScaleDownPolicy {
    /// The time most workers are kept for.
    delay: Duration,
    /// The number of the oldest workers being removed that are kept longer.
    reserve: u64,
    /// The time the reserve is kept for.
    reserve_delay: Duration,
}

#[derive(Debug)]
struct PropertyWorkers {
    queue_info: action_info::QueueInfo,
    workers: HashMap<WorkerName, WorkerInfo>,
    base_worker: Option<WorkerName>,
    last_queue_update: Instant,
}

impl PropertyWorkers {
    fn new() -> Self {
        Self::new_with_workers(action_info::QueueInfo::default(), HashMap::new())
    }

    fn new_with_workers(
        queue_info: action_info::QueueInfo,
        workers: HashMap<WorkerName, WorkerInfo>,
    ) -> Self {
        Self {
            queue_info,
            workers,
            base_worker: None,
            last_queue_update: Instant::now(),
        }
    }

    fn add_worker(&mut self, name: WorkerName) {
        self.add_worker_with_time(name, Instant::now());
    }

    fn add_worker_with_info(&mut self, name: WorkerName, info: WorkerInfo) {
        self.workers.insert(name, info);
    }

    fn add_worker_with_time(&mut self, name: WorkerName, time: Instant) {
        self.add_worker_with_info(
            name,
            WorkerInfo {
                start_time: time,
                death_time: None,
            },
        );
    }

    fn remove_worker(&mut self, name: &WorkerName) -> Option<(WorkerName, Instant)> {
        self.workers
            .remove_entry(name)
            .map(|(name, info)| (name, info.start_time))
    }

    fn update_queue(&mut self, queue_info: action_info::QueueInfo) {
        if self.queue_info.demand() != 0 || queue_info.demand() != 0 {
            self.last_queue_update = Instant::now();
        }
        self.queue_info = queue_info;
    }

    fn base_worker_required(&self) -> bool {
        (Instant::now() - self.last_queue_update) <= BASE_WORKER_AGE
    }

    fn need_base_worker(&self) -> bool {
        self.base_worker.is_none() && self.base_worker_required()
    }

    fn workers_count(&self) -> action_info::OperationCount {
        self.workers.len() as u64
    }

    fn set_base_worker(&mut self, name: WorkerName) -> bool {
        if self.base_worker.is_none() {
            self.base_worker = Some(name);
            true
        } else {
            false
        }
    }

    fn remove_base_worker(&mut self) -> Option<WorkerName> {
        (!self.base_worker_required())
            .then(|| self.base_worker.take())
            .flatten()
    }

    fn remove_if_base_worker(&mut self, worker_name: &WorkerName) -> bool {
        if self
            .base_worker
            .as_ref()
            .is_some_and(|base_worker| base_worker == worker_name)
        {
            self.base_worker.take().is_some()
        } else {
            false
        }
    }

    fn scale_down_to(
        &mut self,
        workers: action_info::OperationCount,
        policy: ScaleDownPolicy,
    ) -> Vec<(WorkerName, WorkerInfo)> {
        if self.workers_count() <= workers {
            // Nothing to remove, so cancel any removal that was planned.
            for (name, info) in self.workers.iter_mut() {
                if info.death_time.take().is_some() {
                    tracing::info!("Now going to keep {name}");
                }
            }
            return Vec::new();
        }
        let to_remove = self.workers_count() - workers;
        let mut all_workers: Vec<_> = self.workers.iter().collect();
        all_workers.sort_by(|a, b| b.1.start_time.cmp(&a.1.start_time));
        let keep_names: Vec<_> = all_workers
            .iter()
            .skip(to_remove as usize)
            .filter_map(|(name, info)| info.death_time.is_some().then_some((*name).clone()))
            .collect();
        all_workers.truncate(to_remove as usize);
        // The oldest workers in the pool have the warmest caches, so they are
        // the ones kept longest.  This is judged over the whole pool, not just
        // the workers being removed now: as demand falls only one or two
        // workers become surplus at a time, and each of those must not count
        // as being in the reserve.
        let mut by_age: Vec<_> = self.workers.iter().collect();
        by_age.sort_by_key(|(_name, info)| info.start_time);
        let reserve_names: HashSet<WorkerName> = by_age
            .into_iter()
            .take(policy.reserve as usize)
            .map(|(name, _info)| name.clone())
            .collect();
        let delays: HashMap<WorkerName, Duration> = all_workers
            .iter()
            .map(|(name, _info)| {
                let delay = if reserve_names.contains(*name) {
                    policy.reserve_delay
                } else {
                    policy.delay
                };
                ((*name).clone(), delay)
            })
            .collect();
        let now: Instant = Instant::now();
        let (to_add_death_time, workers_to_remove): (Vec<_>, Vec<_>) = all_workers
            .into_iter()
            .partition(|(_name, info)| info.death_time.is_none_or(|death_time| death_time >= now));
        let death_names: Vec<_> = to_add_death_time
            .into_iter()
            .filter_map(|(name, info)| info.death_time.is_none().then_some((*name).clone()))
            .collect();
        let removed_workers: Vec<_> = workers_to_remove
            .into_iter()
            .map(|(name, _info)| name.clone())
            .collect::<Vec<_>>()
            .into_iter()
            .filter_map(|name| self.workers.remove_entry(&name))
            .collect();
        // De-bounce scaling.
        for name in death_names {
            if let Some(info) = self.workers.get_mut(&name) {
                let delay = delays.get(&name).copied().unwrap_or(policy.delay);
                tracing::info!("Planning to scale down {name} in {delay:?}");
                info.death_time = Some(now + delay);
            }
        }
        for name in keep_names {
            if let Some(info) = self.workers.get_mut(&name) {
                tracing::info!("Now going to keep {name}");
                info.death_time = None;
            }
        }
        removed_workers
    }

    /// Forget workers which a full listing of the pods did not include, when
    /// they were created before the listing started (so they cannot have been
    /// missed by it).  This catches deletions that happened while the pod
    /// watch was disconnected.
    fn retain_listed(&mut self, listed: &HashSet<String>, listing_started: Instant) -> usize {
        let before = self.workers.len();
        self.workers
            .retain(|name, info| listed.contains(name) || info.start_time >= listing_started);
        before - self.workers.len()
    }

    fn get_queue_info(&self) -> action_info::QueueInfo {
        self.queue_info
    }
}

type WorkerMap = HashMap<action_info::PropertySet, PropertyWorkers>;

struct ScaleInfo {
    max_pods: action_info::OperationCount,
    queue_per_cpu: action_info::OperationCount,
    base_worker_cpu: action_info::OperationCount,
    worker_cpu: action_info::OperationCount,
    scale_down_delay: Duration,
    warm_reserve: u64,
    warm_reserve_delay: Duration,
}

impl ScaleInfo {
    fn scale_down_policy(&self) -> ScaleDownPolicy {
        ScaleDownPolicy {
            delay: self.scale_down_delay,
            reserve: self.warm_reserve,
            reserve_delay: self.warm_reserve_delay.max(self.scale_down_delay),
        }
    }

    fn required_workers(&self, queue_info: action_info::QueueInfo) -> action_info::OperationCount {
        // Count the running operations as well as the waiting ones, otherwise
        // the number of workers shrinks as soon as they have taken the work.
        let demand = queue_info.demand();
        let base_queue = self.queue_per_cpu * self.base_worker_cpu;
        let required_workers = if demand > base_queue || queue_info.max_cpu > self.base_worker_cpu {
            let queue_per_pod = self.queue_per_cpu * self.worker_cpu;
            std::cmp::max(1, demand.div_ceil(queue_per_pod))
        } else {
            0
        };
        std::cmp::min(required_workers, self.max_pods)
    }
}

async fn get_worker_pods(
    pods: &Api<Pod>,
    properties: &action_info::PropertySet,
) -> HashMap<WorkerName, WorkerInfo> {
    let Some(image_name) = properties.get(CONTAINER_IMAGE_PROPERTY) else {
        return HashMap::new();
    };
    let Some(image) = image_name.strip_prefix(DOCKER_IMAGE_PREFIX) else {
        return HashMap::new();
    };
    let pod_list = match pods.list(&ListParams::default()).await {
        Ok(list) => list,
        Err(e) => {
            tracing::error!(err = ?e, "Failed to list pods");
            return HashMap::new();
        }
    };
    pod_list
        .into_iter()
        .filter_map(|pod| {
            pod.spec
                .as_ref()?
                .containers
                .iter()
                .any(|container| {
                    container
                        .image
                        .as_ref()
                        .is_some_and(|found_image| found_image == image)
                })
                .then(|| pod.metadata.name.clone())?
                .map(|name| {
                    (
                        name,
                        WorkerInfo {
                            start_time: Instant::now(),
                            death_time: None,
                        },
                    )
                })
        })
        .collect()
}

async fn enumerate_existing_workers(
    pods: &Api<Pod>,
    base_cpu: action_info::OperationCount,
) -> WorkerMap {
    let pod_list = match pods.list(&ListParams::default()).await {
        Ok(list) => list,
        Err(e) => {
            tracing::error!(err = ?e, "Failed to list pods");
            return WorkerMap::new();
        }
    };

    let container_pods = pod_list.into_iter().filter_map(|pod| {
        let name = pod.name_any();
        let container = pod.spec?.containers.into_iter().next()?;
        let image_name = container
            .env?
            .into_iter()
            .find(|var| var.name == CONTAINER_PROPERTY_ENVIRONMENT_NAME)?
            .value?;
        let is_base = container
            .resources
            .as_ref()
            .and_then(|resources| resources.requests.as_ref())
            .and_then(|requests| requests.get("cpu"))
            .and_then(|cpu| cpu.0.parse::<action_info::OperationCount>().ok())
            .is_some_and(|request_cpu| request_cpu == base_cpu);
        Some((image_name, name, is_base))
    });

    let mut worker_map = WorkerMap::new();
    for (container, name, is_base) in container_pods {
        let properties =
            action_info::PropertySet::from([(CONTAINER_IMAGE_PROPERTY.to_string(), container)]);
        match worker_map.entry(properties) {
            std::collections::hash_map::Entry::Occupied(mut occupied_entry) => {
                if !is_base || !occupied_entry.get_mut().set_base_worker(name.clone()) {
                    occupied_entry.get_mut().add_worker(name);
                }
            }
            std::collections::hash_map::Entry::Vacant(vacant_entry) => {
                let occupied_entry = vacant_entry.insert(PropertyWorkers::new());
                if !is_base || !occupied_entry.set_base_worker(name.clone()) {
                    occupied_entry.add_worker(name);
                }
            }
        }
    }
    worker_map
}

struct WorkerManager {
    namespace: String,
    scale_info: ScaleInfo,
    pods: Api<Pod>,
    pod_spec: Pod,
    workers: WorkerMap,
    operations_change: Receiver<(action_info::PropertySet, action_info::QueueInfo)>,
    watcher: Pin<Box<dyn Stream<Item = kube::runtime::watcher::Result<Event<Pod>>>>>,
    memory_to_cpu: action_info::OperationCount,
    worker_cpu: action_info::OperationCount,
    base_worker_cpu: action_info::OperationCount,
    /// The pods seen so far in the listing the pod watch is in the middle of,
    /// along with when it started.
    listing: Option<(HashSet<String>, Instant)>,
}

impl WorkerManager {
    async fn new(
        kube_client: Client,
        config: Config,
        pod_spec: Pod,
        namespace: String,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        // Set up the auto-scaler limits.
        let scale_info = ScaleInfo {
            max_pods: config.max_pods.get(),
            queue_per_cpu: config.queue_per_cpu.get(),
            base_worker_cpu: config.base_worker_cpu,
            worker_cpu: config.worker_cpu.get(),
            scale_down_delay: Duration::from_secs(config.scale_down_delay_seconds),
            warm_reserve: config.warm_reserve_workers,
            warm_reserve_delay: Duration::from_secs(
                config
                    .warm_reserve_delay_seconds
                    .unwrap_or(config.scale_down_delay_seconds),
            ),
        };
        // Read pods in the configured namespace into the typed interface from k8s-openapi
        let pods: Api<Pod> = Api::namespaced(kube_client.clone(), &namespace);

        // Monitor for operations in the Redis scheduler.
        let operations_change = action_info::monitor_operations(
            &config.redis_address,
            config.pub_sub_channel,
            vec![CONTAINER_IMAGE_PROPERTY.to_string()],
        )
        .await?;

        let watcher =
            Box::pin(kube::runtime::watcher(pods.clone(), Default::default()).default_backoff());

        let workers = enumerate_existing_workers(&pods, config.base_worker_cpu).await;

        Ok(Self {
            namespace,
            scale_info,
            pods,
            pod_spec,
            workers,
            operations_change,
            watcher,
            memory_to_cpu: config.memory_to_cpu.get(),
            worker_cpu: config.worker_cpu.get(),
            base_worker_cpu: config.base_worker_cpu,
            listing: None,
        })
    }

    fn get_pod_spec(mut spawn_pod_spec: Pod, properties: &action_info::PropertySet) -> Option<Pod> {
        if let Some(image_name) = properties.get(CONTAINER_IMAGE_PROPERTY) {
            if let Some(image) = image_name.strip_prefix(DOCKER_IMAGE_PREFIX) {
                if let Some(spec) = &mut spawn_pod_spec.spec {
                    for container in &mut spec.containers {
                        container.image = Some(image.to_string());
                        let mut found = false;
                        for env in container.env.get_or_insert_default() {
                            if env.name == CONTAINER_PROPERTY_ENVIRONMENT_NAME {
                                env.value = Some(image_name.clone());
                                env.value_from = None;
                                found = true;
                                break;
                            }
                        }
                        if !found {
                            container.env.as_mut().unwrap().push(EnvVar {
                                name: CONTAINER_PROPERTY_ENVIRONMENT_NAME.to_string(),
                                value: Some(image_name.clone()),
                                value_from: None,
                            });
                        }
                    }
                } else {
                    tracing::warn!("No Pod spec found to set environment in");
                }

                return Some(spawn_pod_spec);
            } else {
                tracing::error!(
                    image_name = image_name,
                    "Not scaling up because no {DOCKER_IMAGE_PREFIX} prefix"
                );
            }
        } else {
            tracing::error!(properties=?properties, "Not scaling up because no {CONTAINER_IMAGE_PROPERTY} property");
        }
        None
    }

    fn configure_pod(
        pod: &Pod,
        cpu: action_info::OperationCount,
        memory: action_info::OperationCount,
    ) -> Pod {
        let mut this_pod = pod.clone();
        // Create a unique name for this pod.
        this_pod.metadata.name = Some(format!(
            "{}-{}",
            pod.metadata
                .name
                .as_ref()
                .map_or("worker", |name| name.as_str()),
            uuid::Uuid::new_v4()
        ));

        if let Some(spec) = &mut this_pod.spec {
            for container in &mut spec.containers {
                let mut found = false;
                let cpu_env = format!("{}", cpu * 1000);
                for env in container.env.get_or_insert_default() {
                    if env.name == CPU_ENVIRONMENT_NAME {
                        env.value = Some(cpu_env.clone());
                        env.value_from = None;
                        found = true;
                        break;
                    }
                }
                if !found {
                    container.env.as_mut().unwrap().push(EnvVar {
                        name: CPU_ENVIRONMENT_NAME.to_string(),
                        value: Some(cpu_env),
                        value_from: None,
                    });
                }
                let resources = container.resources.get_or_insert_default();
                let requests = resources.requests.get_or_insert_default();
                requests.insert("cpu".into(), Quantity(format!("{cpu}")));
                requests.insert("memory".into(), Quantity(format!("{memory}Gi")));
                let limits = resources.limits.get_or_insert_default();
                limits.insert("cpu".into(), Quantity(format!("{cpu}")));
                limits.insert("memory".into(), Quantity(format!("{memory}Gi")));
            }
        }

        this_pod
    }

    async fn maybe_scale_up(
        &mut self,
        properties: action_info::PropertySet,
        queue_info: action_info::QueueInfo,
    ) {
        let mut workers_entry = match self.workers.entry(properties.clone()) {
            std::collections::hash_map::Entry::Occupied(mut occupied_entry) => {
                occupied_entry.get_mut().update_queue(queue_info);
                occupied_entry
            }
            std::collections::hash_map::Entry::Vacant(vacant_entry) => {
                let workers = get_worker_pods(&self.pods, vacant_entry.key()).await;
                vacant_entry.insert_entry(PropertyWorkers::new_with_workers(queue_info, workers))
            }
        };
        let property_workers = workers_entry.get_mut();
        let need_base_worker = property_workers.need_base_worker();

        let required_workers = self.scale_info.required_workers(queue_info);
        if property_workers.workers_count() >= required_workers && !need_base_worker {
            // No need to scale up.
            return;
        }

        if let Some(spawn_pod_spec) = Self::get_pod_spec(self.pod_spec.clone(), &properties) {
            if need_base_worker {
                let this_pod = Self::configure_pod(
                    &spawn_pod_spec,
                    self.base_worker_cpu,
                    self.base_worker_cpu * self.memory_to_cpu,
                );

                match self.pods.create(&PostParams::default(), &this_pod).await {
                    Ok(pod) => {
                        if !property_workers.set_base_worker(pod.name_any()) {
                            // This should never happen, but clean up in case.
                            let name = pod.name_any();
                            tracing::info!(
                                properties = ?properties,
                                "Scaled a new base worker {name}"
                            );
                            if let Err(err) = self.pods.delete(&name, &Default::default()).await {
                                tracing::error!(err=?err, "There was an error deleting a container {name}");
                            }
                        }
                    }
                    Err(err) => {
                        tracing::error!(err=?err, "There was an error creating a container");
                    }
                }
            }

            let worker_count = property_workers.workers_count();
            for _ in worker_count..required_workers {
                let this_pod = Self::configure_pod(
                    &spawn_pod_spec,
                    self.worker_cpu,
                    self.worker_cpu * self.memory_to_cpu,
                );
                match self.pods.create(&PostParams::default(), &this_pod).await {
                    Ok(pod) => {
                        property_workers.add_worker(pod.name_any());
                        tracing::info!(
                            queue = queue_info.size,
                            max_cpu = queue_info.max_cpu,
                            workers = property_workers.workers_count(),
                            properties = ?properties,
                            "Scaling up a new worker {}", pod.name_any()
                        );
                    }
                    Err(err) => {
                        tracing::error!(err=?err, "There was an error creating a container");
                        break;
                    }
                }
            }
        }
    }

    fn is_404(error: &kube::Error) -> bool {
        if let kube::Error::Api(error_response) = &error
            && error_response.code == 404
        {
            return true;
        }
        false
    }

    async fn maybe_scale_down(&mut self) -> bool {
        let mut schedule_scale_down = false;
        for (_key, property_workers) in self.workers.iter_mut() {
            if let Some(base_worker) = property_workers.remove_base_worker()
                && let Err(err) = self.pods.delete(&base_worker, &Default::default()).await
                && !Self::is_404(&err)
            {
                property_workers.set_base_worker(base_worker);
                tracing::error!(err=?err, "There was an error deleting a container");
            }

            let queue_info = property_workers.get_queue_info();
            let mut required_workers = self.scale_info.required_workers(queue_info);
            if queue_info.size > 0 {
                // Never give up workers while work is waiting for one.
                required_workers = required_workers.max(property_workers.workers_count());
            }
            for (worker_name, worker_info) in property_workers
                .scale_down_to(required_workers, self.scale_info.scale_down_policy())
            {
                // Try to delete the worker.
                tracing::info!(
                    queue = property_workers.get_queue_info().size,
                    workers = property_workers.workers_count() + 1,
                    "Scaling down worker {worker_name}"
                );
                if let Err(err) = self.pods.delete(&worker_name, &Default::default()).await
                    && !Self::is_404(&err)
                {
                    tracing::error!(err=?err, "There was an error deleting a container");
                    property_workers.add_worker_with_info(worker_name, worker_info);
                }
            }

            if property_workers.workers_count() > required_workers {
                schedule_scale_down = true;
            }
        }
        schedule_scale_down
    }

    fn start_pod_listing(&mut self) {
        self.listing = Some((HashSet::new(), Instant::now()));
    }

    fn note_listed_pod(&mut self, pod: &Pod) {
        if let Some((listed, _started)) = &mut self.listing {
            listed.insert(pod.name_any());
        }
    }

    /// A complete listing of the pods has been received, so drop any worker
    /// that was deleted while the watch was down and replace it if needed.
    async fn finish_pod_listing(&mut self) {
        let Some((listed, started)) = self.listing.take() else {
            return;
        };
        let mut changed = Vec::new();
        for (properties, property_workers) in self.workers.iter_mut() {
            let lost = property_workers.retain_listed(&listed, started);
            if lost > 0 {
                tracing::info!(lost, "Workers disappeared while the pod watch was down");
                changed.push((properties.clone(), property_workers.get_queue_info()));
            }
        }
        for (properties, queue_info) in changed {
            self.maybe_scale_up(properties, queue_info).await;
        }
    }

    async fn handle_pod_notification(&mut self, pod: Pod) {
        let Some(status) = &pod.status else {
            return;
        };
        if status
            .phase
            .as_ref()
            .is_some_and(|phase| phase == "Running" || phase == "Pending")
        {
            return;
        }
        let pod_name = pod.name_any();
        let mut deleted = None;
        for (properties, property_workers) in self.workers.iter_mut() {
            if property_workers.remove_worker(&pod_name).is_some()
                || property_workers.remove_if_base_worker(&pod_name)
            {
                tracing::info!(phase = status.phase, "Worker stopped running: {}", pod_name);
                let _ = self.pods.delete(&pod_name, &Default::default()).await;
                deleted = Some((properties.clone(), property_workers.get_queue_info()));
                break;
            }
        }
        if let Some((properties, queue_info)) = deleted {
            self.maybe_scale_up(properties, queue_info).await;
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let config_path = env::var("CONFIG_PATH").unwrap_or("config.json".to_string());
    let config: Config = serde_json::from_reader(File::open(&config_path)?)?;
    let namespace = match &config.namespace {
        Some(namespace) => namespace.clone(),
        None => env::var("K8S_NAMESPACE")?,
    };

    let spec_path = env::var("WORKER_SPEC_PATH").unwrap_or("worker-spec.json".to_string());
    let pod_spec: Pod = serde_json::from_reader(File::open(&spec_path)?)?;

    // Configuration re-load.
    let (tx, mut config_changed) = tokio::sync::mpsc::channel(1);
    let rt = tokio::runtime::Handle::current();
    let mut debouncer = new_debouncer(
        Duration::from_secs(2),
        None,
        move |result: DebounceEventResult| {
            let tx = tx.clone();
            rt.spawn(async move {
                let _ = tx.send(result).await;
            });
        },
    )?;
    debouncer
        .watcher()
        .watch(Path::new(&spec_path), RecursiveMode::NonRecursive)?;
    debouncer
        .watcher()
        .watch(Path::new(&config_path), RecursiveMode::NonRecursive)?;

    // Infer the runtime environment and try to create a Kubernetes Client
    let kube_client = Client::try_default().await?;

    // Wait for there to be a queue or an idle worker.
    tracing::info!("Monitoring queue to scale workers");
    let mut manager = WorkerManager::new(kube_client.clone(), config, pod_spec, namespace).await?;
    // Check for surplus workers straight away: with no queue activity nothing
    // else would, so workers left over from before a restart would never go.
    let mut scale_down_retry = Some(Duration::from_secs(1));
    loop {
        tokio::select! {
            maybe_changed_config = config_changed.recv() => {
                let Some(Ok(_changed_config)) = maybe_changed_config else {
                    tracing::error!("Config watcher exited");
                    break;
                };
                // Reload the configuration.
                if let Ok(file) = File::open(&config_path) {
                    match serde_json::from_reader::<_, Config>(file) {
                        Ok(new_config) => {
                            let namespace = new_config.namespace.as_ref().unwrap_or(&manager.namespace).clone();
                            match WorkerManager::new(kube_client.clone(), new_config, manager.pod_spec.clone(), namespace).await {
                                 Ok(new_manager) => {
                                     manager = new_manager;
                                     scale_down_retry = Some(Duration::from_secs(1));
                                 }
                                 Err(err) => tracing::error!(err=?err, "New configuration error"),
                            }
                        }
                        Err(err) => tracing::error!(err=?err, "Error re-loading configuration file"),
                    }
                }
                if let Ok(file) = File::open(&spec_path) {
                    match serde_json::from_reader(file) {
                        Ok(new_pod_spec) => manager.pod_spec = new_pod_spec,
                        Err(err) => tracing::error!(err=?err, "Error re-loading pod spec file"),
                    }
                }
                tracing::info!("Configuration reload complete");
            }
            maybe_pod_change = manager.watcher.next() => {
                match maybe_pod_change {
                    None => {
                        tracing::error!("Pod watcher ended");
                        break;
                    }
                    Some(Err(err)) => {
                        // The watcher reconnects (with a back-off) and lists
                        // the pods again, so carry on.
                        tracing::warn!(err = ?err, "Error watching for pod changes, retrying");
                    }
                    Some(Ok(change)) => match change {
                        Event::Init => manager.start_pod_listing(),
                        Event::InitApply(pod) => {
                            manager.note_listed_pod(&pod);
                            manager.handle_pod_notification(pod).await;
                        }
                        Event::Apply(pod) | Event::Delete(pod) => {
                            manager.handle_pod_notification(pod).await;
                        }
                        Event::InitDone => manager.finish_pod_listing().await,
                    },
                }
            }
            worker_queue = manager.operations_change.recv() => {
                let Some((properties, queue_info)) = worker_queue else {
                    tracing::error!("Worker queue check failed");
                    break;
                };
                manager.maybe_scale_up(properties, queue_info).await;
                scale_down_retry = manager.maybe_scale_down().await.then_some(Duration::from_secs(10));
            }
            () = scale_down_retry.map_or(core::future::pending().left_future(), |duration| tokio::time::sleep(duration).right_future()) => {
                scale_down_retry = manager.maybe_scale_down().await.then_some(Duration::from_secs(10));
            }
        }
    }
    tracing::info!("Exiting monitor");

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scale_info() -> ScaleInfo {
        ScaleInfo {
            max_pods: 64,
            queue_per_cpu: 1,
            base_worker_cpu: 2,
            worker_cpu: 16,
            scale_down_delay: Duration::from_secs(90),
            warm_reserve: 0,
            warm_reserve_delay: Duration::from_secs(90),
        }
    }

    fn queue(size: u64, running: u64, max_cpu: u64) -> action_info::QueueInfo {
        action_info::QueueInfo {
            size,
            running,
            max_cpu,
        }
    }

    #[test]
    fn running_work_keeps_workers() {
        let info = scale_info();
        assert_eq!(info.required_workers(queue(0, 0, 0)), 0);
        assert_eq!(info.required_workers(queue(0, 1, 0)), 0);
        assert_eq!(info.required_workers(queue(0, 160, 0)), 10);
        assert_eq!(info.required_workers(queue(160, 160, 1)), 20);
        assert_eq!(info.required_workers(queue(0, 161, 0)), 11);
    }

    #[test]
    fn workers_are_capped() {
        assert_eq!(scale_info().required_workers(queue(5000, 500, 1)), 64);
    }

    #[test]
    fn large_action_needs_a_worker() {
        assert_eq!(scale_info().required_workers(queue(1, 0, 3)), 1);
    }

    fn policy(delay: u64, reserve: u64, reserve_delay: u64) -> ScaleDownPolicy {
        ScaleDownPolicy {
            delay: Duration::from_secs(delay),
            reserve,
            reserve_delay: Duration::from_secs(reserve_delay),
        }
    }

    fn workers(count: usize) -> PropertyWorkers {
        let mut property_workers = PropertyWorkers::new();
        for index in 0..count {
            property_workers.add_worker(format!("worker-{index}"));
        }
        property_workers
    }

    #[test]
    fn scale_down_waits_for_the_delay() {
        let mut property_workers = workers(4);
        assert!(
            property_workers
                .scale_down_to(2, policy(90, 0, 90))
                .is_empty()
        );
        assert_eq!(property_workers.workers_count(), 4);
        assert_eq!(
            property_workers
                .workers
                .values()
                .filter(|info| info.death_time.is_some())
                .count(),
            2
        );
        // Once the delay has passed they go.
        let past = Instant::now() - Duration::from_secs(1);
        for info in property_workers.workers.values_mut() {
            if info.death_time.is_some() {
                info.death_time = Some(past);
            }
        }
        assert_eq!(
            property_workers.scale_down_to(2, policy(90, 0, 90)).len(),
            2
        );
        assert_eq!(property_workers.workers_count(), 2);
    }

    #[test]
    fn planned_removal_is_cancelled_when_work_returns() {
        let mut property_workers = workers(3);
        property_workers.scale_down_to(1, policy(90, 0, 90));
        assert!(
            property_workers
                .workers
                .values()
                .any(|info| info.death_time.is_some())
        );
        // Demand is back, so nothing should still be marked for removal.
        assert!(
            property_workers
                .scale_down_to(3, policy(90, 0, 90))
                .is_empty()
        );
        assert!(
            property_workers
                .workers
                .values()
                .all(|info| info.death_time.is_none())
        );
    }

    #[test]
    fn warm_reserve_keeps_the_oldest_longest() {
        let mut property_workers = PropertyWorkers::new();
        let base = Instant::now();
        for index in 0..5u64 {
            // Worker 0 is the oldest.
            property_workers.add_worker_with_time(
                format!("worker-{index}"),
                base + Duration::from_millis(index),
            );
        }
        // Remove all five, but keep the two oldest for longer.
        assert!(
            property_workers
                .scale_down_to(0, policy(60, 2, 600))
                .is_empty()
        );
        let now = Instant::now();
        let remaining = |name: &str| {
            property_workers.workers[name]
                .death_time
                .unwrap()
                .saturating_duration_since(now)
        };
        for name in ["worker-2", "worker-3", "worker-4"] {
            assert!(remaining(name) <= Duration::from_secs(60), "{name}");
        }
        for name in ["worker-0", "worker-1"] {
            assert!(remaining(name) > Duration::from_secs(300), "{name}");
        }
    }

    #[test]
    fn gradual_surplus_does_not_all_join_the_reserve() {
        let mut property_workers = PropertyWorkers::new();
        let base = Instant::now();
        for index in 0..10u64 {
            property_workers.add_worker_with_time(
                format!("worker-{index}"),
                base + Duration::from_millis(index),
            );
        }
        // Demand falls one worker at a time, as it does while a build ends.
        for target in (0..10).rev() {
            property_workers.scale_down_to(target, policy(60, 4, 600));
        }
        let long = property_workers
            .workers
            .values()
            .filter(|info| {
                info.death_time.is_some_and(|time| {
                    time.saturating_duration_since(Instant::now()) > Duration::from_secs(300)
                })
            })
            .count();
        assert_eq!(long, 4);
    }

    #[test]
    fn a_pool_smaller_than_the_reserve_is_all_reserve() {
        let mut property_workers = workers(3);
        property_workers.scale_down_to(2, policy(60, 4, 600));
        let planned: Vec<_> = property_workers
            .workers
            .values()
            .filter_map(|info| info.death_time)
            .collect();
        assert_eq!(planned.len(), 1);
        assert!(planned[0].saturating_duration_since(Instant::now()) > Duration::from_secs(300));
    }

    #[test]
    fn listing_drops_workers_that_vanished() {
        let mut property_workers = workers(3);
        let started = Instant::now();
        // A worker made after the listing began cannot have been missed by it.
        property_workers.add_worker("worker-new".to_string());
        let listed: HashSet<String> = ["worker-0".to_string()].into();
        assert_eq!(property_workers.retain_listed(&listed, started), 2);
        assert!(property_workers.workers.contains_key("worker-0"));
        assert!(property_workers.workers.contains_key("worker-new"));
        assert_eq!(property_workers.workers_count(), 2);
    }
}
