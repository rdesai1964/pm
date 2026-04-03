use std::array;
use std::collections::VecDeque;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::sync::{Mutex, OnceLock, RwLock, Weak};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::fs;
use tonic::{transport::Server, Request, Response, Status};

pub mod objectstore {
    tonic::include_proto!("objectstore");
}

use objectstore::object_service_server::{ObjectService, ObjectServiceServer};
use objectstore::{
    CreateObjectRequest, DeleteObjectResponse, ListObjectsRequest, ListObjectsResponse,
    ObjectLocator, ObjectMetadata, ReadObjectResponse, UpdateObjectRequest,
};

#[derive(Clone)]
struct FileObjectService {
    backend_root: Arc<PathBuf>,
}

impl FileObjectService {
    fn new(backend_root: PathBuf) -> Self {
        Self {
            backend_root: Arc::new(backend_root),
        }
    }

    fn validate_segment(value: &str, field_name: &str) -> Result<String, Status> {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            return Err(Status::invalid_argument(format!("{field_name} is required")));
        }

        let path = Path::new(trimmed);
        if path.components().count() != 1 {
            return Err(Status::invalid_argument(format!(
                "{field_name} must be a single path segment"
            )));
        }

        match path.components().next() {
            Some(Component::Normal(_)) => Ok(trimmed.to_string()),
            _ => Err(Status::invalid_argument(format!(
                "{field_name} must be a single path segment"
            ))),
        }
    }

    fn validate_json_payload(objectsize: &str) -> Result<String, Status> {
        let value: Value = serde_json::from_str(objectsize)
            .map_err(|error| Status::invalid_argument(format!("objectsize must be valid JSON: {error}")))?;
        serde_json::to_string_pretty(&value)
            .map_err(|error| Status::internal(format!("failed to serialize JSON payload: {error}")))
    }

    fn bucket_path(&self, bucket: &str) -> PathBuf {
        self.backend_root.join(bucket)
    }

    fn object_path(&self, bucket: &str, object: &str) -> PathBuf {
        self.bucket_path(bucket).join(object)
    }

    async fn metadata_for(&self, bucket: &str, object: &str) -> Result<ObjectMetadata, Status> {
        let path = self.object_path(bucket, object);
        let metadata = fs::metadata(&path)
            .await
            .map_err(map_io_error("object not found"))?;

        let relative_path = path
            .strip_prefix(std::env::current_dir().map_err(internal_error)?)
            .unwrap_or(&path)
            .to_string_lossy()
            .to_string();

        Ok(ObjectMetadata {
            bucket: bucket.to_string(),
            object: object.to_string(),
            objectsize: i64::try_from(metadata.len())
                .map_err(|_| Status::internal("file size exceeds supported range"))?,
            path: relative_path,
        })
    }

    async fn record_latency<T, F>(&self, operation: Operation, future: F) -> Result<Response<T>, Status>
    where
        F: std::future::Future<Output = Result<Response<T>, Status>>,
    {
        let started_at = Instant::now();
        let result = future.await;
        record_operation_latency(operation, started_at.elapsed());
        result
    }
}

#[tonic::async_trait]
impl ObjectService for FileObjectService {
    async fn create_object(
        &self,
        request: Request<CreateObjectRequest>,
    ) -> Result<Response<ObjectMetadata>, Status> {
        self.record_latency(Operation::CreateObject, async move {
            let request = request.into_inner();
            let bucket = Self::validate_segment(&request.bucket, "bucket")?;
            let object = Self::validate_segment(&request.object, "object")?;
            let objectsize = Self::validate_json_payload(&request.objectsize)?;
            let bucket_path = self.bucket_path(&bucket);
            let object_path = self.object_path(&bucket, &object);

            fs::create_dir_all(bucket_path).await.map_err(internal_error)?;
            fs::write(&object_path, objectsize)
                .await
                .map_err(internal_error)?;

            Ok(Response::new(self.metadata_for(&bucket, &object).await?))
        })
        .await
    }

    async fn read_object(
        &self,
        request: Request<ObjectLocator>,
    ) -> Result<Response<ReadObjectResponse>, Status> {
        self.record_latency(Operation::ReadObject, async move {
            let request = request.into_inner();
            let bucket = Self::validate_segment(&request.bucket, "bucket")?;
            let object = Self::validate_segment(&request.object, "object")?;
            let path = self.object_path(&bucket, &object);
            let content = fs::read(path).await.map_err(map_io_error("object not found"))?;

            Ok(Response::new(ReadObjectResponse {
                metadata: Some(self.metadata_for(&bucket, &object).await?),
                content,
            }))
        })
        .await
    }

    async fn update_object(
        &self,
        request: Request<UpdateObjectRequest>,
    ) -> Result<Response<ObjectMetadata>, Status> {
        self.record_latency(Operation::UpdateObject, async move {
            let request = request.into_inner();
            let bucket = Self::validate_segment(&request.bucket, "bucket")?;
            let object = Self::validate_segment(&request.object, "object")?;
            let objectsize = Self::validate_json_payload(&request.objectsize)?;
            let path = self.object_path(&bucket, &object);

            fs::metadata(&path)
                .await
                .map_err(map_io_error("object not found"))?;
            fs::write(&path, objectsize).await.map_err(internal_error)?;

            Ok(Response::new(self.metadata_for(&bucket, &object).await?))
        })
        .await
    }

    async fn delete_object(
        &self,
        request: Request<ObjectLocator>,
    ) -> Result<Response<DeleteObjectResponse>, Status> {
        self.record_latency(Operation::DeleteObject, async move {
            let request = request.into_inner();
            let bucket = Self::validate_segment(&request.bucket, "bucket")?;
            let object = Self::validate_segment(&request.object, "object")?;
            let path = self.object_path(&bucket, &object);

            fs::remove_file(path)
                .await
                .map_err(map_io_error("object not found"))?;

            Ok(Response::new(DeleteObjectResponse {
                bucket,
                object,
                deleted: true,
            }))
        })
        .await
    }

    async fn list_objects(
        &self,
        request: Request<ListObjectsRequest>,
    ) -> Result<Response<ListObjectsResponse>, Status> {
        self.record_latency(Operation::ListObjects, async move {
            let request = request.into_inner();
            let bucket = Self::validate_segment(&request.bucket, "bucket")?;
            let bucket_path = self.bucket_path(&bucket);
            let mut entries = fs::read_dir(bucket_path)
                .await
                .map_err(map_io_error("bucket not found"))?;
            let mut objects = Vec::new();

            while let Some(entry) = entries.next_entry().await.map_err(internal_error)? {
                let file_type = entry.file_type().await.map_err(internal_error)?;
                if file_type.is_file() {
                    let object = entry.file_name().to_string_lossy().to_string();
                    objects.push(self.metadata_for(&bucket, &object).await?);
                }
            }

            Ok(Response::new(ListObjectsResponse { objects }))
        })
        .await
    }

    async fn stat_object(
        &self,
        request: Request<ObjectLocator>,
    ) -> Result<Response<ObjectMetadata>, Status> {
        self.record_latency(Operation::StatObject, async move {
            let request = request.into_inner();
            let bucket = Self::validate_segment(&request.bucket, "bucket")?;
            let object = Self::validate_segment(&request.object, "object")?;
            Ok(Response::new(self.metadata_for(&bucket, &object).await?))
        })
        .await
    }
}

#[derive(Clone, Copy)]
enum Operation {
    CreateObject,
    ReadObject,
    UpdateObject,
    DeleteObject,
    ListObjects,
    StatObject,
}

impl Operation {
    const COUNT: usize = 6;

    fn index(self) -> usize {
        match self {
            Self::CreateObject => 0,
            Self::ReadObject => 1,
            Self::UpdateObject => 2,
            Self::DeleteObject => 3,
            Self::ListObjects => 4,
            Self::StatObject => 5,
        }
    }

}

#[derive(Default)]
struct PerThreadOperationCounters {
    total_latency_ns: AtomicU64,
    count: AtomicU64,
}

struct PerThreadMetrics {
    operations: [PerThreadOperationCounters; Operation::COUNT],
}

impl PerThreadMetrics {
    fn new() -> Self {
        Self {
            operations: array::from_fn(|_| PerThreadOperationCounters::default()),
        }
    }

    fn record(&self, operation: Operation, elapsed: Duration) {
        let counters = &self.operations[operation.index()];
        let elapsed_ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        counters
            .total_latency_ns
            .fetch_add(elapsed_ns, Ordering::Relaxed);
        counters.count.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Clone, Copy, Default)]
struct MinuteAggregate {
    total_latency_ns: u64,
    count: u64,
}

#[derive(Clone, Copy, Default)]
#[allow(dead_code)]
struct PublishedOperationMetrics {
    current_average_ms: f64,
    long_term_average_ms: f64,
    current_count: u64,
    long_term_count: u64,
}

struct MetricsRegistry {
    threads: Mutex<Vec<Weak<PerThreadMetrics>>>,
    published: Arc<RwLock<[PublishedOperationMetrics; Operation::COUNT]>>,
}

impl MetricsRegistry {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            threads: Mutex::new(Vec::new()),
            published: Arc::new(RwLock::new(
                [PublishedOperationMetrics::default(); Operation::COUNT],
            )),
        })
    }

    fn register_thread(&self) -> Arc<PerThreadMetrics> {
        let metrics = Arc::new(PerThreadMetrics::new());
        let mut threads = self
            .threads
            .lock()
            .expect("thread metrics registry lock poisoned");
        threads.push(Arc::downgrade(&metrics));
        metrics
    }

}

static METRICS_REGISTRY: OnceLock<Arc<MetricsRegistry>> = OnceLock::new();

thread_local! {
    static THREAD_METRICS: Arc<PerThreadMetrics> = METRICS_REGISTRY
        .get()
        .expect("metrics registry not initialized")
        .register_thread();
}

fn record_operation_latency(operation: Operation, elapsed: Duration) {
    THREAD_METRICS.with(|metrics| metrics.record(operation, elapsed));
}

fn spawn_metrics_aggregator(registry: Arc<MetricsRegistry>) {
    thread::Builder::new()
        .name("latency-aggregator".to_string())
        .spawn(move || {
            let mut history = [(); Operation::COUNT].map(|_| VecDeque::<MinuteAggregate>::new());

            loop {
                thread::sleep(Duration::from_secs(60));

                let live_threads = {
                    let mut threads = registry
                        .threads
                        .lock()
                        .expect("thread metrics registry lock poisoned");
                    let live_threads: Vec<_> = threads.iter().filter_map(Weak::upgrade).collect();
                    threads.retain(|thread_metrics| thread_metrics.strong_count() > 0);
                    live_threads
                };

                let mut minute_totals = [MinuteAggregate::default(); Operation::COUNT];
                for thread_metrics in &live_threads {
                    for operation in 0..Operation::COUNT {
                        let counters = &thread_metrics.operations[operation];
                        minute_totals[operation].total_latency_ns += counters
                            .total_latency_ns
                            .swap(0, Ordering::Relaxed);
                        minute_totals[operation].count += counters.count.swap(0, Ordering::Relaxed);
                    }
                }

                let mut published = registry
                    .published
                    .write()
                    .expect("latency metrics lock poisoned");
                for operation in 0..Operation::COUNT {
                    history[operation].push_back(minute_totals[operation]);
                    if history[operation].len() > 5 {
                        history[operation].pop_front();
                    }

                    let current = minute_totals[operation];
                    let long_term = history[operation]
                        .iter()
                        .copied()
                        .fold(MinuteAggregate::default(), |mut acc, sample| {
                            acc.total_latency_ns += sample.total_latency_ns;
                            acc.count += sample.count;
                            acc
                        });

                    published[operation] = PublishedOperationMetrics {
                        current_average_ms: average_ms(current),
                        long_term_average_ms: average_ms(long_term),
                        current_count: current.count,
                        long_term_count: long_term.count,
                    };
                }
            }
        })
        .expect("failed to spawn latency aggregator thread");
}

fn average_ms(aggregate: MinuteAggregate) -> f64 {
    if aggregate.count == 0 {
        return 0.0;
    }

    (aggregate.total_latency_ns as f64 / aggregate.count as f64) / 1_000_000.0
}

fn map_io_error(not_found_message: &'static str) -> impl Fn(std::io::Error) -> Status {
    move |error| match error.kind() {
        std::io::ErrorKind::NotFound => Status::not_found(not_found_message),
        _ => internal_error(error),
    }
}

fn internal_error<E: std::fmt::Display>(error: E) -> Status {
    Status::internal(error.to_string())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let backend_root = PathBuf::from("backend");
    fs::create_dir_all(&backend_root).await?;

    let addr = "0.0.0.0:50051".parse()?;
    let registry = MetricsRegistry::new();
    if METRICS_REGISTRY.set(Arc::clone(&registry)).is_err() {
        return Err("metrics registry already initialized".into());
    }
    spawn_metrics_aggregator(Arc::clone(&registry));

    let service = FileObjectService::new(backend_root.clone());

    println!("ObjectService listening on {addr}");
    println!("Backend root: {}", backend_root.display());

    Server::builder()
        .add_service(ObjectServiceServer::new(service))
        .serve(addr)
        .await?;

    Ok(())
}
