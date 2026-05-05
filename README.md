# merk-ingest

Pluggable ingestion-pipeline orchestrator with a `Step` trait. Each `Step` is a discrete pipeline stage (PDF parse, OCR, chapter detect, summarize, embed, cover, QA). The orchestrator persists progress through the `JobStore` trait and emits events via `merk-events`.

```rust
use merk_ingest::{Orchestrator, stubs};

let pipeline = Orchestrator::new(stubs::default_pipeline());
pipeline.run("job:abc", bus, jobs).await?;
```

Real `Step` implementations are not bundled — the library only ships stubs (sleep + canned detail strings) so the admin UI has something to subscribe to during development.

## License

CC0-1.0
