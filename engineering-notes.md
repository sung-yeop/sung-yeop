# Engineering notes

I build biomedical knowledge graphs, data pipelines, and tooling for GPU research. I design pipelines that let researchers trace an extracted value to its source location and a published table to its dataset release.

## Document & AI processing

**Reproducible batch ingestion.** I designed the Airflow DAG for structured inputs around a fixed manifest. Freezing the input set before scheduling means a retry works on the same items even if the upstream collection has changed. Airflow maps one Kubernetes job per shard and uses a pool to cap concurrency. A final task checks the shard results before publishing the collection.

```mermaid
flowchart TD
    request["Validate batch request"] --> plan["Freeze input manifest and enumerate shards"]
    plan --> mapped["Map shard jobs across a bounded Airflow pool"]
    mapped --> raw["Store source artifacts and per-shard results"]
    raw --> check{"Every planned shard complete?"}
    check -->|Yes| publish["Publish collection manifest"]
    check -->|No| hold["Leave collection unpublished"]
    publish --> reparse["Reprocess saved inputs when the parser changes"]
```

**Checkpointing GPU work.** For inputs that require layout analysis and OCR, I split conversion into bounded ranges. Each range runs Docling and RapidOCR in its own process so GPU memory is released between ranges. The worker saves both the extracted content and its coordinates, which lets a reviewer locate the original region.

```mermaid
flowchart TD
    input["Pin input version, checksum and ranges"] --> lookup{"Completed range checkpoint?"}
    lookup -->|No| ocr["Run GPU OCR for this range"]
    ocr --> assets["Persist conversion output and layout assets"]
    assets --> commit["Write range manifest, then checkpoint"]
    lookup -->|Yes| verify["Verify manifest digest, asset sizes and checksums"]
    verify -->|Match| reuse["Reuse saved range"]
    verify -->|Mismatch| stop["Stop and preserve existing output"]
    reuse --> finish["Publish index once every range is complete"]
    commit --> finish
```

The order of writes matters. If a worker stops after writing an asset but before committing its checkpoint, that range remains incomplete. On resume, the worker verifies completed ranges and stops on conflicting output. A separate CPU DAG rebuilds records from the saved conversion manifest, so a schema change does not incur another GPU OCR run.

**Biomedical entity linking.** Scientific terms can refer to different concepts across vocabularies. I use pinned releases of MONDO, HPO, MeSH, and the NCI Thesaurus. OpenSearch retrieves candidates with BM25, a GPU job ranks them with SapBERT, and a separate check examines the candidates in the source passage. Saving the candidates before and after ranking lets me diagnose where a relevant term dropped out.

My reading on biomedical retrieval and linking includes [HyperGraphRAG](https://arxiv.org/abs/2503.21322), [PromptLink](https://arxiv.org/abs/2405.07500), [knowledge hypergraphs for evidence-based medicine](https://arxiv.org/abs/2503.16530), and [KRISSBERT](https://aclanthology.org/2022.findings-emnlp.61/).

## Querying across biomedical knowledge bases

I built a shared query service that gives researchers and agents access to **14 collections across OptimusKG, Open Targets, DrugMechDB, and Hetionet** through REST and the Model Context Protocol (MCP). Each result carries its source release and native identifier. We verified all 14 collections through the deployed HTTPS interface by reading sample records back against their source fields.

For example, an agent can follow a drug in a DrugMechDB mechanism path to a Hetionet compound using their shared DrugBank identifier, then follow the link back to the paths that mention it. The service preserves edge direction and distinguishes a citation for an entire mechanism from one attached to a single interaction.

## Biomedical data pipelines with Databricks and Apache Iceberg

I built an Airflow pipeline that processed Reactome release 98 into Parquet files and registered the Iceberg tables in AWS Glue. For each SQL table, a release manifest links the source version, the Parquet checksum, and the Iceberg snapshot registered in AWS Glue. [Reactome](https://reactome.org/download-data)

```mermaid
flowchart LR
    source["Reactome release"] --> exportJob["Airflow export and validation"]
    exportJob --> files["Parquet on S3"]
    exportJob --> catalog["AWS Glue · Iceberg catalog"]
    sql["SQL query"] -->|resolves snapshot| catalog
    sql -->|reads data| files
```

I verified data fidelity at two points. During the MySQL export, the pipeline compared source and Parquet values, including NULLs, empty strings, binary data, and unsigned integers. For a separate warehouse release, SQL checks confirmed row counts, column order, sampled row values, and the Iceberg metadata location. A join on the Reactome pathway hierarchy also checked that parent and child identifiers resolved to published pathways.

## RL Environment

Our team built an RL environment that collects experiment records centrally while researchers run their own Python code on GPUs. Researchers install `risorius-rl` from PyPI and instrument their environment or agent loop to record transitions, model and tool calls, and training metrics.

```mermaid
flowchart TD
    code["Research code + PyPI SDK"] --> gpu["GPU runtime"]
    gpu -->|HTTPS| api["Authenticated collection API"]
    api --> store["Durable storage for run records"]
    api --> track["Experiment tracking"]
```

**Recovery.** I tested a GPU run that finished training before its final upload completed. I replayed the locally buffered records, confirmed the central run was complete, and verified the SHA-256 checksums of all 13 downloaded artifacts.

**Model checkpoints.** For multi-gigabyte checkpoints, we verify the staged weight files against the checksums registered for the selected model version before deployment.

**SDK releases.** I maintain the Python package and its release pipeline. GitHub Actions builds and tests the wheel in a clean environment, publishes it with PyPI Trusted Publishing, and verifies installation from the public index. [risorius-rl on PyPI](https://pypi.org/project/risorius-rl/)

## Let's build

I'm interested in collaborating on AI tools for science, systems that connect agents with verifiable evidence, and infrastructure that makes research easier to reproduce.
