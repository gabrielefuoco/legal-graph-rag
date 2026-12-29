# ⚖️ Legal GraphRAG

*Retrieval-Augmented Generation (RAG) systems for the Italian legal domain: knowledge graph, vector search, agentic orchestration and generative AI*

<p align="center">
  <img src="https://img.shields.io/badge/Python-3776AB?style=for-the-badge&amp;logo=python&amp;logoColor=white" alt="Python" />
  <img src="https://img.shields.io/badge/LangGraph-1C3C3C?style=for-the-badge&amp;logo=langgraph&amp;logoColor=white" alt="LangGraph" />
  <img src="https://img.shields.io/badge/Neo4j-4581C3?style=for-the-badge&amp;logo=neo4j&amp;logoColor=white" alt="Neo4j" />
  <img src="https://img.shields.io/badge/Ollama-000000?style=for-the-badge&amp;logo=ollama&amp;logoColor=white" alt="Ollama" /><br/>
  <img src="https://img.shields.io/badge/LangChain-1C3C3C?style=flat-square&amp;logo=langchain&amp;logoColor=white" alt="LangChain" />
  <img src="https://img.shields.io/badge/Pydantic-E92063?style=flat-square&amp;logo=pydantic&amp;logoColor=white" alt="Pydantic" />
  <img src="https://img.shields.io/badge/Streamlit-FF4B4B?style=flat-square&amp;logo=streamlit&amp;logoColor=white" alt="Streamlit" />
  <img src="https://img.shields.io/badge/Docker-2496ED?style=flat-square&amp;logo=docker&amp;logoColor=white" alt="Docker" />
</p>

**Legal GraphRAG** is a neuro-symbolic *Modular RAG* framework built specifically for Italian legislation (*Civil Law*). It answers the four structural limits of *Naive RAG* in the legal domain — loss of hierarchical context, lexical gap, blindness to cross-references, and in-force amnesia — by unifying, inside a single transactional engine on **Neo4j**, the formal representation of legal acts (**Akoma Ntoso / NIR** and the **FRBR** model), the institutional controlled vocabulary (**Thesaurus TESEO** of the Senate), dense vector search (**HNSW**) and lexical search (**BM25**), orchestrated by a self-reflective agentic loop on **LangGraph**.

---

## 🌟 Main Features and Architectural Pillars

### 1. 🏛️ Asynchronous ETL Pipeline and Deterministic Parsing
- **Non-Blocking Multi-Source Ingestion**: asynchronous acquisition (`asyncio` / `aiohttp`) with *Exponential Backoff*, *Full Jitter* and *Circuit Breaker* from the four primary sources of the Italian State: **Normattiva** (7-state polling machine), **Thesaurus TESEO** (paginated SKOS/RDF SPARQL extraction), **Camera and Senate** (*Iter Legis* via Linked Open Data) and **Corte Costituzionale** (constitutional review).
- **DFS Context Injection (`AknParser`)**: deterministic scan of the XML tree (*Akoma Ntoso 3.0* and *NIR 2.2*) through depth-first traversal. Every paragraph (`:Expression`) is enriched with the ordinance chain of its parent nodes (`Book > Title > Chapter > Article + Heading`), removing *Context Loss* entirely.
- **Dual Linearisation of Tables**: normative tables are treated as atomic nodes with two representations: **GitHub Flavored Markdown** formatting (`text_display`) for on-screen readability and **discursive subject-attribute-value serialisation** (`text_vector`) to maximise embedding precision.
- **Fast Ontology Matching (Aho-Corasick)**: paragraphs are anchored to the more than 40,000 descriptors of the TESEO Thesaurus in linear time $O(N + M)$ via a finite-state automaton, combined with a hybrid lexical-semantic score ($\alpha = 0.3$, threshold $\tau = 0.45$) to instantiate weighted `:HAS_TOPIC` edges.
- **Pydantic V2 Validation and Idempotency**: strict typing through DTOs and deterministic primary-ID generation with SHA-256 cryptographic hashing over the NIR URN (`urn:nir:stato:...`), ensuring idempotent transactional `MERGE` loads.

### 2. 🔍 Parallel Hybrid Retrieval Engine and Additive Graph
- **Three-Channel Parallel Search on Neo4j**:
  1. **Vector Search (HNSW)**: dense embeddings at **1024 dimensions** (`qwen3-embedding:0.6b`) with an asymmetric instruction on the query side.
  2. **BM25 Keyword Search (Lucene)**: exact match for alphanumeric codes, legal extremes and legal jargon.
  3. **Graph Semantic Search (TESEO)**: topological navigation of `:HAS_TOPIC` relations (calibrated with `TESEO_DENSE_THRESHOLD = 0.60` and `TESEO_MAX_CONCEPTS = 3`).
- **Weighted RRF with Intra-Channel Deduplication**: merging of heterogeneous rankings through *Weighted Reciprocal Rank Fusion* ($k=60$ by default, weights $W_{\text{vector}}=1.0, W_{\text{bm25}}=1.0, W_{\text{graph}}=1.2$; the evaluated configuration uses $k=40$ and $W_{\text{vector}}=1.5$ — see the note in [Experimental validation](#-experimental-validation-and-results-graphrag-prod-v1)) after per-channel deduplication (`_deduplicate_channel`) to neutralise multiple `:PART_OF` paths.
- **Additive Graph Principle (`PRIORITY_BASE_CHUNKS = 6`)**: the best candidates from the textual channels form an inviolable protected quota that relational enrichment cannot displace, guaranteeing **zero regressions** on direct queries.
- **Work-level Merging (Super-Chunking) and Topology Expansion**: ordered recomposition of contiguous paragraphs of the same act into organic *Super-Chunks* (cutting token overhead by **36.4%** and mitigating *Lost in the Middle*) plus horizontal expansion onto adjacent paragraphs (`:NEXT`) and parent headings (`:PART_OF`) within a 6,000-character budget.

### 3. ⏳ Temporal RAG and Multi-Version Management
- ***Tempus Regit Actum* Principle**: native tracking of validity intervals $I_d = [t_{\text{start}}, t_{\text{end}})$ on `:Expression` nodes and modelling of the algebra of legislative amendments through `:MODIFIES` edges (`SUBSTITUTION`, `INSERTION`, `REPEAL`).
- **Soft Semantic Tagging (Abrogation Marking)**: instead of physically deleting historical rules (which would prevent retroactive advice) or penalising old but still in-force texts (e.g. the 1942 Civil Code), the system injects an explicit marker at the head of the text: `[ATTENZIONE: NORMA ABROGATA IL YYYY-MM-DD]`, preserving transitional law and eliminating diachronic hallucinations.

### 4. 🤖 LangGraph Agentic Orchestration and Symbolic Resolver
- **Neuro-Symbolic Cross-Reference Compiler (`resolver.py`)**: intercepts explicit normative references in the query (e.g. *"art. 24 della legge 241/1990"*) in **12 ms** through certified regex patterns, synthesises the canonical NIR URN and performs a direct lookup on Neo4j, overcoming the lexical blindness of traditional indexes.
- **Embedding-Guided Multi-Hop Citation Expansion (`CitationExpander`)**: controlled navigation along the more than **21,415 `:CITES` relations** with a hard constraint `MAX_CITATION_HOPS = 1` (to prevent the combinatorial explosion of *Scale-Free* networks). For references to whole acts (`:Work`), it dynamically ranks the articles of the cited act by cosine similarity to the query (`CITATION_EXPANSION_PER_ACT = 3`).
- **Self-Reflective Loop (Self-Reflective RAG)**: a Pydantic-structured neural supervisor (**Retrieval Grader** at $T=0.0$) evaluates the relevance of retrieved fragments; when evidence is insufficient it activates the **Query Rewriter** ($T=0.3$) with convergence guaranteed within $M \le 5$ maximum iterations.
- **Grounded Synthesis and Legal Deontology**: generation with `Qwen3.5:4b` in *Direct Stuffing* up to **64,000 characters** (avoiding the information loss of Map-Reduce), with mandatory formal citation `[Atto, Articolo]`, *Citation Consistency Audit* and a **Negative Rejection** policy (safe fallback to zero hallucinations when sources are absent).

---

## 🕸️ Knowledge Graph Schema (Neo4j)

The database unifies a labelled property graph (LPG), an HNSW vector index and a Lucene full-text index:

- **Nodes**:
  - `:Work`: abstract legislative work, FRBR, identified by canonical NIR URN.
  - `:StructuralUnit`: intermediate hierarchical partitions (Book, Part, Title, Chapter, Section, Article).
  - `:Expression`: atomic prescriptive unit (Paragraph, Letter, Table) with `text_display`, `text_vector`, `embedding` (1024-d) and validity bounds.
  - `:TESEO_Concept`: concepts of the Senate's SKOS controlled vocabulary (`prefLabel`, `altLabels`).
  - `:Judgement` & `:IterLegisStep`: Constitutional Court rulings and parliamentary steps of bills.
- **Relations**:
  - `(:Expression)-[:PART_OF]->(:StructuralUnit)-[:PART_OF]->(:Work)` (ordinance hierarchy)
  - `(:Expression)-[:NEXT]->(:Expression)` (sequential continuity of paragraphs)
  - `(:Expression)-[:CITES]->(:Work | :Expression)` (explicit normative references)
  - `(:Expression)-[:MODIFIES {type}]->(:Expression)` (legislative amendments: substitutions, insertions, repeals)
  - `(:Expression)-[:HAS_TOPIC {score}]->(:TESEO_Concept)` (ontological anchoring)
  - `(:Judgement)-[:INTERPRETS]->(:Work)` & `(:IterLegisStep)-[:ITER_STEP]->(:Work)`

---

## 📊 Experimental Validation and Results (`graphrag-prod-v1`)

The system was validated on a corpus of **6,824 legal acts**, **30,362 atomic provisions** and more than **59,000 relations** (of which **21,415 `:CITES` edges**), through a three-class benchmark compared against a conventional hybrid baseline (Vector + BM25):

> **Configuration that produces these numbers.** They are not the code defaults: they are the evaluated configuration, the one behind `graphrag-prod-v1`. `RRF_K=40`, `RRF_WEIGHT_VECTOR=1.5`, `RRF_WEIGHT_BM25=1.0`, `RRF_WEIGHT_GRAPH=1.2`, `TESEO_DENSE_THRESHOLD=0.60`, `TESEO_MAX_CONCEPTS=3`, `RERANK_TOP_K=15`, `PRIORITY_BASE_CHUNKS=6`, `MAX_CITATION_HOPS=1`, `CITATION_EXPANSION_PER_ACT=3`. The defaults in `src/config.py` are a different starting point (`RRF_K=60`, `RRF_WEIGHT_VECTOR=1.0`, `TESEO_DENSE_THRESHOLD=0.45`, `TESEO_MAX_CONCEPTS=10`, `RERANK_TOP_K=20`). Reproducing the table requires the variables listed in [`FINAL_RESULTS.md`](FINAL_RESULTS.md) and the winning weights of the grid search in `top_stage1_configs_v2.json`.

| Benchmark class | Configuration | Recall@10 | MRR | Hit@1 | Semantic sim. |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **Class A: sufficient text** ($N=15$)<br>*(non-regression check)* | Baseline (Vector + BM25) | 100.00% | 1.0000 | 100.00% | 0.7658 |
| | **Legal GraphRAG** | **100.00%** | **1.0000** | **100.00%** | **0.7667** |
| **Class B: named cross-reference** ($N=12$)<br>*(point queries `[Atto, Articolo]`)* | Baseline (Vector + BM25) | 0.00% | 0.0000 | 0.00% | 0.2591 |
| | **Legal GraphRAG** | **83.33%** | **0.6111** | **41.67%** | **0.6611** *(+155%)* |
| **Class C: citation multi-hop** ($N=20$)<br>*(`:CITES` chains across distinct acts)* | Baseline (Vector + BM25) | 15.00% | 0.1000 | 5.00% | 0.5115 |
| | **Legal GraphRAG** | **30.00%** *(2x)* | **0.2167** *(>2x)* | **15.00%** *(3x)* | **0.5160** |

### ⚡ Performance and Hardware Profile (100% On-Premise)
Designed to respect professional secrecy (Art. 622 of the Italian Criminal Code), the GDPR and the EU AI Act in **Air-Gapped** mode, the whole stack runs on a single consumer GPU, an **NVIDIA GeForce RTX 3060 (6 GB VRAM)**, with a `q8_0` quantised KV cache (total occupancy **~5.1 GB VRAM**):
- **IR + Graph Infrastructure Latency** (TESEO + Embedding + 3 Neo4j channels + RRF + Resolver + Citation & Topology Expander): **~331 ms**.
- **Full End-to-End Latency** (including Pydantic grading and generation with `reasoning=False` at ~80 tok/s): **~2.25 s**.

---

## 🚀 Getting Started

### 1. Prerequisites
- **Docker** & **Docker Compose**
- **Python 3.10+**
- NVIDIA GPU with **CUDA 12.1** support and the *NVIDIA Container Toolkit* (strongly recommended; 6 GB+ VRAM)

### 2. Multi-Container Infrastructure Deployment
Start the three isolated containers (`neo4j` 5.26 with APOC and GDS, `ollama` with GPU passthrough, and `legal-graph-app`):
```bash
cp .env.example .env    # Windows: copy .env.example .env
docker compose up -d --build
```
The same command works on **Windows** (Docker Desktop/WSL2) and on **Ubuntu** (Docker Engine). Three differences between the two hosts:
- **GPU**: on Ubuntu, beyond the *NVIDIA Container Toolkit*, the `deploy.resources` blocks in `docker-compose.yml` must be uncommented (they are on `ollama`, `streamlit` and `jupyter`). Without a GPU the system still runs, with higher latency.
- **PyTorch**: the image installs the CUDA wheels by default (`cu121`, ~2.5 GB). On a host without NVIDIA, set `TORCH_INDEX_URL=https://download.pytorch.org/whl/cpu` in `.env` before the build: it downloads about 10 times less.
- **Permissions**: the `neo4j/data`, `neo4j/logs` and `neo4j/plugins` folders are not versioned and on Linux are created owned by `root`. If Neo4j does not start because of permissions: `sudo chown -R 7474:7474 neo4j/` (not needed on Windows).

Complete sequence on Ubuntu (Docker Engine), host without a GPU:
```bash
cp .env.example .env
echo 'TORCH_INDEX_URL=https://download.pytorch.org/whl/cpu' >> .env
docker compose up -d --build
sudo chown -R 7474:7474 neo4j/    # only if Neo4j does not start because of permissions
docker compose ps                 # status of the three containers
```
The dashboard is then at `http://localhost:8501`, Neo4j Browser at `http://localhost:7474`.

### 3. Holistic Ingestion and Knowledge Graph Construction (Holistic ETL)
The unified command downloads asynchronously, validates with Pydantic V2, runs Akoma Ntoso parsing with *Context Injection*, linearises tables, computes 1024-d embeddings and populates the graph by joining Normattiva, TESEO, Camera, Senate and the Constitutional Court:
```bash
# Replace "appalti" with the legal domain or topic you want
python manage.py build-graph --topic "appalti"
```

---

## 🖥️ Interaction and Explainability (XAI)

### Interactive Web Dashboard (Streamlit)
To start the *White-Box* graphical interface oriented to legal cognitive ergonomics (with an `nest_asyncio` asynchronous bridge):
```bash
python manage.py streamlit
```
The dashboard offers **three levels of explainability (Explainable AI)** compliant with Art. 111 of the Italian Constitution and the EU AI Act:
1. **Document level**: display of *Super-Chunks*, colour-coded channel badges (`[VECTOR]`, `[BM25]`, `[GRAPH]`, `[CITATION_HOP]`), clickable NIR URN links to Normattiva, RRF scores and abrogation warnings.
2. **Relational level**: inspection of the Cypher queries executed on Neo4j, the `:CITES` edges traversed and the TESEO ontological descriptors activated.
3. **Metacognitive level**: tracing of the LangGraph `StateGraph`, the *Retrieval Grader*'s reasoning, any query rewrites, and sidebar controls for runtime ablation studies (`disable_graph`, `disable_bm25`, topological budget).

### Command Line Interface (CLI)
The retrieval and generation engine can also be queried directly from the terminal:
```bash
python manage.py retrieve --query "Quali sono i limiti al subappalto a cascata nel codice dei contratti pubblici?" --verbose
```
*Main options:*
- `--top-k`: candidates retrieved per channel (default: `15`).
- `--final-k`: final documents after RRF fusion and reranking (default: `10`).
- `--verbose`: shows the extracted TESEO concepts, channel weights and expansion metrics.
- `--full-text`: displays the full text of the retrieved Super-Chunks.

---

## 📂 Project Structure

```text
├── src/
│   ├── config.py                  # Centralised configuration and frozen hyperparameters (.env)
│   ├── logging_config.py          # Structured application logging
│   ├── ingestion/                 # Asynchronous clients (Normattiva 7-state, TESEO/Camera/Senate SPARQL, Consulta)
│   │   ├── async_normattiva_client.py  # Polling state machine, backoff and circuit breaker
│   │   ├── async_teseo_client.py       # Paginated SKOS/RDF SPARQL extraction of the Thesaurus
│   │   ├── async_camera_client.py      # Iter Legis via Linked Open Data (Camera)
│   │   ├── async_senato_scraper.py     # Iter Legis via Linked Open Data (Senate)
│   │   ├── async_corte_cost_client.py  # Constitutional review of the Corte Costituzionale
│   │   ├── async_eurlex_client.py      # European Union acts (EUR-Lex)
│   │   └── neo4j_loader.py             # Idempotent transactional MERGE loads
│   ├── parsing/                   # Deterministic XML pipeline, Akoma Ntoso 3.0 / NIR 2.2
│   │   ├── parser.py              # AknParser orchestrator with encoding fallback
│   │   ├── namespaces.py          # Dynamic resolution of XML dialects (OASIS, CSD03, NIR)
│   │   ├── meta_parser.py         # FRBR metadata, NIR URN, ELI and validity interval extraction
│   │   ├── body_parser.py         # DFS traversal, Context Injection and dual table linearisation
│   │   ├── edge_extractor.py      # Deterministic graph discovery (:CITES, :MODIFIES)
│   │   ├── teseo_matcher.py       # Fast ontology matching with an Aho-Corasick automaton in linear time
│   │   ├── vector_engine.py       # Dense chunk embeddings and asymmetric query-side instruction
│   │   ├── transformers.py        # Mapping of external datasets into DTOs and streaming enrichment
│   │   └── models.py              # Pydantic V2 DTOs (GraphNodeDTO, FRBRMetadata, EdgeType)
│   ├── rag/                       # Hybrid Retrieval Engine and Agentic Orchestration
│   │   ├── engine.py              # Cyclic finite state machine (LangGraph StateGraph)
│   │   ├── models.py              # Typed definition of the immutable state (RagState with 24 fields)
│   │   ├── query_analyzer.py      # TESEO concept extraction and asymmetric embedding computation
│   │   ├── retriever.py           # Asynchronous fan-out on Neo4j (HNSW Vector, Lucene BM25, TESEO Graph)
│   │   ├── fusion.py              # Channel deduplication, Weighted RRF (k=60), Abrogation Marking and Super-Chunking
│   │   ├── reranker.py            # Candidate reordering and floor protection (PRIORITY_BASE_CHUNKS)
│   │   ├── resolver.py            # Neuro-symbolic compiler: regex -> NIR URN and direct lookup
│   │   ├── expander.py            # Embedding-guided multi-hop CitationExpander (:CITES, Hop=1)
│   │   ├── topology_expander.py   # Contextual expansion onto contiguous paragraphs (:NEXT) and headings (:PART_OF)
│   │   ├── evaluator.py           # Retrieval Grader (T=0.0) and Query Rewriter (T=0.3) of the agentic loop
│   │   ├── supervisor.py          # LangGraph ReAct agent with the retrieval tools
│   │   ├── think_filter.py        # Removal of <think> blocks from model completions
│   │   ├── generator.py           # Grounded synthesis (Direct Stuffing 64k chars, Map-Reduce fallback)
│   │   └── llm_factory.py         # Local Ollama instance management (Qwen3.5:4b, reasoning=False)
│   └── ui/
│       ├── app.py                 # Three-level XAI dashboard with the nest_asyncio bridge
│       ├── components.py          # Rendering of retrieved documents, badges and XAI traces
│       ├── rag_bridge.py          # Asynchronous/synchronous bridge for Streamlit streaming
│       └── style.css              # Dashboard stylesheet
├── scripts/                       # Validation suite, benchmarks (classes A, B, C) and diagnostics (diagnose_multihop.py)
├── data/                          # Local cache of XML packages, RDF/Turtle ontologies (.ttl) and the Golden Dataset
├── docker-compose.yml             # Container orchestration (Neo4j 5.26, Ollama CUDA, App)
└── manage.py                      # Unified CLI entrypoint for ETL, retrieval and UI startup
```
