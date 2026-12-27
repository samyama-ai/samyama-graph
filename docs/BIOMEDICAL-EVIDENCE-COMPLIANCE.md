# Biomedical Evidence-Layer Deployment & Dataset Compliance Guide (`#1280`, `#1286`)

Samyama supports deployment as a **non-invasive Biomedical Evidence Layer** alongside clinical, pharmacovigilance, safety, and research data warehouses without requiring customers to replace existing operational systems:

```text
Clinical Systems / Safety Databases / Research Warehouses
                        ↓
     CDC & Scheduled Sync (`POST /api/evidence/sync`)
   [Preserves `__external_source_id`, `__source_system`, `__synced_at`]
                        ↓
             Samyama Evidence Graph
   [Edge-Level `PMID` / `NCT` / `Reactome` / `ChEMBL` Provenance]
                        ↓
     Read-Only Structured Evidence API (`POST /api/evidence/query`)
      & License Compliance Gate (`GET /api/evidence/compliance`)
```

## 1. Default Licensing Assumptions for Biomedical Datasets

> **Not legal advice.** The table below is the default catalog the audit ships with, and
> nothing more: starting values to be reviewed against the licence texts a deployment holds,
> and replaced where they differ. Licence terms change, and a customer's own agreement (a
> DrugBank commercial licence, a UMLS affiliate licence) governs instead. A `compliant: true`
> report means the rows read matched these assumptions; it is not a clearance to ship.

Checked by `samyama::biomedical_evidence::audit_biomedical_compliance` and
`GET /api/evidence/compliance?mode=<deployment_mode>`; pass a reviewed catalog to
`audit_biomedical_compliance_with_catalog` to use your own terms:

| Dataset | Canonical ID | License | Commercial / Enterprise Use | Public Snapshot Redistribution | Required Controls |
|---|---|---|:---:|:---:|---|
| **PubMed / MEDLINE** | `pubmed` | `NLM-Terms-Public` | Yes | Yes | Cite `PMID:<id>` and NLM attribution; full-text PMC obeys per-article CC license. |
| **ClinicalTrials.gov** | `clinicaltrials.gov` | `Public-Domain-NLM` | Yes | Yes | Cite `NCT<8-digits>` and retrieval version/date. |
| **Reactome** | `reactome` | `CC-BY-4.0` | Yes | Yes | Attribution to Reactome (`REACTOME:R-HSA-*`). |
| **ChEMBL** | `chembl` | `CC-BY-SA-3.0` | Yes | Yes (Share-Alike) | Attribution to EMBL-EBI ChEMBL; derivative distributions inherit `CC-BY-SA-3.0`. |
| **Open Targets** | `opentargets` | `Apache-2.0 / CC0-1.0` | Yes | Yes | Unrestricted commercial and redistribution use. |
| **SIDER 4.1** | `sider` | `CC-BY-NC-SA-4.0` | **No** (`NC`) | **No** | Academic evaluation only; blocked in `commercial_saas` and `public_redistribution` (substitute OpenFDA FAERS / DailyMed SPL for commercial deployments). |
| **DrugBank** | `drugbank` | `DrugBank-Academic-NonCommercial` | **Requires Paid License** | **No** | Blocked in `commercial_saas` / `enterprise_evidence_layer` unless customer registers `?licensed=drugbank`; never publicly redistributable. |
| **UMLS / SNOMED CT** | `umls` | `UMLS-Metathesaurus-License` | Yes (Affiliate Licensee) | **No** | Permitted inside authenticated customer `enterprise_evidence_layer`; blocked in `public_redistribution`. |

### Scan bounds

The audit reads every node and every edge under the store read lock. It stops on the query
deadline (`SAMYAMA_QUERY_TIMEOUT` or the tenant's limit) or at 1,000 violations and sets
`truncated: true`; a truncated report is never `compliant: true`, because the rest of the
graph was not read.

## 2. Read-Only Evidence-Layer & Provenance Preservation Guarantees

1. **Read-Only Query Enforcement**: `POST /api/evidence/query` refuses all Cypher write/DDL clauses (`CREATE`, `MERGE`, `SET`, `DELETE`, `REMOVE`) with `403 Samyama.ClientError.Statement.WriteInReadTransaction`.
2. **Canonical Citation Deduplication**: Mixed surface forms (`"12345678"` under `pmid`, `"pmid: 12345678"`, `"https://pubmed.ncbi.nlm.nih.gov/12345678/"`, `"NCT02296125"`, `"R-HSA-177929"`) normalize to canonical CURIEs (`PMID:12345678`, `NCT02296125`, `REACTOME:R-HSA-177929`) with explicit `supporting_edge_ids` and multi-hop `EvidencePath` lineage.
3. **Non-Destructive Incremental Updates**: `upsert_edge_preserving_provenance` and `POST /api/evidence/sync` union incoming `citations` with prior edge citations and preserve `__source_uri`, `__source_version`, `__license`, `__external_source_id`, and `__source_system` across incremental refreshes.
4. **Sync Identity**: a synced node is identified by `(source_system, external_id)`. Two systems that use the same external id keep separate nodes, so neither overwrites the other's licence or provenance.
5. **Path Provenance**: `paths` holds only the paths the query returned, so ask for one: `MATCH p = (d:Drug)-[:TARGETS]->(g) RETURN p`. A query that returns nodes alone gets no `paths` and no `relationship_evidence`. Each hop reports its relationship in the direction it runs in the graph.
