# Samyama Graph <-> CellGemma Perturbation Bridge (`#2452`)

Air-gapped, single-workstation closed-loop single-cell perturbation & Pareto combination discovery pairing **Samyama Graph** (Apache 2.0) with Google DeepMind's **`CellGemma`** (`google/cellgemma-e4b`, Apache 2.0).

## Usage

```bash
# Offline deterministic dry-run (no GPU or server required)
python3 examples/cellgemma_perturbation/cellgemma_bridge.py --mock --dry-run

# Live GPU perturbation loop against a running Samyama server (:8080)
python3 examples/cellgemma_perturbation/cellgemma_bridge.py \
  --base-url http://127.0.0.1:8080 \
  --target-gene GPNMB
```

## Provenance Guarantee (`TRUST-05`)

Every `:PerturbationRun` node and `[:UPREGULATES]` / `[:DOWNREGULATES]` edge written by `cellgemma_bridge.py` carries `_generated`:

```json
{
  "created": true,
  "model": "google/cellgemma-e4b",
  "stage": "stage1_tokens+stage2_mlp",
  "confidence": 0.93,
  "properties": ["lfc", "abs_lfc", "rank", "post_expr"]
}
```

Downstream Cypher queries separate curated wet-lab ground truth from *in silico* predictions with a single predicate: `WHERE r._generated IS NULL`.
